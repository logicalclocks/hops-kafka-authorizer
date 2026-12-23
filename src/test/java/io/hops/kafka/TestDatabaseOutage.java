package io.hops.kafka;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizationResult;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.mysql.MySQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.Callable;
import java.util.concurrent.atomic.AtomicInteger;

// The authorizer against a real MySQL that freezes, comes back, or fails for one user's lookup only.
// In a thread of its own: a read that has no timeout cannot be interrupted, and has to fail the test.
@Timeout(value = 90, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
public class TestDatabaseOutage {

  private static final long TIMEOUT_MS = 1000;
  private static final String OWNER = "sales__alice";
  private static final String GUEST = "other__bob";

  private static MySQLContainer mysql;
  private HopsAclAuthorizer authorizer;
  private boolean paused;

  @BeforeAll
  public static void startMySql() throws SQLException {
    mysql = new MySQLContainer("mysql:8.0.33");
    mysql.start();
    execute("CREATE TABLE project (id INT PRIMARY KEY, projectname VARCHAR(100), backing_name VARCHAR(100))",
        "CREATE TABLE users (email VARCHAR(150) PRIMARY KEY, username VARCHAR(10))",
        "CREATE TABLE project_team (project_id INT, team_member VARCHAR(150), team_role VARCHAR(32))",
        "CREATE TABLE project_topics (topic_name VARCHAR(255) CHARACTER SET latin1 COLLATE latin1_general_cs, "
            + "project_id INT)",
        "INSERT INTO project VALUES (1, 'sales', 'sales'), (2, 'other', 'other')",
        "INSERT INTO users VALUES ('a@example.com', 'alice'), ('b@example.com', 'bob')",
        "INSERT INTO project_team VALUES (1, 'a@example.com', 'Data owner'), (2, 'b@example.com', 'Data owner')",
        "INSERT INTO project_topics VALUES ('sales_onlinefs', 1)");
    // No table for shares: the lookup of a user from another project always fails, with an error of its own.
  }

  @AfterAll
  public static void stopMySql() {
    mysql.stop();
  }

  @BeforeEach
  public void configure() {
    Map<String, Object> configs = new HashMap<>();
    configs.put(Consts.DATABASE_URL,
        mysql.getHost() + ":" + mysql.getMappedPort(3306) + "/" + mysql.getDatabaseName());
    configs.put(Consts.DATABASE_USERNAME, mysql.getUsername());
    configs.put(Consts.DATABASE_PASSWORD, mysql.getPassword());
    configs.put(Consts.DATABASE_MAX_POOL_SIZE, "4");
    configs.put(Consts.DATABASE_CACHE_PREPSTMTS, "true");
    configs.put(Consts.DATABASE_PREPSTMT_CACHE_SIZE, "150");
    configs.put(Consts.DATABASE_PREPSTMT_CACHE_SQL_LIMIT, "2048");
    configs.put(Consts.DATABASE_CONNECTION_TIMEOUT_MS, String.valueOf(TIMEOUT_MS));
    // No answer is kept, so each request asks the database.
    configs.put(Consts.DATABASE_ACL_POLLING_FREQUENCY_MS, "0");
    configs.put(Consts.CACHE_MAX_SIZE, "1000");
    authorizer = new HopsAclAuthorizer();
    authorizer.configure(configs);
    Assertions.assertEquals(AuthorizationResult.ALLOWED, write(OWNER));
  }

  @AfterEach
  public void close() {
    if (paused) {
      unpause();
    }
    authorizer.close();
  }

  @Test
  public void testFrozenDatabaseIsNoDenial() throws InterruptedException {
    pause();

    // The first lookup waits for its read timeout, the ones after it wait for nothing.
    long first = failingWriteMs();
    Assertions.assertTrue(first < 3 * TIMEOUT_MS, "the first lookup took " + first + " ms");
    for (int i = 0; i < 100; i++) {
      long next = failingWriteMs();
      Assertions.assertTrue(next < TIMEOUT_MS / 2, "lookup " + i + " took " + next + " ms");
    }

    unpause();
    await(() -> {
      try {
        return write(OWNER) == AuthorizationResult.ALLOWED;
      } catch (LeaderNotAvailableException e) {
        return false;
      }
    }, "no answer 15 s after the database came back");
    Assertions.assertEquals(AuthorizationResult.DENIED, write("sales__nobody"));
  }

  @Test
  public void testOneFailingLookupLeavesOtherUsersAlone() {
    for (int i = 0; i < 200; i++) {
      Assertions.assertThrows(LeaderNotAvailableException.class,
          () -> authorizer.authorize(GUEST, action(AclOperation.DESCRIBE)));
      Assertions.assertEquals(AuthorizationResult.ALLOWED, write(OWNER), "write " + i);
    }
  }

  @Test
  public void testServerThatCannotReadItsTables() throws SQLException, InterruptedException {
    DbConnection dbConnection = new DbConnection(mysql.getHost() + ":" + mysql.getMappedPort(3306) + "/"
        + mysql.getDatabaseName(), mysql.getUsername(), mysql.getPassword(), 4, "true", "150", "2048", TIMEOUT_MS);
    try {
      execute("RENAME TABLE project TO project_away");
      try {
        // An error of its own, as from a MySQL server whose data nodes are down. The probe meets it too.
        SQLException error = Assertions.assertThrows(SQLException.class,
            () -> dbConnection.getProjectRole("sales", "alice"));
        Assertions.assertFalse(error instanceof DbConnection.DatabaseAwayException);
        await(() -> isAway(dbConnection), "the failed probe did not stop the lookups");
      } finally {
        execute("RENAME TABLE project_away TO project");
      }
      await(() -> !isAway(dbConnection), "the lookups did not come back");
    } finally {
      dbConnection.close();
    }
  }

  @Test
  public void testProbeSurvivesAnError() throws InterruptedException {
    AtomicInteger calls = new AtomicInteger();
    HikariDataSource datasource = new HikariDataSource(poolConfig()) {
      @Override
      public Connection getConnection() throws SQLException {
        // The lookup finds no connection, then its probe runs out of memory, then the database answers.
        switch (calls.incrementAndGet()) {
          case 1:
            throw new SQLTransientConnectionException("Connection is not available");
          case 2:
            throw new OutOfMemoryError("Cannot reserve direct buffer memory");
          default:
            return super.getConnection();
        }
      }
    };
    DbConnection dbConnection = new DbConnection(datasource);
    try {
      assertComesBack(dbConnection);
    } finally {
      dbConnection.close();
    }
  }

  @Test
  public void testProbeThreadThatCannotStart() throws InterruptedException {
    AtomicInteger calls = new AtomicInteger();
    HikariDataSource datasource = new HikariDataSource(poolConfig()) {
      @Override
      public Connection getConnection() throws SQLException {
        if (calls.incrementAndGet() == 1) {
          throw new SQLTransientConnectionException("Connection is not available");
        }
        return super.getConnection();
      }
    };
    DbConnection dbConnection = new DbConnection(datasource);
    AtomicInteger threads = new AtomicInteger();
    dbConnection.prober.setThreadFactory(runnable -> {
      if (threads.incrementAndGet() <= 5) {
        throw new OutOfMemoryError("unable to create native thread");
      }
      return new Thread(runnable);
    });
    try {
      assertComesBack(dbConnection);
      Assertions.assertEquals(6, threads.get());
      // The probes that never ran are not kept. A lookup may start a second one while the first one ends.
      Assertions.assertTrue(dbConnection.prober.getTaskCount() <= 2, "probes are queued");
    } finally {
      dbConnection.close();
    }
  }

  private static void assertComesBack(DbConnection dbConnection) throws InterruptedException {
    Assertions.assertThrows(SQLTransientConnectionException.class,
        () -> dbConnection.getTopicProject("sales_onlinefs"));
    await(() -> !isAway(dbConnection), "the lookups did not come back");
  }

  private static HikariConfig poolConfig() {
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(mysql.getJdbcUrl());
    config.setUsername(mysql.getUsername());
    config.setPassword(mysql.getPassword());
    return config;
  }

  @Test
  public void testTopicNameOutsideTheColumnsCharacterSet() {
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizer.authorize(OWNER, new Action(AclOperation.WRITE,
        new ResourcePattern(ResourceType.TOPIC, "sales_\u4e2d", PatternType.LITERAL), 1, true, true)));
  }

  private static boolean isAway(DbConnection dbConnection) throws SQLException {
    try {
      Assertions.assertEquals(1, dbConnection.getTopicProject("sales_onlinefs"));
      return false;
    } catch (DbConnection.DatabaseAwayException e) {
      return true;
    }
  }

  private static void await(Callable<Boolean> condition, String failure) throws InterruptedException {
    long end = System.nanoTime() + 15_000_000_000L;
    try {
      while (!condition.call()) {
        Assertions.assertTrue(System.nanoTime() < end, failure);
        Thread.sleep(50);
      }
    } catch (InterruptedException e) {
      throw e;
    } catch (Exception e) {
      Assertions.fail(e);
    }
  }

  private AuthorizationResult write(String principal) {
    return authorizer.authorize(principal, action(AclOperation.WRITE));
  }

  private long failingWriteMs() {
    long start = System.nanoTime();
    Assertions.assertThrows(LeaderNotAvailableException.class, () -> write(OWNER));
    return (System.nanoTime() - start) / 1_000_000;
  }

  private static Action action(AclOperation operation) {
    return new Action(operation, new ResourcePattern(ResourceType.TOPIC, "sales_onlinefs", PatternType.LITERAL),
        1, true, true);
  }

  private void pause() {
    mysql.getDockerClient().pauseContainerCmd(mysql.getContainerId()).exec();
    paused = true;
  }

  private void unpause() {
    mysql.getDockerClient().unpauseContainerCmd(mysql.getContainerId()).exec();
    paused = false;
  }

  private static void execute(String... statements) throws SQLException {
    try (Connection connection = DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(),
        mysql.getPassword()); Statement statement = connection.createStatement()) {
      for (String sql : statements) {
        statement.execute(sql);
      }
    }
  }
}
