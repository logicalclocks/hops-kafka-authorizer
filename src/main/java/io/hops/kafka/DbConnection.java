package io.hops.kafka;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.sql.Statement;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import org.javatuples.Pair;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Class providing database connectivity to HopsWorks Kafka Authorizer.
 * <p>
 */
public class DbConnection {

  private static final Logger LOGGER = LoggerFactory.getLogger(DbConnection.class.getName());
  private static final String SQL_SELECT_TOPIC_PROJECT = "SELECT pt.project_id " +
      "FROM project_topics pt " +
      "WHERE pt.topic_name = ?";

  private static final String SQL_SELECT_PROJECT_ROLE = "SELECT p.id, pt.team_role " +
      "FROM project_team pt " +
      "JOIN project p ON pt.project_id = p.id " +
      "JOIN users u ON pt.team_member = u.email " +
      "WHERE p.projectname = ? AND u.username = ?";

  private static final String SQL_SELECT_SHARED_PROJECT = "SELECT dsw.permission " +
      "FROM dataset_shared_with dsw " +
      "JOIN dataset d ON dsw.dataset = d.id " +
      "WHERE d.feature_store_id IS NOT NULL AND dsw.project = ? AND d.projectId = ?";

  // Reads a Hopsworks table and names no user, so that no single lookup decides whether the database answers.
  private static final String SQL_PROBE = "SELECT 1 FROM project LIMIT 1";
  private static final long PROBE_INTERVAL_MS = 1000L;

  private final HikariDataSource datasource;

  // While true, lookups fail at once: a caller that waits for the database holds one of the broker's few
  // request threads. A lost connection, a timeout or a failed probe sets it, and only the probe clears it.
  private volatile boolean away;
  private final AtomicBoolean probing = new AtomicBoolean();
  // Package-private for testing.
  final ScheduledThreadPoolExecutor prober = new ScheduledThreadPoolExecutor(1,
      DbConnection::probeThread, new ThreadPoolExecutor.DiscardPolicy());

  /** The database is known to be away, and this lookup did not ask it. */
  static class DatabaseAwayException extends SQLTransientConnectionException {
    DatabaseAwayException() {
      super("The database does not answer; it is asked again in the background");
    }
  }

  // For testing
  protected DbConnection(HikariDataSource datasource) {
    this.datasource = datasource;
  }
  
  /**
   * Resolve {@code database.pool.connection.timeout.ms} from the broker config.
   *
   * Never throws. This is read inside Authorizer.configure(), where Kafka treats anything
   * thrown as a fatal fault and kills the process - so a typo in a broker property would take
   * the node down, which is the failure mode this class exists to avoid. A bad value falls
   * back to the default and says so.
   *
   * Rejects 0 explicitly: HikariCP maps it to Integer.MAX_VALUE, i.e. wait forever, which is
   * the opposite of what this setting is for and would park request-handler threads for
   * ~24.8 days. Values below HikariCP's 250 ms minimum are rejected for the same reason - it
   * would throw on them.
   */
  static long resolveConnectionTimeoutMs(Object raw) {
    if (raw == null) {
      return Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT;
    }
    long parsed;
    try {
      parsed = Long.parseLong(raw.toString().trim());
    } catch (NumberFormatException e) {
      LOGGER.warn("{} is not a number: '{}'. Using {} ms.", Consts.DATABASE_CONNECTION_TIMEOUT_MS,
          raw, Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT);
      return Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT;
    }
    if (parsed < Consts.DATABASE_CONNECTION_TIMEOUT_MS_MIN) {
      LOGGER.warn("{}={} is below the {} ms minimum (0 would mean wait forever). Using {} ms.",
          Consts.DATABASE_CONNECTION_TIMEOUT_MS, parsed, Consts.DATABASE_CONNECTION_TIMEOUT_MS_MIN,
          Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT);
      return Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT;
    }
    return parsed;
  }

  public DbConnection(String dbUrl, String dbUserName, String dbPassword, int maximumPoolSize,
                      String cachePrepStmts, String prepStmtCacheSize, String prepStmtCacheSqlLimit,
                      long connectionTimeoutMs) {
    LOGGER.info("Initializing database pool to: {}", dbUrl);
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl("jdbc:mysql://" + dbUrl);
    config.setUsername(dbUserName);
    config.setPassword(dbPassword);
    config.addDataSourceProperty("cachePrepStmts", cachePrepStmts);
    config.addDataSourceProperty("prepStmtCacheSize", prepStmtCacheSize);
    config.addDataSourceProperty("prepStmtCacheSqlLimit", prepStmtCacheSqlLimit);
    // The driver's default is no limit: a query to a host that vanished would hold its request thread
    // until TCP gives up.
    config.addDataSourceProperty("socketTimeout", String.valueOf(connectionTimeoutMs));
    // setMaximumPoolSize, not addDataSourceProperty. The three above are Connector/J
    // properties and belong on the DataSource; this one is HikariCP's own, and handing it to
    // the driver means the driver ignores it and the pool silently keeps its default of 10.
    // database.pool.size has therefore never had any effect - masked until now only because
    // the chart's default happens to be 10 as well.
    config.setMaximumPoolSize(maximumPoolSize);
    // Bounds how long getConnection() blocks when no pooled connection is free - which, while
    // the database is unreachable, is every call. That wait happens on a Kafka
    // request-handler thread, so HikariCP's 30 s default lets a database outage occupy the
    // broker's handler pool: measured at 60 s per authorization (this timeout x the two tries
    // in HopsAclAuthorizer), and four producers were enough to stall an unrelated superuser
    // request from 1.5 s to 22 s.
    config.setConnectionTimeout(connectionTimeoutMs);
    // Below connectionTimeout on purpose. On borrow, HikariCP validates an idle pooled
    // connection with isValid(validationTimeout) before it rechecks the borrow deadline, so
    // leaving this at its 5000 ms default would let a lookup take ~5 s once the database goes
    // away with connections already in the pool - longer than the timeout we just set. Halved
    // rather than matched so validation cannot consume the entire borrow budget, and floored
    // at HikariCP's own 250 ms minimum.
    config.setValidationTimeout(Math.max(250L, connectionTimeoutMs / 2));
    // Do not throw out of the constructor if the database is unreachable. This runs inside
    // Authorizer.configure(), where Kafka treats anything thrown as a fatal fault and
    // terminates the process, so a node whose DNS is not warm yet dies rather than waits:
    // observed on a freshly created KRaft controller, which crash-looped five times resolving
    // mysql.service.consul while the broker beside it was serving happily.
    //
    // With a negative value HikariCP (3.x and later; this needs at least that) skips its
    // start-up connection attempt entirely, so construction neither throws nor blocks and the
    // first connection is made on first use. 2.6.0 still made one synchronous attempt here and
    // threw PoolInitializationException when a connection opened but its setup failed, which
    // was a second way for configure() to take the node down.
    //
    // Deferring the failure is safe because the lookup path fails closed. A query against an
    // unreachable database surfaces as ExecutionException in authorizeProjectUser and ends in an
    // error that the client tries again, so an outage allows nothing and logs loudly instead of
    // taking the node down, and recovers on its own once the database answers.
    config.setInitializationFailTimeout(-1);
    datasource = new HikariDataSource(config);
    LOGGER.info("Database pool created for: {} (connections are established on first use)", dbUrl);
  }

  private static Thread probeThread(Runnable runnable) {
    Thread thread = new Thread(runnable, "hops-authorizer-db-probe");
    thread.setDaemon(true);
    return thread;
  }

  private Connection getConnection() throws SQLException {
    if (away) {
      // One runs already, unless its thread could not start.
      startProbe();
      throw new DatabaseAwayException();
    }
    try {
      return datasource.getConnection();
    } catch (SQLException e) {
      away = true;
      startProbe();
      throw e;
    }
  }

  /**
   * SQLSTATE class 08 is a lost connection, and the driver reports a read timeout with it too. Any other error may
   * be about this one lookup, or come from a MySQL server whose data nodes are down: the probe tells them apart.
   */
  private SQLException queryFailed(SQLException e) {
    if (e instanceof DatabaseAwayException) {
      return e;
    }
    if (e.getSQLState() != null && e.getSQLState().startsWith("08")) {
      away = true;
    }
    startProbe();
    return e;
  }

  private void startProbe() {
    if (probing.compareAndSet(false, true)) {
      scheduleProbe(0L);
    }
  }

  // Only for the caller that holds `probing`, so that one probe at most is queued.
  private void scheduleProbe(long delayMs) {
    try {
      prober.schedule(this::probe, delayMs, TimeUnit.MILLISECONDS);
    } catch (Throwable e) {
      // The thread could not start, and the executor keeps the task. The next lookup starts a new one.
      prober.getQueue().clear();
      probing.set(false);
      LOGGER.error("Could not start the probe of the database", e);
    }
  }

  private void probe() {
    try (Connection connection = datasource.getConnection(); Statement statement = connection.createStatement()) {
      statement.executeQuery(SQL_PROBE).close();
    } catch (Throwable e) {
      // An Error too: without a next probe, lookups would fail until the broker restarts.
      away = true;
      scheduleProbe(PROBE_INTERVAL_MS);
      LOGGER.warn("The database does not answer: {}", e.toString());
      return;
    }
    // In this order: a lookup that fails in between starts a new probe, so `away` never stays set without one.
    probing.set(false);
    away = false;
  }

  public Integer getTopicProject(String topicName) throws SQLException {
    try (Connection connection = getConnection();
         PreparedStatement preparedStatement = connection.prepareStatement(SQL_SELECT_TOPIC_PROJECT)) {
      preparedStatement.setString(1, topicName);
      try(ResultSet resultSet = preparedStatement.executeQuery()) {
        if (resultSet.next())
          return resultSet.getInt(1);
        return null;
      }
    } catch (SQLException e) {
      throw queryFailed(e);
    }
  }

  public Pair<Integer, String> getProjectRole(String projectName, String username) throws SQLException {
    try (Connection connection = getConnection();
         PreparedStatement preparedStatement = connection.prepareStatement(SQL_SELECT_PROJECT_ROLE)) {
      preparedStatement.setString(1, projectName);
      preparedStatement.setString(2, username);
      try(ResultSet resultSet = preparedStatement.executeQuery()) {
        if (resultSet.next())
          return new Pair<>(resultSet.getInt(1), resultSet.getString(2));
        return null;
      }
    } catch (SQLException e) {
      throw queryFailed(e);
    }
  }

  public String getSharedProject(int userProjectId, int topicProjectId) throws SQLException {
    try (Connection connection = getConnection();
         PreparedStatement preparedStatement = connection.prepareStatement(SQL_SELECT_SHARED_PROJECT)) {
      preparedStatement.setInt(1, userProjectId);
      preparedStatement.setInt(2, topicProjectId);
      try(ResultSet resultSet = preparedStatement.executeQuery()) {
        if (resultSet.next())
          return resultSet.getString(1);
        return null;
      }
    } catch (SQLException e) {
      throw queryFailed(e);
    }
  }

  /**
   * Closes the jdbc datasource pool.
   */
  public void close() {
    prober.shutdownNow();
    if (datasource != null) {
      datasource.close();
    }
  }
}
