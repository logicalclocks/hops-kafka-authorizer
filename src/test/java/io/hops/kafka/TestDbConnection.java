package io.hops.kafka;

import com.zaxxer.hikari.HikariDataSource;
import org.javatuples.Pair;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;

public class TestDbConnection {

  private HikariDataSource datasource;
  private Connection connection;
  private PreparedStatement preparedStatement;
  private ResultSet resultSet;
  private DbConnection dbConnection;

  @BeforeEach
  public void setup() throws SQLException {
    datasource = Mockito.mock(HikariDataSource.class);
    connection = Mockito.mock(Connection.class);
    preparedStatement = Mockito.mock(PreparedStatement.class);
    resultSet = Mockito.mock(ResultSet.class);

    Connection probeConnection = Mockito.mock(Connection.class, Mockito.RETURNS_DEEP_STUBS);
    Mockito.when(datasource.getConnection()).thenReturn(connection, probeConnection);
    Mockito.when(connection.prepareStatement(anyString())).thenReturn(preparedStatement);
    Mockito.when(preparedStatement.executeQuery()).thenReturn(resultSet);

    dbConnection = new DbConnection(datasource);
  }

  @AfterEach
  public void close() {
    dbConnection.close();
  }

  @Test
  public void testGetTopicProject() throws SQLException {
    // Arrange
    Mockito.when(resultSet.next()).thenReturn(true).thenReturn(false);
    Mockito.when(resultSet.getInt(anyInt())).thenReturn(123);

    // Act
    int topicProjectId = dbConnection.getTopicProject("test_topic");

    // Assert
    Assertions.assertEquals(123, topicProjectId);
    Mockito.verify(datasource, Mockito.times(1)).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(1)).close();
  }

  @Test
  public void testGetTopicProjectNull() throws SQLException {
    // Arrange
    Mockito.when(resultSet.next()).thenReturn(false);

    // Act
    Integer topicProjectId = dbConnection.getTopicProject("test_topic");

    // Assert
    Assertions.assertNull(topicProjectId);
    Mockito.verify(datasource, Mockito.times(1)).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(1)).close();
  }

  @Test
  public void testGetTopicProjectFail() throws SQLException {
    // Arrange
    Mockito.when(preparedStatement.executeQuery()).thenThrow(new SQLException());

    // Act
    int topicProjectId = 0;
    try {
      topicProjectId = dbConnection.getTopicProject("test_topic");
    } catch (SQLException e) {

    }

    // Assert
    Assertions.assertEquals(0, topicProjectId);
    // The failure also starts the probe, which takes a connection of its own.
    Mockito.verify(datasource, Mockito.atLeastOnce()).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(0)).close();
  }

  @Test
  public void testGetProjectRole() throws SQLException {
    // Arrange
    Mockito.when(resultSet.next()).thenReturn(true).thenReturn(false);
    Mockito.when(resultSet.getInt(1)).thenReturn(123);
    Mockito.when(resultSet.getString(2)).thenReturn("example_role");

    // Act
    Pair<Integer, String> pair = dbConnection.getProjectRole("test_project_name", "test_username");

    // Assert
    Assertions.assertEquals(123, pair.getValue0());
    Assertions.assertEquals("example_role", pair.getValue1());
    Mockito.verify(datasource, Mockito.times(1)).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(1)).close();
  }

  @Test
  public void testGetProjectRoleNull() throws SQLException {
    // Arrange
    Mockito.when(resultSet.next()).thenReturn(false);

    // Act
    Pair<Integer, String> pair = dbConnection.getProjectRole("test_project_name", "test_username");

    // Assert
    Assertions.assertNull(pair);
    Mockito.verify(datasource, Mockito.times(1)).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(1)).close();
  }

  @Test
  public void testGetProjectRoleFail() throws SQLException {
    // Arrange
    Mockito.when(preparedStatement.executeQuery()).thenThrow(new SQLException());

    // Act
    Pair<Integer, String> pair = new Pair<>(0, "");
    try {
      pair = dbConnection.getProjectRole("test_project_name", "test_username");
    } catch (SQLException e) {

    }

    // Assert
    Assertions.assertEquals(0, pair.getValue0());
    Assertions.assertEquals("", pair.getValue1());
    // The failure also starts the probe, which takes a connection of its own.
    Mockito.verify(datasource, Mockito.atLeastOnce()).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(0)).close();
  }

  @Test
  public void testGetSharedProject() throws SQLException {
    // Arrange
    Mockito.when(resultSet.next()).thenReturn(true).thenReturn(false);
    Mockito.when(resultSet.getString(anyInt())).thenReturn("example_permission");

    // Act
    String permission = dbConnection.getSharedProject(119, 120);

    // Assert
    Assertions.assertEquals("example_permission", permission);
    Mockito.verify(datasource, Mockito.times(1)).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(1)).close();
  }

  @Test
  public void testGetSharedProjectNull() throws SQLException {
    // Arrange
    Mockito.when(resultSet.next()).thenReturn(false);

    // Act
    String permission = dbConnection.getSharedProject(119, 120);

    // Assert
    Assertions.assertNull(permission);
    Mockito.verify(datasource, Mockito.times(1)).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(1)).close();
  }

  @Test
  public void testGetSharedProjectFail() throws SQLException {
    // Arrange
    Mockito.when(preparedStatement.executeQuery()).thenThrow(new SQLException());

    // Act
    String permission = "";
    try {
      permission = dbConnection.getSharedProject(119, 120);
    } catch (SQLException e) {

    }

    // Assert
    Assertions.assertEquals("", permission);
    // The failure also starts the probe, which takes a connection of its own.
    Mockito.verify(datasource, Mockito.atLeastOnce()).getConnection();
    Mockito.verify(connection, Mockito.times(1)).close();
    Mockito.verify(preparedStatement, Mockito.times(1)).close();
    Mockito.verify(resultSet, Mockito.times(0)).close();
  }

  // ---- resolveConnectionTimeoutMs -----------------------------------------
  //
  // This runs inside Authorizer.configure(), where Kafka treats a throw as a fatal fault and
  // kills the broker, so every one of these must return a usable value rather than raise.

  @Test
  public void resolveConnectionTimeout_absentUsesDefault() {
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs(null));
  }

  @Test
  public void resolveConnectionTimeout_validValueIsKept() {
    Assertions.assertEquals(5000L, DbConnection.resolveConnectionTimeoutMs("5000"));
    Assertions.assertEquals(250L, DbConnection.resolveConnectionTimeoutMs("250"));
    Assertions.assertEquals(1500L, DbConnection.resolveConnectionTimeoutMs(" 1500 "));
  }

  @Test
  public void resolveConnectionTimeout_zeroMeansForeverSoIsRejected() {
    // HikariCP maps 0 to Integer.MAX_VALUE - a request-handler thread parked for ~24.8 days.
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs("0"));
  }

  @Test
  public void resolveConnectionTimeout_belowHikariMinimumIsRejected() {
    // HikariCP throws on these; falling back is what keeps configure() non-fatal.
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs("249"));
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs("1"));
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs("-1"));
  }

  @Test
  public void resolveConnectionTimeout_garbageDoesNotThrow() {
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs("not-a-number"));
    Assertions.assertEquals(Consts.DATABASE_CONNECTION_TIMEOUT_MS_DEFAULT,
        DbConnection.resolveConnectionTimeoutMs(""));
  }
}