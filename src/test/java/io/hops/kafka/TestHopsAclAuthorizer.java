package io.hops.kafka;

import com.google.common.base.Ticker;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.requests.RequestContext;
import org.apache.kafka.common.resource.PatternType;
import org.apache.kafka.common.resource.ResourcePattern;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizationResult;
import org.javatuples.Pair;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.mockito.Mockito;

import java.net.InetAddress;
import java.net.UnknownHostException;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

public class TestHopsAclAuthorizer {

  private DbConnection dbConnection;
  private LoadingCache<String, Integer> topicProjectCache;
  private LoadingCache<String, Pair<Integer, String>> userProjectCache;
  private LoadingCache<Pair<Integer, Integer>, String> projectShareCache;
  private HopsAclAuthorizer hopsAclAuthorizer;

  @BeforeEach
  public void setup() {
    topicProjectCache = Mockito.mock(LoadingCache.class);
    userProjectCache = Mockito.mock(LoadingCache.class);
    projectShareCache = Mockito.mock(LoadingCache.class);
    dbConnection = Mockito.mock(DbConnection.class);

    hopsAclAuthorizer = new HopsAclAuthorizer(topicProjectCache, userProjectCache, projectShareCache, dbConnection);
  }

  @Test
  public void testAuthorizeRejectAnonymous() throws UnknownHostException {
    // Arrange
    Action action = buildAction("describe", "TOPIC", "test");
    RequestContext requestContext = buildRequestContext(KafkaPrincipal.ANONYMOUS);

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize(requestContext, Arrays.asList(action)).get(0);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
  }

  @Test
  public void testAuthorizeSuperUser() throws UnknownHostException {
    // Arrange
    KafkaPrincipal kafkaPrincipal = new KafkaPrincipal("User", "sudo");
    hopsAclAuthorizer.setSuperUsers(kafkaPrincipal.getPrincipalType() + ":" + kafkaPrincipal.getName());

    Action action = buildAction("describe", "TOPIC", "test");
    RequestContext requestContext = buildRequestContext(kafkaPrincipal);

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize(requestContext, Arrays.asList(action)).get(0);

    // Assert
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizationResult);
  }

  @Test
  public void testAuthorizeMissingTopic() throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenThrow(new CacheLoader.InvalidCacheLoadException(""));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(1)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(0)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(0)).get(any());
  }

  @Test
  public void testAuthorizeTopicException() throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenThrow(new ExecutionException(new SQLException()));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(2)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(0)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(0)).get(any());
  }

  @Test
  public void testAuthorizeDatabaseUnreachableDeniesWithoutRetry() throws UnknownHostException, ExecutionException {
    // Arrange: a HikariCP pool timeout reaches the cache loader as SQLTransientConnectionException
    Mockito.when(topicProjectCache.get(anyString())).thenThrow(new ExecutionException(
        new SQLTransientConnectionException("Connection is not available, request timed out after 1000ms.")));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert: denied on the first attempt, no second trip through the pool timeout
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(1)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(0)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(0)).get(any());
  }

  @Test
  public void testAuthorizeDatabaseUnreachableNestedCauseDeniesWithoutRetry()
      throws UnknownHostException, ExecutionException {
    // Arrange: the pool timeout may sit below another wrapper; the cause chain is walked
    Mockito.when(topicProjectCache.get(anyString())).thenThrow(new ExecutionException(
        new RuntimeException(new SQLTransientConnectionException("Connection is not available"))));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(1)).get(anyString());
  }

  @Test
  public void testAuthorizeRecoversAfterDatabaseUnreachable() throws UnknownHostException, ExecutionException {
    // Arrange: the database is unreachable for the first request and back for the second
    Mockito.when(topicProjectCache.get(anyString()))
        .thenThrow(new ExecutionException(new SQLTransientConnectionException("Connection is not available")))
        .thenReturn(119);
    Mockito.when(userProjectCache.get(anyString())).thenReturn(new Pair<>(119, Consts.DATA_OWNER));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult first = hopsAclAuthorizer.authorize("project__user", action);
    AuthorizationResult second = hopsAclAuthorizer.authorize("project__user", action);

    // Assert: nothing is latched, the next request goes back to the database
    Assertions.assertEquals(AuthorizationResult.DENIED, first);
    Assertions.assertEquals(AuthorizationResult.ALLOWED, second);
    Mockito.verify(topicProjectCache, Mockito.times(2)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(1)).get(anyString());
  }

  @Test
  public void testTopicProjectReloadedAfterPollingInterval() throws SQLException {
    // Arrange
    ManualTicker ticker = new ManualTicker();
    HopsAclAuthorizer authorizer = authorizerWithRealCaches(ticker);
    Mockito.when(dbConnection.getTopicProject("p1_onlinefs")).thenReturn(142, 143);
    Mockito.when(dbConnection.getProjectRole("p1", "user"))
        .thenReturn(new Pair<>(142, Consts.DATA_OWNER), new Pair<>(143, Consts.DATA_OWNER));

    Action action = buildAction("write", "TOPIC", "p1_onlinefs");

    // Act + Assert: within the interval both lookups are served from the cache
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizer.authorize("p1__user", action));
    ticker.advanceMs(5000L);
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizer.authorize("p1__user", action));
    Mockito.verify(dbConnection, Mockito.times(1)).getTopicProject("p1_onlinefs");

    // Act + Assert: past the interval both are read again, and now resolve to project 143
    ticker.advanceMs(5001L);
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizer.authorize("p1__user", action));
    Mockito.verify(dbConnection, Mockito.times(2)).getTopicProject("p1_onlinefs");
    Mockito.verify(dbConnection, Mockito.never()).getSharedProject(Mockito.anyInt(), Mockito.anyInt());
  }

  @Test
  public void testTopicProjectChangeAppliesAfterPollingInterval() throws SQLException {
    // Arrange
    ManualTicker ticker = new ManualTicker();
    HopsAclAuthorizer authorizer = authorizerWithRealCaches(ticker);
    Mockito.when(dbConnection.getTopicProject("topic1")).thenReturn(142, 143);
    Mockito.when(dbConnection.getProjectRole("p1", "user")).thenReturn(new Pair<>(142, Consts.DATA_OWNER));
    Mockito.when(dbConnection.getProjectRole("p2", "user")).thenReturn(new Pair<>(143, Consts.DATA_OWNER));

    Action write = buildAction("write", "TOPIC", "topic1");
    Action read = buildAction("read", "TOPIC", "topic1");

    // Act + Assert
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizer.authorize("p1__user", write));
    ticker.advanceMs(10001L);
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizer.authorize("p1__user", write));
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizer.authorize("p1__user", read));
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizer.authorize("p2__user", write));
  }

  @Test
  public void testEmptyTopicLookupAppliesAfterPollingInterval() throws SQLException {
    // Arrange
    ManualTicker ticker = new ManualTicker();
    HopsAclAuthorizer authorizer = authorizerWithRealCaches(ticker);
    Mockito.when(dbConnection.getTopicProject("topic1")).thenReturn(142, (Integer) null);
    Mockito.when(dbConnection.getProjectRole("p1", "user")).thenReturn(new Pair<>(142, Consts.DATA_OWNER));

    Action read = buildAction("read", "TOPIC", "topic1");

    // Act + Assert
    Assertions.assertEquals(AuthorizationResult.ALLOWED, authorizer.authorize("p1__user", read));
    ticker.advanceMs(10001L);
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizer.authorize("p1__user", read));
  }

  @ParameterizedTest
  @CsvSource({
      // topic, project of the user, role, operation, expected
      "p1_file_events, 119, Data owner, read, ALLOWED",
      "p1_file_events, 119, Data scientist, read, ALLOWED",
      "p1_file_events, 119, Data scientist, describe, ALLOWED",
      "p1_file_events, 119, Data owner, write, DENIED",
      "p1_file_events, 119, Data owner, create, DENIED",
      "p1_file_events, 119, Data owner, delete, DENIED",
      // a project that the feature store is shared with
      "p1_file_events, 120, Data owner, read, DENIED",
      "p1_file_events, 120, Data owner, describe, DENIED",
      "p1_other, 119, Data owner, write, ALLOWED",
      "p1_other, 120, Data owner, read, ALLOWED",
  })
  public void testFileEventsTopic(String topic, int userProject, String role, String operation,
      AuthorizationResult expected) throws ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(topic)).thenReturn(119);
    Mockito.when(userProjectCache.get(anyString())).thenReturn(new Pair<>(userProject, role));
    Mockito.when(projectShareCache.get(any())).thenReturn(Consts.READ_ONLY);

    // Act + Assert
    Assertions.assertEquals(expected,
        hopsAclAuthorizer.authorize("project__user", buildAction(operation, "TOPIC", topic)));
  }

  @Test
  public void testFileEventsTopicFormerMember() throws ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenReturn(119);
    Mockito.when(userProjectCache.get(anyString())).thenThrow(new CacheLoader.InvalidCacheLoadException(""));

    // Act + Assert
    Assertions.assertEquals(AuthorizationResult.DENIED,
        hopsAclAuthorizer.authorize("project__user", buildAction("read", "TOPIC", "p1_file_events")));
  }

  // The caches configure() builds, over the mocked database, expiring after 10 s of the given clock
  private HopsAclAuthorizer authorizerWithRealCaches(ManualTicker ticker) {
    HopsAclAuthorizer authorizer = new HopsAclAuthorizer(null, null, null, dbConnection);
    authorizer.buildCaches(10000L, 100L, ticker);
    return authorizer;
  }

  @Test
  public void testAuthorizeMissingPrincipal() throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenReturn(120);
    Mockito.when(userProjectCache.get(anyString())).thenThrow(new CacheLoader.InvalidCacheLoadException(""));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(1)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(1)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(0)).get(any());
  }

  @Test
  public void testAuthorizePrincipalException() throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenReturn(120);
    Mockito.when(userProjectCache.get(anyString())).thenThrow(new ExecutionException(new SQLException()));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(2)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(2)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(0)).get(any());
  }

  @Test
  public void testAuthorizeMissingShared() throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenReturn(120);
    Mockito.when(userProjectCache.get(anyString())).thenReturn(new Pair<>(119, Consts.DATA_OWNER));
    Mockito.when(projectShareCache.get(any())).thenThrow(new CacheLoader.InvalidCacheLoadException(""));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(1)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(1)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(1)).get(any());
  }

  @Test
  public void testAuthorizeSharedException() throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenReturn(120);
    Mockito.when(userProjectCache.get(anyString())).thenReturn(new Pair<>(119, Consts.DATA_OWNER));
    Mockito.when(projectShareCache.get(any())).thenThrow(new ExecutionException(new SQLException()));

    Action action = buildAction("describe", "TOPIC", "test");

    // Act
    AuthorizationResult authorizationResult = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.DENIED, authorizationResult);
    Mockito.verify(topicProjectCache, Mockito.times(2)).get(anyString());
    Mockito.verify(userProjectCache, Mockito.times(2)).get(anyString());
    Mockito.verify(projectShareCache, Mockito.times(2)).get(any());
  }

  @ParameterizedTest
  @CsvSource({
      // TOPIC (project matters only for topics)
        // Same project
      "119, 119, Data owner,      WRITE,  TOPIC,    , ALLOWED",
      "119, 119, Data scientist,  WRITE,  TOPIC,    , DENIED",
      "119, 119, Data owner,      CREATE,  TOPIC,    , ALLOWED",
      "119, 119, Data scientist,  CREATE,  TOPIC,    , DENIED",
      "119, 119, Data owner,      READ,  TOPIC,     , ALLOWED",
      "119, 119, Data scientist,  READ,  TOPIC,     , ALLOWED",
      "119, 119, Data owner,      DESCRIBE,  TOPIC, , ALLOWED",
      "119, 119, Data scientist,  DESCRIBE,  TOPIC, , ALLOWED",
        // Shared with READ_ONLY permission
      "119, 120, Data owner,      WRITE,  TOPIC,    READ_ONLY,  DENIED",
      "119, 120, Data scientist,  WRITE,  TOPIC,    READ_ONLY,  DENIED",
      "119, 120, Data owner,      CREATE,  TOPIC,    READ_ONLY,  DENIED",
      "119, 120, Data scientist,  CREATE,  TOPIC,    READ_ONLY,  DENIED",
      "119, 120, Data owner,      READ,  TOPIC,     READ_ONLY,  ALLOWED",
      "119, 120, Data scientist,  READ,  TOPIC,     READ_ONLY,  ALLOWED",
      "119, 120, Data owner,      DESCRIBE,  TOPIC, READ_ONLY,  ALLOWED",
      "119, 120, Data scientist,  DESCRIBE,  TOPIC, READ_ONLY,  ALLOWED",
        // Shared with not supported permission
      "119, 120, Data owner,      WRITE,  TOPIC,    EDITABLE,   DENIED",
      "119, 120, Data scientist,  WRITE,  TOPIC,    EDITABLE,   DENIED",
      "119, 120, Data owner,      CREATE,  TOPIC,    EDITABLE,   DENIED",
      "119, 120, Data scientist,  CREATE,  TOPIC,    EDITABLE,   DENIED",
      "119, 120, Data owner,      READ,  TOPIC,     EDITABLE,   DENIED",
      "119, 120, Data scientist,  READ,  TOPIC,     EDITABLE,   DENIED",
      "119, 120, Data owner,      DESCRIBE,  TOPIC, EDITABLE,   DENIED",
      "119, 120, Data scientist,  DESCRIBE,  TOPIC, EDITABLE,   DENIED",
      // GROUP
      "119, 119, Data owner,      READ,  GROUP,     , ALLOWED",
      "119, 119, Data scientist,  READ,  GROUP,     , ALLOWED",
      // CLUSTER (only IDEMPOTENT_WRITE is allowed)
      "119, 119, Data owner,      IDEMPOTENT_WRITE,  CLUSTER, , ALLOWED",
      "119, 119, Data scientist,  IDEMPOTENT_WRITE,  CLUSTER, , ALLOWED",
      "119, 119, Data owner,      WRITE,  CLUSTER, , DENIED",
      "119, 119, Data scientist,  WRITE,  CLUSTER, , DENIED",
  })
  public void testAuthorizeAllow(int topicProjectId, int userProjectId, String projectRole, String operationName, String resourceName,
                                 String sharePermission, String expectedResult)
      throws UnknownHostException, ExecutionException {
    // Arrange
    Mockito.when(topicProjectCache.get(anyString())).thenReturn(topicProjectId);
    Mockito.when(userProjectCache.get(anyString())).thenReturn(new Pair<>(userProjectId, projectRole));
    Mockito.when(projectShareCache.get(any())).thenReturn(sharePermission);

    Action action = buildAction(operationName, resourceName, "test");

    // Act
    AuthorizationResult result = hopsAclAuthorizer.authorize("project__user", action);

    // Assert
    Assertions.assertEquals(AuthorizationResult.valueOf(expectedResult), result);
    if (ResourceType.TOPIC.equals(ResourceType.fromString(resourceName))) {
      Mockito.verify(topicProjectCache, Mockito.times(1)).get(anyString());
      Mockito.verify(userProjectCache, Mockito.times(1)).get(anyString());
      if (sharePermission != null) {
        Mockito.verify(projectShareCache, Mockito.times(1)).get(any());
      }
    }
  }

  @ParameterizedTest
  @CsvSource({
      // super user
      "user, principal_type:user, true",
      "user, 'principal_type:CN=user,O=io.strimzi', true",
      "user, principal_type:user;principal_type:user1;principal_type:user2, true",
      // super user with alternative name
      "user;user1;user2, principal_type:user, true",
      "user;user1;user2, 'principal_type:CN=user,O=io.strimzi;principal_type:CN=user3,O=io.strimzi', true",
      "user;user1;user2, principal_type:user;principal_type:user3;principal_type:user5, true",
      // not super user
      "user, '', false",
      "user, principal_type:user1, false",
      "user, 'principal_type:CN=user1,O=io.strimzi', false",
      "user3, principal_type:user;principal_type:user1;principal_type:user2, false",
      // not super user with alternative name
      "user;user1;user2, principal_type:user3, false",
      "user;user1;user2, 'principal_type:CN=user3,O=io.strimzi;principal_type:CN=user4,O=io.strimzi', false",
      "user;user1;user2, principal_type:user3;principal_type:user4;principal_type:user5, false"
  })
  public void testIsSuperUser(String principalName, String superUsersStr, boolean expectedResult) {
    // Arrange
    hopsAclAuthorizer.setSuperUsers(superUsersStr);

    List<String> subjectNames = Arrays.asList(principalName.split(Consts.SEMI_COLON));

    // Act
    boolean result = hopsAclAuthorizer.isSuperUser(subjectNames);

    // Assert
    Assertions.assertEquals(expectedResult, result);
  }

  private RequestContext buildRequestContext(KafkaPrincipal principal) throws UnknownHostException {
    return new RequestContext(
        null,
        null,
        InetAddress.getByName("10.0.2.15"),
        principal,
        null,
        null,
        null,
        false);
  }

  private static class ManualTicker extends Ticker {
    private long nanos;

    @Override
    public long read() {
      return nanos;
    }

    void advanceMs(long ms) {
      nanos += TimeUnit.MILLISECONDS.toNanos(ms);
    }
  }

  private Action buildAction(String operationName, String resourceName, String topicName) {
    return new Action(
        AclOperation.fromString(operationName),
        new ResourcePattern(ResourceType.fromString(resourceName), topicName, PatternType.LITERAL),
        0, false, false
    );
  }
}