package io.hops.kafka;

import com.google.common.base.Ticker;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import org.apache.kafka.common.Endpoint;
import org.apache.kafka.common.acl.AclBinding;
import org.apache.kafka.common.acl.AclBindingFilter;
import org.apache.kafka.common.acl.AclOperation;
import org.apache.kafka.common.errors.CoordinatorLoadInProgressException;
import org.apache.kafka.common.errors.CoordinatorNotAvailableException;
import org.apache.kafka.common.errors.LeaderNotAvailableException;
import org.apache.kafka.common.internals.Topic;
import org.apache.kafka.common.protocol.ApiKeys;
import org.apache.kafka.common.resource.ResourceType;
import org.apache.kafka.common.security.auth.KafkaPrincipal;
import org.apache.kafka.server.authorizer.AclCreateResult;
import org.apache.kafka.server.authorizer.AclDeleteResult;
import org.apache.kafka.server.authorizer.Action;
import org.apache.kafka.server.authorizer.AuthorizableRequestContext;
import org.apache.kafka.server.authorizer.AuthorizationResult;
import org.apache.kafka.server.authorizer.Authorizer;
import org.apache.kafka.server.authorizer.AuthorizerServerInfo;

import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import org.javatuples.Pair;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 *
 * Authorizer class for HopsWorks Kafka. Authorizer project users by extracting their project specific name from
 * the SSL/TLS certificate CN field.
 * <p>
 */
public class HopsAclAuthorizer implements Authorizer {
  
  private static final Logger LOGGER = LoggerFactory.getLogger("kafka.authorizer.logger");
  // Requests that clients send again on COORDINATOR_NOT_AVAILABLE. See authorize().
  private static final Set<Short> COORDINATOR_REQUESTS = Set.of(ApiKeys.OFFSET_COMMIT.id, ApiKeys.OFFSET_DELETE.id,
      ApiKeys.CONSUMER_GROUP_HEARTBEAT.id);
  //List of users that will be treated as superusers and will have access to
  //all the resources for all actions from all posts, defaults to no superusers.
  private Set<KafkaPrincipal> superUsers = new HashSet<>();
  //Identifies if work with __consumer_offsets topic is allowed.
  private boolean consumerOffsetsAccessAllowed = false;

  private DbConnection dbConnection;

  // topicName -> topicProjectId
  private LoadingCache<String, Integer> topicProject;
  // principalName (aka. projectName__username) -> userProjectId, userRole
  private LoadingCache<String, Pair<Integer, String>> userProject;
  // topicProjectId, userProjectId -> sharePermission
  private LoadingCache<Pair<Integer, Integer>, String> projectShare;

  public HopsAclAuthorizer() {}

  // For testing
  protected HopsAclAuthorizer(LoadingCache<String, Integer> topicProjectCache,
                              LoadingCache<String, Pair<Integer, String>> userProjectCache,
                              LoadingCache<Pair<Integer, Integer>, String> projectShareCache,
                              DbConnection dbConnection) {
    this.topicProject = topicProjectCache;
    this.userProject = userProjectCache;
    this.projectShare = projectShareCache;
    this.dbConnection = dbConnection;
  }

  /**
   * Guaranteed to be called before any authorize call is made.
   *
   * @param configs
   */
  @Override
  public void configure(java.util.Map<String, ?> configs) {
    Object superUserObj = configs.get(Consts.SUPERUSERS_PROP);
    if (superUserObj != null) {
      setSuperUsers((String) superUserObj);
    }

    Object consumerOffsetsAccessAllowedObj = configs.get(Consts.CONSUMER_OFFSETS_ACCESS_ALLOWED);
    if (consumerOffsetsAccessAllowedObj != null) {
      consumerOffsetsAccessAllowed = Boolean.parseBoolean((String) consumerOffsetsAccessAllowedObj);
    }

    //initialize database connection.
    dbConnection = new DbConnection(
        configs.get(Consts.DATABASE_URL).toString(),
        configs.get(Consts.DATABASE_USERNAME).toString(),
        configs.get(Consts.DATABASE_PASSWORD).toString(),
        Integer.parseInt(configs.get(Consts.DATABASE_MAX_POOL_SIZE).toString()),
        configs.get(Consts.DATABASE_CACHE_PREPSTMTS).toString(),
        configs.get(Consts.DATABASE_PREPSTMT_CACHE_SIZE).toString(),
        configs.get(Consts.DATABASE_PREPSTMT_CACHE_SQL_LIMIT).toString(),
        // Optional, and never fatal: brokers deployed before this key existed do not set it,
        // and a bad value must not throw out of configure().
        DbConnection.resolveConnectionTimeoutMs(configs.get(Consts.DATABASE_CONNECTION_TIMEOUT_MS)));

    long expireDuration = Long.parseLong(String.valueOf(configs.get(Consts.DATABASE_ACL_POLLING_FREQUENCY_MS)));
    long cacheMaxSize = Long.parseLong(String.valueOf(configs.get(Consts.CACHE_MAX_SIZE)));
    buildCaches(expireDuration, cacheMaxSize, Ticker.systemTicker());
  }

  void buildCaches(long expireDuration, long cacheMaxSize, Ticker ticker) {
    topicProject = CacheBuilder.newBuilder()
        .maximumSize(cacheMaxSize)
        // Deliberate, see FSTORE-2184.
        .expireAfterWrite(expireDuration, TimeUnit.MILLISECONDS)
        .ticker(ticker)
        .build(new CacheLoader<String, Integer>() {
          @Override
          public Integer load(String topicName) throws SQLException {
            LOGGER.info("Getting topics project. topicName: {}", topicName);
            return dbConnection.getTopicProject(topicName);
          }
        });
    userProject = CacheBuilder.newBuilder()
        .expireAfterWrite(expireDuration, TimeUnit.MILLISECONDS)
        .ticker(ticker)
        .build(new CacheLoader<String, Pair<Integer, String>>() {
          @Override
          public Pair<Integer, String> load(String principalName) throws SQLException {
            String[] principalNameSplit = principalName.split(Consts.PROJECT_USER_DELIMITER);
            String projectName = principalNameSplit[0];
            String username = principalNameSplit[1];
            LOGGER.info("Getting users project role. projectName: {}, username: {}",
                projectName, username);
            return dbConnection.getProjectRole(projectName, username);
          }
        });
    projectShare = CacheBuilder.newBuilder()
        .expireAfterWrite(expireDuration, TimeUnit.MILLISECONDS)
        .ticker(ticker)
        .build(new CacheLoader<Pair<Integer, Integer>, String>() {
          @Override
          public String load(Pair<Integer, Integer> pair) throws SQLException {
            int topicProjectId = pair.getValue0();
            int userProjectId = pair.getValue1();
            LOGGER.info("Getting project share permission. topicProjectId: {}, userProjectId: {}",
                topicProjectId, userProjectId);
            return dbConnection.getSharedProject(userProjectId, topicProjectId);
          }
        });
  }

  @Override
  public Map<Endpoint, ? extends CompletionStage<Void>> start(AuthorizerServerInfo authorizerServerInfo) {
    // Nothing major to do during the startup. We could potentially warm up the caches.
    return new HashMap<>();
  }

  @Override
  public List<AuthorizationResult> authorize(AuthorizableRequestContext requestContext, List<Action> list) {
    KafkaPrincipal principal = requestContext.principal();
    String host = requestContext.clientAddress().getHostAddress();
    List<String> subjectNames = Arrays.asList(principal.getName().split(Consts.SEMI_COLON));
    String principalName = getPrincipalName(subjectNames);

    LOGGER.debug("authorize :: session: {}", requestContext);
    LOGGER.debug("authorize :: subjectNames: {}", subjectNames);
    LOGGER.debug("authorize :: principal.name: {}", principalName);
    LOGGER.debug("authorize :: principal.type: {}", principal.getPrincipalType());
    LOGGER.debug("authorize :: host: {}", host);

    if (principalName.equalsIgnoreCase(Consts.ANONYMOUS)) {
      LOGGER.info("No Acl found for cluster authorization, user: {}", principalName);
      return list.stream()
        .map(a -> AuthorizationResult.DENIED)
        .collect(Collectors.toList());
    }

    if (isSuperUser(subjectNames)) {
      LOGGER.info("Super user cluster authorization, user: {}", principalName);
      return list.stream()
        .map(a -> AuthorizationResult.ALLOWED)
        .collect(Collectors.toList());
    }

    try {
      return list.stream()
          .map(a -> authorize(principalName, a))
          .collect(Collectors.toList());
    } catch (LeaderNotAvailableException e) {
      // Clients try LEADER_NOT_AVAILABLE again on every request but these, where they expect the coordinator's.
      // On COORDINATOR_NOT_AVAILABLE librdkafka looks the coordinator up and never asks for the offsets again.
      if (requestContext.requestType() == ApiKeys.OFFSET_FETCH.id) {
        throw new CoordinatorLoadInProgressException(e.getMessage());
      }
      if (COORDINATOR_REQUESTS.contains((short) requestContext.requestType())) {
        throw new CoordinatorNotAvailableException(e.getMessage());
      }
      throw e;
    }
  }

  public AuthorizationResult authorize(String principalName, Action action) {
    ResourceType resourceType = action.resourcePattern().resourceType();
    String resourceName = action.resourcePattern().name();
    AclOperation operation = action.operation();

    LOGGER.info("User '{}' performs '{}' on resource '{}' named '{}'",
      principalName, operation.toString(), resourceType, resourceName);

    switch (resourceType) {
      case CLUSTER:
        if (operation.equals(AclOperation.IDEMPOTENT_WRITE)) {
          return AuthorizationResult.ALLOWED;
        }
        return AuthorizationResult.DENIED;
      case GROUP:
        return AuthorizationResult.ALLOWED;
      case TOPIC:
        if ("__consumer_offsets".equals(resourceName)) {
          return consumerOffsetsAccessAllowed ? AuthorizationResult.ALLOWED : AuthorizationResult.DENIED;
        }
        // No topic has such a name. Its lookup can fail on the column's character set, and never succeeds.
        if (!Topic.isValid(resourceName)) {
          return AuthorizationResult.DENIED;
        }
    
        return authorizeProjectUser(resourceName, principalName, operation);
      default:
        return AuthorizationResult.DENIED;
    }
  }

  @Override
  public List<? extends CompletionStage<AclCreateResult>> createAcls(
      AuthorizableRequestContext authorizableRequestContext, List<AclBinding> list) {
    return null;
  }

  @Override
  public List<? extends CompletionStage<AclDeleteResult>> deleteAcls(
      AuthorizableRequestContext authorizableRequestContext, List<AclBindingFilter> list) {
    return null;
  }

  @Override
  public Iterable<AclBinding> acls(AclBindingFilter aclBindingFilter) {
    return null;
  }

  @Override
  public AuthorizationResult authorizeByResourceType(AuthorizableRequestContext requestContext,
                                                     AclOperation operation, ResourceType resource) {
    return AuthorizationResult.DENIED;
  }

  /**
   * True when the failure is HikariCP giving up on handing out a connection, which it reports
   * as SQLTransientConnectionException ("Connection is not available, request timed out").
   * Walks the cause chain because the cache wraps whatever the loader threw.
   */
  private static boolean isConnectionUnavailable(Throwable t) {
    for (Throwable c = t; c != null; c = c.getCause()) {
      if (c instanceof SQLTransientConnectionException) {
        return true;
      }
    }
    return false;
  }

  /**
   * Allows or denies on what the database says. When it cannot be asked, this throws an error that clients try
   * again: they take a denial as final, and a producer then drops the rows in its queue.
   */
  private AuthorizationResult authorizeProjectUser(String topicName, String principalName, AclOperation operation) {
    int tries = 2;
    while (tries > 0) {
      try {
        // get topic related info
        int topicProjectId = topicProject.get(topicName);

        // get user related info
        Pair<Integer, String> pair = userProject.get(principalName);
        int userProjectId = pair.getValue0();
        String userRole = pair.getValue1();

        if (topicProjectId == userProjectId) {
          // Working on the same project
          LOGGER.debug("Topic: '{}' on the same project", topicName);
          return authorizeOperation(operation, userRole);
        } else {
          // Working on the shared project
          LOGGER.debug("Topic: '{}' on shared project", topicName);
          String sharePermission = projectShare.get(new Pair<>(topicProjectId, userProjectId));
          return authorizePermission(operation, sharePermission);
        }
      } catch (ExecutionException e) {
        // A pool timeout means the database is unreachable, not that this attempt was
        // unlucky, so retrying only spends another full connectionTimeout on a
        // request-handler thread and doubles the stall the broker suffers during an outage.
        // Every other ExecutionException keeps the retry, which is what covers a transient
        // driver error.
        if (isConnectionUnavailable(e)) {
          // Logged by the lookups that asked the database: the others are as many as the clients' retries.
          if (!(e.getCause() instanceof DbConnection.DatabaseAwayException)) {
            LOGGER.error("Database unreachable while authorizing user '{}' to perform '{}' on topic '{}';"
                + " the client is told to try again", principalName, operation.toString(), topicName, e.getCause());
          }
          break;
        }
        tries--;
        LOGGER.error("Failed to authorize user '{}' to perform '{}' on topic '{}', retries left: {}",
            principalName, operation.toString(), topicName, tries, e.getCause());
      } catch (CacheLoader.InvalidCacheLoadException e) {
        // This exception is thrown if cache result is 'null' (nothing in database)
        return AuthorizationResult.DENIED;
      }
    }
    throw new LeaderNotAvailableException("The database that holds the project members does not answer");
  }

  protected AuthorizationResult authorizePermission(AclOperation operation, String sharePermission) {
    switch (sharePermission) {
      case Consts.READ_ONLY:
        return authorizeOperation(operation, Consts.DATA_SCIENTIST);
      case Consts.EDITABLE_BY_OWNERS:
      case Consts.EDITABLE:
      default:
        return AuthorizationResult.DENIED;
    }
  }

  protected AuthorizationResult authorizeOperation(AclOperation operation, String userRole) {
    switch (operation) {
      case WRITE:
      case CREATE:
        return Consts.DATA_OWNER.equals(userRole) ? AuthorizationResult.ALLOWED : AuthorizationResult.DENIED;
      case READ:
      case DESCRIBE:
        return AuthorizationResult.ALLOWED;
      default:
        return AuthorizationResult.DENIED;
    }
  }
  
  protected boolean isSuperUser(List<String> subjectNames) {
    // to be considered a super user there has to be an intersection between user subject names and super users
    if (superUsers.stream().anyMatch(su -> subjectNames.contains(su.getName()))) {
      LOGGER.debug(
          "principal = {} is a super user, allowing operation without checking acls.", getPrincipalName(subjectNames));
      return true;
    }
    LOGGER.debug("principal = {} is not a super user.", getPrincipalName(subjectNames));
    return false;
  }

  private String getPrincipalName(List<String> subjectNames) {
    return subjectNames.get(0); // the first cert name is principal name
  }

  @Override
  public void close() {
    dbConnection.close();
  }

  protected void setSuperUsers(String superUsersStr) {
    for (String user : superUsersStr.split(Consts.SEMI_COLON)) {
      if (user.isEmpty()) {
        continue;
      }
      String[] userSplits = user.split(Consts.COLON_SEPARATOR);
      superUsers.add(new KafkaPrincipal(userSplits[0], HopsPrincipalBuilder.getPrincipalName(userSplits[1])));
    }
    LOGGER.debug("superUsers = {}", superUsers);
  }
}
