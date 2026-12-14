# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [2.2.0] - 2026-12-15
### :magic_wand: Added
* [Connection Lifetime Plugin](../docs/user-guide/using-plugins/UsingTheConnectionLifetimePlugin.md) (`connectionLifetime`), which closes a physical connection or reconnects to the original host once it has been in use for `connectionLifetimeMs` ([PR #624](https://github.com/aws/aws-advanced-go-wrapper/pull/624)).
  * `InternalPooledConnectionProvider` evicts connections that the Connection Lifetime Plugin closes, so the pool closes an expired physical connection instead of reusing it. Custom providers can opt in by implementing `driver_infrastructure.ConnectionEvictor`.
* `AwsWrapperError` has a `Cause` field and an `Unwrap` method, so `errors.Is` and `errors.As` can reach the error it wraps ([PR #624](https://github.com/aws/aws-advanced-go-wrapper/pull/624)).
* The `aurora-db-cluster-group-mysql` and `aurora-db-cluster-group-pg` dialects, which an [Aurora DB cluster group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) routing endpoint now resolves to. The wrapper no longer queries the router, and no longer promotes it to an Aurora dialect with a topology host list ([documentation](../docs/user-guide/DatabaseDialects.md#db-cluster-group-routing-endpoints), [PR #630](https://github.com/aws/aws-advanced-go-wrapper/pull/630)).
* Recognition of DB cluster group and data group endpoints, which are now identified as the `RDS_CLUSTER_GROUP_WRITER`, `RDS_CLUSTER_GROUP_READER`, `RDS_DATA_GROUP_WRITER` and `RDS_DATA_GROUP_READER` URL types rather than as a writer cluster endpoint ([PR #623](https://github.com/aws/aws-advanced-go-wrapper/pull/623)).

### :bug: Fixed
* `verifyInitialConnectionType` had no effect on an IP address or a custom domain, the two endpoint forms that cannot imply a role from their name, so the [Aurora Initial Connection Strategy Plugin](../docs/user-guide/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md) could not replace an out-of-date endpoint behind a CNAME ([Issue #588](https://github.com/aws/aws-advanced-go-wrapper/issues/588), [PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).
* `roundRobinHostWeightPairs` and `roundRobinDefaultWeight` were forwarded into the target driver's DSN instead of being consumed by the wrapper, so setting either one documented in [Reader Selection Strategies](../docs/user-guide/ReaderSelectionStrategies.md) made the database reject the connection ([PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).
* A MySQL DSN whose user or password contains `@` or `/` had its credentials, host and port read from the wrong part of the string, so the connection went to the wrong host or was refused. The boundary is now found by trying each candidate position and keeping the first whose remainder parses as a whole DSN ([PR #629](https://github.com/aws/aws-advanced-go-wrapper/pull/629), [PR #635](https://github.com/aws/aws-advanced-go-wrapper/pull/635)).
* A MySQL DSN carrying an `@` in one parameter value and a `/` in a later one, such as the `idpUsername` and `iamIdpArn` pair the [Federated Auth Plugin](../docs/user-guide/using-plugins/UsingTheFederatedAuthPlugin.md) documents, had its credential boundary placed inside the parameter value, so the host came out empty and the connection failed ([PR #637](https://github.com/aws/aws-advanced-go-wrapper/pull/637)).
* A MySQL DSN whose address is a literal IPv6 address, such as `tcp([de:ad:be:ef::ca:fe]:80)`, was split on the first colon, so neither the host nor the port was read correctly ([PR #637](https://github.com/aws/aws-advanced-go-wrapper/pull/637)).

### :crab: Changed
* `verifyInitialConnectionType` now logs a warning on an unrecognized value, which is still treated as unset, and accepts `none` to decline verification on any endpoint. See [Endpoint Compatibility](../docs/user-guide/CompatibilityEndpoints.md) ([PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).
* An initial connection whose role cannot be verified within `initialConnectionRetryTimeoutMs` now fails instead of returning the unverified connection, when `verifyInitialConnectionType` is set. Where the role is implied by the endpoint name rather than by that parameter, the connection opened through the original endpoint is still returned, as before ([PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).
* `verifyInitialConnectionType` on an IP address or custom domain requires `clusterInstanceHostPattern`, and fails immediately if it is unset rather than retrying for the full timeout ([PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).
* A statement's SQL is analyzed once per call instead of once per plugin that asks about it, and the result is available from `PluginService.GetLastSqlAnalysis()` ([PR #618](https://github.com/aws/aws-advanced-go-wrapper/pull/618)).

## [2.1.1] - 2026-10-09
### :crab: Changed
* Raise the minimum Go version to 1.26.
* Update various dependencies.

## [2.1.0] - 2026-09-08

### :magic_wand: Added
* `NewAllowedAndBlockedHostsWithRole`, which adds a host-role requirement to a permission set ([PR #584](https://github.com/aws/aws-advanced-go-wrapper/pull/584)).
  * `NewAllowedAndBlockedHosts` keeps its signature and its meaning of "no role requirement", but is deprecated in favour of it.
* `IsReadOnlyError` on the `ErrorHandler`, `DriverDialect` and `PluginService` interfaces, so the [Failover Plugin](../docs/user-guide/using-plugins/UsingTheFailoverPlugin.md) fails over when a write reaches a reader and `failoverMode` is `strict-writer` ([PR #517](https://github.com/aws/aws-advanced-go-wrapper/pull/517)).

### :bug: Fixed
* A MySQL DSN whose user or password contains a space was detected as a PostgreSQL keyword/value DSN, so the host, port and credentials were silently dropped and the password was left unmasked in log and error messages ([Issue #587](https://github.com/aws/aws-advanced-go-wrapper/issues/587)).
* [Custom Endpoint plugin](../docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md) not filtering hosts during connect. The plugin now requires `rds:DescribeDBClusterEndpoints` ([PR #583](https://github.com/aws/aws-advanced-go-wrapper/pull/583)).
* Failover did not trigger when a connection was closed while a call was in flight, and the transaction state was reported incorrectly afterwards ([PR #582](https://github.com/aws/aws-advanced-go-wrapper/pull/582)).

## [2.0.3] - 2026-07-29
### :bug: Fixed
* Coalesce concurrent MonitorManager initialization to prevent untracked duplicates monitors ([Issue #502](https://github.com/aws/aws-advanced-go-wrapper/issues/502)).
* Minor regex fixes for mask-helper ([PR #494](https://github.com/aws/aws-advanced-go-wrapper/pull/494)).
* Pooled connections created with stale credentials ([PR #452](https://github.com/aws/aws-advanced-go-wrapper/pull/452)).

### :crab: Changed
* Refactor PG SQL queries for Global Databases to be fully qualified ([PR #523](https://github.com/aws/aws-advanced-go-wrapper/pull/523)).

## [2.0.2] - 2026-07-02
### :bug: Fixed
* Thread-safe plugin and driver registration ([PR #459](https://github.com/aws/aws-advanced-go-wrapper/pull/459)).
* Proper mutex synchronization across various components and thread-safe map access ([PR #462](https://github.com/aws/aws-advanced-go-wrapper/pull/462)).

### :crab: Changed
* Driver method have descriptors/flags that help define execution behavior ([PR #463](https://github.com/aws/aws-advanced-go-wrapper/pull/463)).
* Various performance optimizations. To learn more, see ([PR #471](https://github.com/aws/aws-advanced-go-wrapper/pull/471)).

## [2.0.1] - 2026-05-26
### :crab: Changed
* Refactor PG SQL queries to be fully qualified ([Commit #a07683f](https://github.com/aws/aws-advanced-go-wrapper/commit/a07683f09f69e972a460640e5cc3845de7a97489)). 

### :bug: Fixed
* Remove registered dialects check so that custom driver dialects will not be blocked ([PR #431](https://github.com/aws/aws-advanced-go-wrapper/pull/431)).

## [2.0.0] - 2026-04-06
### :boom: Breaking Changes

> [!WARNING]\
> 2.0 removes the suggested ClusterId functionality ([PR #355](https://github.com/aws/aws-advanced-go-wrapper/pull/355)).
> #### Suggested ClusterId Functionality
> Prior to this change, the wrapper would generate a unique cluster ID based on the connection string and the cluster topology; however, in some cases (such as custom endpoints, IP addresses, and CNAME aliases, etc), the wrapper would generate an incorrect identifier. Removing the suggested cluster id functionality was needed to prevent applications with several clusters from relying on incorrect topology during failover and possibly failing to complete failover successfully.
> #### Migration
> | Number of Database Clusters in Use | Requires Changes | Action Items                                                                                                                                                                                                                                                                                                                                                                            |
> |------------------------------------|------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
> | Single database cluster            | No               | No changes required                                                                                                                                                                                                                                                                                                                                                                     |
> | Multiple database clusters         | Yes              | Review all connection strings and add mandatory `clusterId` parameter. See [Cluster ID documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/ClusterId.md) for configuration details |

> [!WARNING]\
> 2.0.0 changes the `ConnectionPluginFactory.GetInstance` method signature.
> #### ConnectionPluginFactory.GetInstance Signature Change
> The `ConnectionPluginFactory.GetInstance(PluginService, *RWMap)` method has been replaced with `ConnectionPluginFactory.GetInstance(ServicesContainer, *RWMap)`.
> The `ServicesContainer` provides access to the `PluginService` via `servicesContainer.GetPluginService()`, as well as other services.
> If you have created custom `ConnectionPluginFactory` implementations, update them as shown below.
> #### Migration
> ```go
> // Before
> func (f MyPluginFactory) GetInstance(pluginService driver_infrastructure.PluginService, props *utils.RWMap[string, string]) (driver_infrastructure.ConnectionPlugin, error) {
>     return NewMyPlugin(pluginService, props)
> }
>
> // After
> func (f MyPluginFactory) GetInstance(servicesContainer driver_infrastructure.ServicesContainer, props *utils.RWMap[string, string]) (driver_infrastructure.ConnectionPlugin, error) {
>     return NewMyPlugin(servicesContainer.GetPluginService(), props)
> }
> ```

### :magic_wand: Added
* Global Database (GDB) Support, including:
  * Aurora GDB Host List Provider Infrastructure ([PR #355](https://github.com/aws/aws-advanced-go-wrapper/pull/355)). For more information, see the [Global Databases documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/GlobalDatabases.md).
  * GDB Failover Plugin ([PR #381](https://github.com/aws/aws-advanced-go-wrapper/pull/381)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheGdbFailoverPlugin.md).
  * GDB Auth Support ([PR #398](https://github.com/aws/aws-advanced-go-wrapper/pull/398)):
    * [IAM Authentication Plugin](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheIamAuthenticationPlugin.md#using-iam-authentication-with-global-databases)
    * [Okta Authentication Plugin](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheOktaAuthPlugin.md#using-okta-authentication-with-global-databases)
    * [Federated Authentication Plugin](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheFederatedAuthPlugin.md#using-federated-authentication-with-global-databases)
  * GDB Read/Write Splitting Plugin ([PR #401](https://github.com/aws/aws-advanced-go-wrapper/pull/401)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheGdbReadWriteSplittingPlugin.md).
* Failover Plugin: `clusterTopologyConnectTimeoutMs` and `clusterTopologySocketTimeoutMs` connection parameters for configuring topology query timeouts ([PR #381](https://github.com/aws/aws-advanced-go-wrapper/pull/381)). For more information, see the [Failover Plugin documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheFailoverPlugin.md).

### :bug: Fixed
* Wrong host ID in host info ([PR #333](https://github.com/aws/aws-advanced-go-wrapper/pull/333)).
* Do not consider XX000 errors as network-related errors ([PR #334](https://github.com/aws/aws-advanced-go-wrapper/pull/334)).
* Minor blue/green fixes ([PR #343](https://github.com/aws/aws-advanced-go-wrapper/pull/343)).
* Fix issue with blue/green metadata for PG databases ([PR #348](https://github.com/aws/aws-advanced-go-wrapper/pull/348)).
* Read messages from embedded FS ([PR #409](https://github.com/aws/aws-advanced-go-wrapper/pull/409)).

### :crab: Changed
* Remove IP Address checking in staleDnsHelper ([PR #363](https://github.com/aws/aws-advanced-go-wrapper/pull/363)).
* Read/Write Splitting no longer uses a query to toggle between read and read/write mode ([PR #407](https://github.com/aws/aws-advanced-go-wrapper/pull/407)).

## [1.4.0] - 2026-02-03
### :magic_wand: Added
* Support for EU, AU, and UK domains ([PR #325](https://github.com/aws/aws-advanced-go-wrapper/pull/325)).

### :bug: Fixed
* Embed messages file to allow it to be bundled in with binary ([Issue #301](https://github.com/aws/aws-advanced-go-wrapper/issues/301)).
* During B/G switchover, ensure IAM host name should be based on green host ([PR #321](https://github.com/aws/aws-advanced-go-wrapper/pull/321)).
* Address race conditions associated with PluginServiceImpl by implementing a separate PartialPluginService to be used by monitoring structs for plugins such as BlueGreen, CustomEndpoint, and Limitless ([Issue #318](https://github.com/aws/aws-advanced-go-wrapper/issues/318)).
* Stop B/G monitors after switchover completes ([PR #323](https://github.com/aws/aws-advanced-go-wrapper/pull/323)).
* Goroutine to clean up open connections when failover never happens ([PR #327](https://github.com/aws/aws-advanced-go-wrapper/pull/327)).
* Ensure B/G monitors are set up ([PR #330](https://github.com/aws/aws-advanced-go-wrapper/pull/330)).

### :crab: Changed
* Cache efm2 monitor key for better performance ([PR #328](https://github.com/aws/aws-advanced-go-wrapper/pull/328)).

## [1.3.0] - 2025-12-16
### :magic_wand: Added
* Aurora Initial Connection Strategy Plugin ([PR #282](https://github.com/aws/aws-advanced-go-wrapper/pull/282)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md).

### :crab: Changed
* Update various dependencies

## [1.2.0] - 2025-12-04
### :magic_wand: Added
* Aurora Connection Tracker Plugin ([PR #272](https://github.com/aws/aws-advanced-go-wrapper/pull/272)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/UsingTheAuroraConnectionTrackerPlugin.md).
* Developer Plugin ([PR #274](https://github.com/aws/aws-advanced-go-wrapper/pull/274)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheDeveloperPlugin.md).

### :bug: Fixed
* Blue Green Plugin Status Monitor to poll with the correct rate ([PR #279](https://github.com/aws/aws-advanced-go-wrapper/pull/279)).

## [1.1.1] - 2025-10-17
### :crab: Changed
* Refactored PostgresQL statements used by the driver to be fully qualified ([PR #270](https://github.com/aws/aws-advanced-go-wrapper/pull/270)).

## [1.1.0] - 2025-10-08
### :magic_wand: Added
* Read Write Splitting Plugin ([PR #198](https://github.com/aws/aws-advanced-go-wrapper/pull/198)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheReadWriteSplittingPlugin.md).
* Blue/Green Deployment Plugin ([PR #211](https://github.com/aws/aws-advanced-go-wrapper/pull/211)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheBlueGreenPlugin.md).
* Connect Time Plugin ([PR #241](https://github.com/aws/aws-advanced-go-wrapper/pull/241)).

### :bug: Fixed
* Sliding Expiration Cache to properly dispose of expired or overwritten values ([PR #220](https://github.com/aws/aws-advanced-go-wrapper/pull/220)).
* Limitless Connection Plugin to properly round the load metric values for Limitless transaction routers ([PR #250](https://github.com/aws/aws-advanced-go-wrapper/pull/250)).
* Safe concurrent access to properties across different go-routines and monitors ([Issue #242](https://github.com/aws/aws-advanced-go-wrapper/issues/242)).
* If failover is unsuccessful, the underlying error is returned ([PR #252](https://github.com/aws/aws-advanced-go-wrapper/pull/252)).

## [1.0.0] - 2025-07-31
* The Amazon Web Services (AWS) Advanced Go Wrapper allows an application to take advantage of the features of clustered Aurora databases.

[2.2.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.2.0
[2.1.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.1.1
[2.1.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.1.0
[2.0.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.0.3
[2.0.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.0.2
[2.0.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.0.1
[2.0.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv2.0.0
[1.4.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv1.4.0
[1.3.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv1.3.0
[1.2.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv1.2.0
[1.1.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv1.1.1
[1.1.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv1.1.0
[1.0.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/awssql%2Fv1.0.0
