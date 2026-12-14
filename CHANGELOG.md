# Changelog

All notable changes to this project will be documented in this file.

# Release (2026-12-15)
## General Highlights
### :magic_wand: Added
* [Connection Lifetime Plugin](./docs/user-guide/using-plugins/UsingTheConnectionLifetimePlugin.md) (`connectionLifetime`), which closes a physical connection or reconnects to the original host once it has been in use for `connectionLifetimeMs` ([PR #624](https://github.com/aws/aws-advanced-go-wrapper/pull/624)).
* The `aurora-db-cluster-group-mysql` and `aurora-db-cluster-group-pg` dialects, which an [Aurora DB cluster group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) routing endpoint now resolves to, and recognition of DB cluster group and data group endpoints as their own URL types ([PR #630](https://github.com/aws/aws-advanced-go-wrapper/pull/630), [PR #623](https://github.com/aws/aws-advanced-go-wrapper/pull/623)).
* A [configuration assistant](./docs/GO-WRAPPER-CONFIGURATION-ASSISTANT.md) for AI tools ([PR #611](https://github.com/aws/aws-advanced-go-wrapper/pull/611)).

### :bug: Fixed
* `verifyInitialConnectionType` had no effect on an IP address or a custom domain, so the [Aurora Initial Connection Strategy Plugin](./docs/user-guide/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md) could not replace an out-of-date endpoint behind a CNAME ([Issue #588](https://github.com/aws/aws-advanced-go-wrapper/issues/588), [PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).
* A MySQL DSN whose user or password contains `@` or `/`, whose parameter values carry both, or whose address is a bracketed IPv6 literal, had its credentials, host and port read from the wrong part of the string ([PR #629](https://github.com/aws/aws-advanced-go-wrapper/pull/629), [PR #635](https://github.com/aws/aws-advanced-go-wrapper/pull/635), [PR #637](https://github.com/aws/aws-advanced-go-wrapper/pull/637)).
* `secretsManagerRegion` was discarded when the secret was given as a plain name rather than an ARN, so the [AWS Secrets Manager plugin](./docs/user-guide/using-plugins/UsingTheAwsSecretsManagerPlugin.md) built its client with no region ([PR #613](https://github.com/aws/aws-advanced-go-wrapper/pull/613)).
* `roundRobinHostWeightPairs` and `roundRobinDefaultWeight` were forwarded into the target driver's DSN instead of being consumed by the wrapper ([PR #617](https://github.com/aws/aws-advanced-go-wrapper/pull/617)).

### :crab: Changed
* A statement's SQL is analyzed once per call instead of once per plugin that asks about it ([PR #618](https://github.com/aws/aws-advanced-go-wrapper/pull/618)).
* Update various dependencies ([PR #614](https://github.com/aws/aws-advanced-go-wrapper/pull/614), [PR #620](https://github.com/aws/aws-advanced-go-wrapper/pull/620), [PR #622](https://github.com/aws/aws-advanced-go-wrapper/pull/622), [PR #633](https://github.com/aws/aws-advanced-go-wrapper/pull/633)).
* Document how to contribute tests ([PR #616](https://github.com/aws/aws-advanced-go-wrapper/pull/616)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.6](auth-helpers/CHANGELOG.md#116---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.2.2](aws-secrets-manager/CHANGELOG.md#122---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.2.0](awssql/CHANGELOG.md#220---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.1.2](custom-endpoint/CHANGELOG.md#112---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.6](federated-auth/CHANGELOG.md#116---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.6](iam/CHANGELOG.md#116---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.2.2](mysql-driver/CHANGELOG.md#122---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.6](okta/CHANGELOG.md#116---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.12](otlp/CHANGELOG.md#1012---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.2.2](pgx-driver/CHANGELOG.md#122---2026-12-15)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.12](xray/CHANGELOG.md#1012---2026-12-15)

# Release (2026-10-09)
## General Highlights
### :crab: Changed
* Raise the minimum Go version to 1.26.
* Update various dependencies ([PR #568](https://github.com/aws/aws-advanced-go-wrapper/pull/568), [PR #602](https://github.com/aws/aws-advanced-go-wrapper/pull/602), [PR #607](https://github.com/aws/aws-advanced-go-wrapper/pull/607)).
* Reduce Dependabot update frequency ([PR #606](https://github.com/aws/aws-advanced-go-wrapper/pull/606)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.5](auth-helpers/CHANGELOG.md#115---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.2.1](aws-secrets-manager/CHANGELOG.md#121---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.1.1](awssql/CHANGELOG.md#211---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.1.1](custom-endpoint/CHANGELOG.md#111---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.5](federated-auth/CHANGELOG.md#115---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.5](iam/CHANGELOG.md#115---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.2.1](mysql-driver/CHANGELOG.md#121---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.5](okta/CHANGELOG.md#115---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.11](otlp/CHANGELOG.md#1011---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.2.1](pgx-driver/CHANGELOG.md#121---2026-10-09)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.11](xray/CHANGELOG.md#1011---2026-10-09)

# Release (2026-09-08)
## General Highlights
### :bug: Fixed
* A MySQL DSN whose user or password contains a space was detected as a PostgreSQL keyword/value DSN, so the host, port and credentials were silently dropped and the password was left unmasked in log and error messages ([Issue #587](https://github.com/aws/aws-advanced-go-wrapper/issues/587)).
* [Custom Endpoint plugin](./docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md) not filtering hosts during connect. The plugin now requires `rds:DescribeDBClusterEndpoints` ([PR #583](https://github.com/aws/aws-advanced-go-wrapper/pull/583)).
* Failover did not trigger when a connection was closed while a call was in flight, and the transaction state was reported incorrectly afterwards. `net.ErrClosed` is now matched by sentinel and `pgconn.ErrConnClosed` is excluded, so aborting a connection to an unhealthy host triggers failover while using an already-closed connection does not ([PR #582](https://github.com/aws/aws-advanced-go-wrapper/pull/582)).
* Network errors went unclassified because `ECONNRESET`, `EPIPE` and `io.ErrUnexpectedEOF` were matched by message text rather than by sentinel, and PostgreSQL SQLSTATE was matched for equality against a list of class prefixes ([PR #513](https://github.com/aws/aws-advanced-go-wrapper/pull/513), [PR #515](https://github.com/aws/aws-advanced-go-wrapper/pull/515)).
* MySQL SQLSTATE `08004`, which the server returns when it rejects a connection, was classified as a network error and triggered failover ([PR #516](https://github.com/aws/aws-advanced-go-wrapper/pull/516)).

### :magic_wand: Added
* Custom endpoint monitoring backs off when the RDS API throttles it, and a `READER`-type custom endpoint can restrict host selection to readers ([PR #584](https://github.com/aws/aws-advanced-go-wrapper/pull/584)).
  * `customEndpointInfoRefreshRateBackoffFactor` (default `2`) widens the polling interval on a throttle and narrows it after a successful call, up to `customEndpointInfoMaxRefreshRateMs` (default `300000`).
  * `customEndpointEnforceRoleFiltering` (default `false`) makes a `READER`-type endpoint with an exclusion member list route to readers only, dropping the writer from failover and read/write splitting. The default becomes `true` in the next major version - see [UsingTheCustomEndpointPlugin.md](./docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md).
* New configuration parameters `secretsManagerConnectRetryTimeoutMs` and `secretsManagerConnectRetryIntervalMs` for the [AWS Secrets Manager plugin](./docs/user-guide/using-plugins/UsingTheAwsSecretsManagerPlugin.md#secret-rotation), allowing connection retries upon login errors. Retrying is off by default ([PR #598](https://github.com/aws/aws-advanced-go-wrapper/pull/598)).

### :crab: Changed
* Correct property names and outdated references throughout the documentation, and update the GitHub workflows ([PR #586](https://github.com/aws/aws-advanced-go-wrapper/pull/586)).
* Add the plugins that were missing from the plugin list in the documentation ([PR #558](https://github.com/aws/aws-advanced-go-wrapper/pull/558)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.4](auth-helpers/CHANGELOG.md#114---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.2.0](aws-secrets-manager/CHANGELOG.md#120---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.1.0](awssql/CHANGELOG.md#210---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.1.0](custom-endpoint/CHANGELOG.md#110---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.4](federated-auth/CHANGELOG.md#114---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.4](iam/CHANGELOG.md#114---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.2.0](mysql-driver/CHANGELOG.md#120---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.4](okta/CHANGELOG.md#114---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.10](otlp/CHANGELOG.md#1010---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.2.0](pgx-driver/CHANGELOG.md#120---2026-09-08)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.10](xray/CHANGELOG.md#1010---2026-09-08)

# Release (2026-07-29)
## General Highlights
### :bug: Fixed
* Coalesce concurrent MonitorManager initialization to prevent untracked duplicates monitors ([Issue #502](https://github.com/aws/aws-advanced-go-wrapper/issues/502)).
* Exclude caller cancellation and stale connection from IsNetworkError ([Issue #492](https://github.com/aws/aws-advanced-go-wrapper/issues/492)).
* Minor regex fixes for mask-helper ([PR #494](https://github.com/aws/aws-advanced-go-wrapper/pull/494)).
* Pooled connections created with stale credentials ([PR #452](https://github.com/aws/aws-advanced-go-wrapper/pull/452)).

### :crab: Changed
* Refactor PG SQL queries to be fully qualified ([PR #523](https://github.com/aws/aws-advanced-go-wrapper/pull/523)).
* Update known limitations documentation - GDB failover is supported ([PR #505](https://github.com/aws/aws-advanced-go-wrapper/pull/505)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.3](auth-helpers/CHANGELOG.md#113---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.1.4](aws-secrets-manager/CHANGELOG.md#114---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.0.3](awssql/CHANGELOG.md#203---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.0.6](custom-endpoint/CHANGELOG.md#106---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.3](federated-auth/CHANGELOG.md#113---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.3](iam/CHANGELOG.md#113---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.1.3](mysql-driver/CHANGELOG.md#113---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.3](okta/CHANGELOG.md#113---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.9](otlp/CHANGELOG.md#109---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.1.3](pgx-driver/CHANGELOG.md#113---2026-07-29)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.9](xray/CHANGELOG.md#109---2026-07-29)

# Release (2026-07-02)
## General Highlights
### :bug: Fixed
* Thread-safe plugin and driver registration ([PR #459](https://github.com/aws/aws-advanced-go-wrapper/pull/459)).
* Proper mutex synchronization across various components and thread-safe map access ([PR #462](https://github.com/aws/aws-advanced-go-wrapper/pull/462)).

### :crab: Changed
* Driver method have descriptors/flags that help define execution behavior ([PR #463](https://github.com/aws/aws-advanced-go-wrapper/pull/463)).
* Various performance optimizations. To learn more, see ([PR #471](https://github.com/aws/aws-advanced-go-wrapper/pull/471)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.2](auth-helpers/CHANGELOG.md#112---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.1.3](aws-secrets-manager/CHANGELOG.md#113---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.0.2](awssql/CHANGELOG.md#202---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.0.5](custom-endpoint/CHANGELOG.md#105---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.2](federated-auth/CHANGELOG.md#112---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.2](iam/CHANGELOG.md#112---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.1.2](mysql-driver/CHANGELOG.md#112---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.2](okta/CHANGELOG.md#112---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.8](otlp/CHANGELOG.md#108---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.1.2](pgx-driver/CHANGELOG.md#112---2026-07-02)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.8](xray/CHANGELOG.md#108---2026-07-02)

# Release (2026-05-26)
## General Highlights
### :crab: Changed
* Refactor PG SQL queries to be fully qualified ([Commit #a07683f](https://github.com/aws/aws-advanced-go-wrapper/commit/a07683f09f69e972a460640e5cc3845de7a97489)).

### :bug: Fixed
* Remove registered dialects check so that custom driver dialects will not be blocked ([PR #431](https://github.com/aws/aws-advanced-go-wrapper/pull/431)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.1](auth-helpers/CHANGELOG.md#111---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.1.2](aws-secrets-manager/CHANGELOG.md#112---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.0.1](awssql/CHANGELOG.md#201---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.0.4](custom-endpoint/CHANGELOG.md#104---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.1](federated-auth/CHANGELOG.md#111---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.1](iam/CHANGELOG.md#111---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.1.1](mysql-driver/CHANGELOG.md#111---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.1](okta/CHANGELOG.md#111---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.7](otlp/CHANGELOG.md#107---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.1.1](pgx-driver/CHANGELOG.md#111---2026-05-26)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.7](xray/CHANGELOG.md#107---2026-05-26)

# Release (2026-04-06)
## General Highlights
### :boom: Breaking Changes

> [!WARNING]\
> This release removes the suggested ClusterId functionality ([PR #355](https://github.com/aws/aws-advanced-go-wrapper/pull/355)).
> #### Suggested ClusterId Functionality
> Prior to this change, the wrapper would generate a unique cluster ID based on the connection string and the cluster topology; however, in some cases (such as custom endpoints, IP addresses, and CNAME aliases, etc), the wrapper would generate an incorrect identifier. This change was needed to prevent applications with several clusters from accidentally relying on incorrect topology during failover which could result in the wrapper failing to complete failover successfully.
> #### Migration
> | Number of Database Clusters in Use | Requires Changes | Action Items                                                                                                                                                                                                                                                                                                                                                                            |
> |------------------------------------|------------------|-----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
> | Single database cluster            | No               | No changes required                                                                                                                                                                                                                                                                                                                                                                     |
> | Multiple database clusters         | Yes              | Review all connection strings and add mandatory `clusterId` parameter. See [Cluster ID documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/ClusterId.md) for configuration details |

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

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.1.0](auth-helpers/CHANGELOG.md#110---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.1.1](aws-secrets-manager/CHANGELOG.md#111---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql/v2`: [v2.0.0](awssql/CHANGELOG.md#200---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.0.3](custom-endpoint/CHANGELOG.md#103---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.1.0](federated-auth/CHANGELOG.md#110---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.1.0](iam/CHANGELOG.md#110---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.1.0](mysql-driver/CHANGELOG.md#110---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.1.0](okta/CHANGELOG.md#110---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.6](otlp/CHANGELOG.md#106---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.1.0](pgx-driver/CHANGELOG.md#110---2026-04-06)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.6](xray/CHANGELOG.md#106---2026-04-06)

# Release (2026-02-03)
## General Highlights
### :magic_wand: Added
* New connection properties allowing users to load custom Secret Data format ([PR #310](https://github.com/aws/aws-advanced-go-wrapper/pull/320)), see [Using the AWS Secrets Manager Plugin](docs/user-guide/using-plugins/UsingTheAwsSecretsManagerPlugin.md) for more details.
* Support for EU, AU, and UK domains ([PR #325](https://github.com/aws/aws-advanced-go-wrapper/pull/325)).

### :bug: Fixed
* Embed messages file to allow it to be bundled in with binary ([Issue #301](https://github.com/aws/aws-advanced-go-wrapper/issues/301)).
* During B/G switchover, ensure IAM host name should be based on green host ([PR #321](https://github.com/aws/aws-advanced-go-wrapper/pull/321)).
* Address various race conditions ([Issue #318](https://github.com/aws/aws-advanced-go-wrapper/issues/318)).
* Stop B/G monitors after switchover completes ([PR #323](https://github.com/aws/aws-advanced-go-wrapper/pull/323)).
* Goroutine to clean up open connections when failover never happens ([PR #327](https://github.com/aws/aws-advanced-go-wrapper/pull/327)).
* Ensure B/G monitors are set up ([PR #330](https://github.com/aws/aws-advanced-go-wrapper/pull/330)). 

### :crab: Changed
* Cache efm2 monitor key for better performance ([PR #328](https://github.com/aws/aws-advanced-go-wrapper/pull/328)).

# Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.0.5](auth-helpers/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.1.0](aws-secrets-manager/CHANGELOG.md#110---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql`: [v1.4.0](awssql/CHANGELOG.md#140---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.0.2](custom-endpoint/CHANGELOG.md#102---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.0.5](federated-auth/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.0.5](iam/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.0.5](mysql-driver/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.0.5](okta/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.5](otlp/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.0.5](pgx-driver/CHANGELOG.md#105---2026-02-03)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.5](xray/CHANGELOG.md#105---2026-02-03)

# Release (2025-12-16)
## General Highlights
### :magic_wand: Added
* Aurora Initial Connection Strategy Plugin ([PR #282](https://github.com/aws/aws-advanced-go-wrapper/pull/282)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheAuroraInitialConnectionStrategyPlugin.md).

# Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.0.4](auth-helpers/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.0.4](aws-secrets-manager/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql`: [v1.3.0](awssql/CHANGELOG.md#130---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.0.1](custom-endpoint/CHANGELOG.md#101---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.0.4](federated-auth/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.0.4](iam/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.0.4](mysql-driver/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.0.4](okta/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.4](otlp/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.0.4](pgx-driver/CHANGELOG.md#104---2025-12-16)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.4](xray/CHANGELOG.md#104---2025-12-16)

# Release (2025-12-04)
## General Highlights
### :magic_wand: Added
* Aurora Connection Tracker Plugin ([PR #272](https://github.com/aws/aws-advanced-go-wrapper/pull/272)). For more infomration, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/UsingTheAuroraConnectionTrackerPlugin.md).
* Developer Plugin ([PR #274](https://github.com/aws/aws-advanced-go-wrapper/pull/274)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheDeveloperPlugin.md).
* Custom Endpoint Plugin ([PR #275](https://github.com/aws/aws-advanced-go-wrapper/pull/275)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md).

### :bug: Fixed
* Blue Green Plugin Status Monitor to poll with the correct rate ([PR #279](https://github.com/aws/aws-advanced-go-wrapper/pull/279)).

# Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.0.3](auth-helpers/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.0.3](aws-secrets-manager/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql`: [v1.2.0](awssql/CHANGELOG.md#120---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/custom-endpoint`: [v1.2.0](custom-endpoint/CHANGELOG.md#100---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.0.3](federated-auth/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.0.3](iam/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.0.3](mysql-driver/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.0.3](okta/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.3](otlp/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.0.3](pgx-driver/CHANGELOG.md#103---2025-12-04)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.3](xray/CHANGELOG.md#103---2025-12-04)

# Release (2025-10-17)
## General Highlights
* Refactored PostgresQL statements used by the driver to be fully qualified ([PR #270](https://github.com/aws/aws-advanced-go-wrapper/pull/270)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.0.2](auth-helpers/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.0.2](aws-secrets-manager/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql`: [v1.1.1](awssql/CHANGELOG.md#111---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.0.2](federated-auth/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.0.2](iam/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.0.2](mysql-driver/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.0.2](okta/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.2](otlp/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.0.2](pgx-driver/CHANGELOG.md#102---2025-10-17)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.2](xray/CHANGELOG.md#102---2025-10-17)

# Release (2025-10-08)

## General Highlights
### :magic_wand: Added
* Read Write Splitting Plugin ([PR #198](https://github.com/aws/aws-advanced-go-wrapper/pull/198)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheReadWriteSplittingPlugin.md).
* Blue/Green Deployment Plugin ([PR #211](https://github.com/aws/aws-advanced-go-wrapper/pull/211)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheBlueGreenPlugin.md).
* Connect Time Plugin ([PR #241](https://github.com/aws/aws-advanced-go-wrapper/pull/241)).

### :bug: Fixed
* Sliding Expiration Cache to properly dispose of expired or overwritten values ([PR #220](https://github.com/aws/aws-advanced-go-wrapper/pull/220)).
* Limitless Connection Plugin to properly round the load metric values for Limitless transaction routers ([PR #250](https://github.com/aws/aws-advanced-go-wrapper/pull/250)).
* Safe concurrent access to properties across different go-routines and monitors ([Issue #242](https://github.com/aws/aws-advanced-go-wrapper/issues/242)).
* If failover is unsuccessful, the underlying error is returned ([PR #252](https://github.com/aws/aws-advanced-go-wrapper/pull/252)).

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.0.1](auth-helpers/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.0.1](aws-secrets-manager/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql`: [v1.1.0](awssql/CHANGELOG.md#110---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.0.1](federated-auth/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.0.1](iam/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.0.1](mysql-driver/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.0.1](okta/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.1](otlp/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.0.1](pgx-driver/CHANGELOG.md#101---2025-10-08)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.1](xray/CHANGELOG.md#101---2025-10-08)

# Release (2025-07-31)
## General Highlights
The Amazon Web Services (AWS) Advanced Go Wrapper allows an application to take advantage of the features of clustered Aurora databases.

## Module Highlights
* `https://github.com/aws/aws-advanced-go-wrapper/auth-helpers`: [v1.0.0](auth-helpers/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager`: [v1.0.0](aws-secrets-manager/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/awssql`: [v1.0.0](awssql/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/federated-auth`: [v1.0.0](federated-auth/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/iam`: [v1.0.0](iam/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/mysql-driver`: [v1.0.0](mysql-driver/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/okta`: [v1.0.0](okta/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/otlp`: [v1.0.0](otlp/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/pgx-driver`: [v1.0.0](pgx-driver/CHANGELOG.md#100---2025-07-31)
* `https://github.com/aws/aws-advanced-go-wrapper/xray`: [v1.0.0](xray/CHANGELOG.md#100---2025-07-31)
