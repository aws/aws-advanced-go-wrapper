# Connection Lifetime Plugin
The Connection Lifetime Plugin limits how long the AWS Advanced Go Wrapper uses a physical database connection. When an expired connection is about to make a call that reaches the database server, the plugin either closes the connection or reconnects to the host the application originally supplied.

## Enabling the Connection Lifetime Plugin

To enable the Connection Lifetime Plugin, add `connectionLifetime` to the [`plugins`](../UsingTheGoWrapper.md#connection-plugin-manager-parameters) value. The required `connectionLifetimeMs` parameter must also be set.

```go
db, err := sql.Open("awssql-pgx", "host=host user=user dbname=database password=password plugins=connectionLifetime connectionLifetimeMs=300000")
```

```go
db, err := sql.Open("awssql-mysql", "user:password@tcp(host:3306)/database?plugins=connectionLifetime&connectionLifetimeMs=300000")
```

Unless `autoSortPluginOrder` is set to `false`, the Connection Lifetime Plugin automatically runs before every other plugin.

## Connection Lifetime Parameters

| Parameter                  |  Value  | Required | Description                                                                                                                  | Example  | Default Value |
|----------------------------|:-------:|:--------:|------------------------------------------------------------------------------------------------------------------------------|----------|---------------|
| `connectionLifetimeMs`     | Integer |   Yes    | Maximum physical connection lifetime in milliseconds. The value must be at least `1`. Any other value fails the connection.  | `300000` | None          |
| `connectionLifetimeAction` | String  |    No    | Action taken after expiration. Accepted values are `reconnect` and `close`, ignoring letter case. Any other value fails the connection. | `close`  | `reconnect`   |

## Expiration Checks

The lifetime starts when a physical connection is successfully created. A connection that the plugin did not see being created, for example one opened before the plugin was involved, is timed from the moment the plugin first notices it. The boundary is inclusive, so a connection with a configured lifetime of 1000 ms is expired at exactly 1000 ms.

The plugin checks the lifetime immediately before calls that reach the database server:

- `Conn.QueryContext`, `Conn.ExecContext`, `Conn.Prepare`, `Conn.PrepareContext`, `Conn.Ping` and `Conn.ResetSession`
- `Conn.Begin` and `Conn.BeginTx`
- `Stmt.Exec`, `Stmt.ExecContext`, `Stmt.Query` and `Stmt.QueryContext`
- `Tx.Commit` and `Tx.Rollback`
- `Rows.Next`, `Rows.HasNextResultSet` and `Rows.NextResultSet`

It does not run a background timer, so an expired connection remains open until the next of these calls. The configured action runs before that call, and the call itself is not executed.

Other calls never trigger an action, including:

- `Conn.Close`, `Conn.IsValid` and `Conn.CheckNamedValue`
- `Stmt.Close` and `Stmt.NumInput`
- `Rows.Close` and `Rows.Columns`

The plugin applies only to the connection used by the application. Internal connections opened by other plugins, such as monitoring or topology-refresh connections, have their own lifecycle and are not tracked.

## Close Action

With `connectionLifetimeAction=close`, the plugin closes the current physical connection and returns an `AwsWrapperError` of type `ConnectionLifetimeExpiredErrorType`. The error wraps `driver.ErrBadConn`, and any error returned while closing the physical connection, so both can be matched with `errors.Is`. The connection remains permanently unusable, and every later call that reaches the server returns the same error.

## Reconnect Action

With the default `connectionLifetimeAction=reconnect`, the plugin opens a replacement physical connection to the host and port the application supplied in the DSN. It does not use a host selected later by routing, read/write splitting, the initial connection strategy, or failover. The replacement is opened through the rest of the plugin chain with the current connection properties, so authentication plugins such as IAM still apply. The wrapper installs the replacement in the existing connection and resets the lifetime only after installation succeeds.

After a successful reconnect, the plugin returns `error_util.ConnectionLifetimeSuccessError`. The existing connection now holds a usable replacement physical connection, but the pending call was not executed. Prepared statements and rows created before the reconnect belong to the previous physical connection and may be stale, so close them and create new ones before retrying.

```go
import (
	"errors"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/error_util"
)

_, err := conn.ExecContext(ctx, query)
if errors.Is(err, error_util.ConnectionLifetimeSuccessError) {
	// The physical connection was replaced and the statement was not executed.
	// Restore session state if required, then retry.
	_, err = conn.ExecContext(ctx, query)
}
```

If opening or installing the replacement fails, the plugin returns an `AwsWrapperError` of type `ConnectionLifetimeFailedErrorType` that wraps `driver.ErrBadConn` together with the reconnect error. The lifetime is not reset and the existing physical connection stays current, so with a `driver.Conn` used directly the next call that reaches the server tries the reconnect again. If the replacement had already been partly installed, the plugin closes both physical connections, and later calls return the `ConnectionLifetimeExpiredErrorType` error instead. Under `database/sql` the connection is discarded either way, as described in [Using the Plugin with database/sql](#using-the-plugin-with-databasesql).

If another plugin switches the physical connection, the plugin tracks the new physical connection separately, and a connection that is switched back to keeps its original creation time.

## Transactions

Neither action runs while a transaction is active. If the lifetime expires during a transaction, calls continue on the current physical connection, so `Tx.Commit` and `Tx.Rollback` execute without closing or reconnecting first. Deferral does not extend or reset the lifetime, and the first checked call after the transaction ends runs the configured action.

## Error Handling

| Error                                | Connection usable afterwards | What to do                                                                                                                                                         |
|--------------------------------------|------------------------------|--------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `ConnectionLifetimeExpiredErrorType` | No                           | Open a new connection. Under `database/sql` the connection is discarded for you.                                                                                   |
| `ConnectionLifetimeSuccessError`     | Yes                          | Re-create prepared statements and rows, restore session state, then retry the call.                                                                                |
| `ConnectionLifetimeFailedErrorType`  | Not always                   | With a `driver.Conn` used directly, retry the call; the next call retries the reconnect. Under `database/sql` the connection is discarded, so use a new connection. |

All three errors are `*error_util.AwsWrapperError` values, and `error_util.IsConnectionLifetimeError(err)` reports whether an error is any of them. To match one outcome, use `error_util.IsType(err, ...)` with its error type, or `errors.Is(err, error_util.ConnectionLifetimeSuccessError)`.

`ConnectionLifetimeSuccessError` has its own error type, `ConnectionLifetimeSuccessErrorType`, and is not a [`FailoverSuccessError`](./UsingTheFailoverPlugin.md#failoversuccesserror). Retry code that checks only for `error_util.FailoverSuccessErrorType` does not handle a reconnect, so check for both.

## Aurora DB Cluster Group Routing Endpoints

The routing layer behind a [database cluster group for Aurora](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) routing endpoint closes every client connection 12 hours after it opened, even a connection in steady use.
A connection also stays on the router it opened on, so only new connections reach routers that the routing layer adds as it scales.
AWS recommends retiring connections well before the 12-hour limit, for example after 30 minutes, so that they pick up changes in the routing layer and in the member clusters. See [Managing connections](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html).
Set `connectionLifetimeMs` below that limit, and set `plugins` explicitly, because the default plugins are not compatible with the routing endpoint:

```go
db, err := sql.Open("awssql-mysql", "<username>:<password>@tcp(<cluster-group-name>.rw-<XYZ>.db-cluster-group.<region>.rds.amazonaws.com:3306)/database?plugins=connectionLifetime&connectionLifetimeMs=1800000")
```

The plugin applies the same lifetime to every connection and adds no jitter, so connections opened together expire together.
`sql.DB.SetConnMaxLifetime` adds no jitter either, so stagger connections when many open at once, because the routing layer can reject bursts of new connections.
Topology-based plugins such as failover and read/write splitting are not compatible with the routing endpoint. See [Database URL Types Compatibility](../CompatibilityEndpoints.md#aurora-data-group-and-db-cluster-group-endpoints).

## Internal Connection Pools

With [internal connection pooling](./UsingTheReadWriteSplittingPlugin.md#internal-connection-pooling), closing a connection only returns its physical connection to the internal pool. The plugin therefore evicts an expired connection from the internal pool before the connection is closed, so the pool closes the physical connection instead of handing it out again.

The plugin can be used with the Read/Write Splitting Plugin. A connection that the Read/Write Splitting Plugin keeps cached for reuse stays usable while it is cached, even after the Connection Lifetime Plugin has evicted it, and it leaves the internal pool once it is closed. A cached connection keeps its creation time, so when the application switches back to it after it has expired, the configured action runs on it, and a reconnect goes to the original host, not the reader.

A replacement connection taken from the internal pool can already be older than `connectionLifetimeMs`, because the plugin times a connection from when it receives it. To also limit the age of pooled physical connections, set `internal_pool.WithMaxConnLifetime` in the pool options.

A custom connection provider that keeps its own pool can implement `driver_infrastructure.ConnectionEvictor` to have expired connections evicted the same way.

## Using the Plugin with database/sql

`database/sql` calls `Conn.ResetSession` before it reuses a pooled connection, so an idle connection that expired is usually handled there. With `reconnect`, the replacement is installed and `database/sql` hands out the connection as usual.

Because the expired and failed errors wrap `driver.ErrBadConn`, `database/sql` discards the connection when either is returned. For calls made on `sql.DB` or on a statement prepared from it, `database/sql` also retries the call on another connection, which is safe because the plugin did not send the pending call. Calls made on an `sql.Conn` or on `sql.Rows` return the error to the application instead. `ConnectionLifetimeSuccessError` is always returned to the application.

`sql.DB.SetConnMaxLifetime` closes pooled connections that are older than a limit when they are returned to or taken from the pool. The Connection Lifetime Plugin also covers connections that stay checked out for a long time, such as a `sql.Conn` or a `driver.Conn` that is used directly, and can replace the physical connection without discarding the wrapper connection.
