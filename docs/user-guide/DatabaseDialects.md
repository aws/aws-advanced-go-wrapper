# Database Dialects

## What are database dialects?
Database dialects help the AWS Advanced Go Wrapper determine what kind of underlying database is being used. To function correctly, the AWS Advanced Go Wrapper requires details unique to specific databases such as the default port number or the method to get the current host from the database. These details can be defined and provided to the AWS Advanced Go Wrapper by using database dialects.

## Configuration Parameters
| Name             | Required            | Description                                                                        | Example                                       |
|------------------|---------------------|------------------------------------------------------------------------------------|-----------------------------------------------|
| `databaseDialect` | No (see note below) | The [dialect code](#list-of-available-dialect-codes) of the desired database type. | `aurora-mysql` |

> [!NOTE]
> The `databaseDialect` parameter is not required. When it is not provided by the user, the AWS Advanced Go Wrapper will attempt to determine which of the existing dialects to use based on other connection details from the DSN. However, if the dialect is known by the user, it is preferable to set the `databaseDialect` parameter because it will take time to resolve the dialect.

### List of Available Dialect Codes
Dialect codes specify what kind of database any connections will be made to.

| Dialect Code                 | Database                                                                                                                                           |
|------------------------------| -------------------------------------------------------------------------------------------------------------------------------------------------- |
| `global-aurora-mysql`        | [Aurora MySQL Global Database](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-global-database.html)                            |
| `aurora-mysql`               | Aurora MySQL                                                                                                                                       |
| `rds-multi-az-mysql-cluster` | [Amazon RDS MySQL Multi-AZ DB Cluster Deployments](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/multi-az-db-clusters-concepts.html)      |
| `aurora-db-cluster-group-mysql` | [Aurora MySQL DB cluster group routing endpoint](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html) |
| `rds-mysql`                  | Amazon RDS MySQL                                                                                                                                   |
| `mysql`                      | MySQL                                                                                                                                              |
| `global-aurora-pg`           | [Aurora PostgreSQL Global Database](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/aurora-global-database.html)                       |
| `aurora-pg`                  | Aurora PostgreSQL                                                                                                                                  |
| `rds-multi-az-pg-cluster`    | [Amazon RDS PostgreSQL Multi-AZ DB Cluster Deployments](https://docs.aws.amazon.com/AmazonRDS/latest/UserGuide/multi-az-db-clusters-concepts.html) |
| `aurora-db-cluster-group-pg` | [Aurora PostgreSQL DB cluster group routing endpoint](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups-connection-management.html) |
| `rds-pg`                     | Amazon RDS PostgreSQL                                                                                                                              |
| `pg`                         | PostgreSQL                                                                                                                                         |

### DB cluster group routing endpoints

A [DB cluster group](https://docs.aws.amazon.com/AmazonRDS/latest/AuroraUserGuide/databaseclustergroups.html) routing endpoint reaches an AWS-managed routing layer that forwards each statement to the member cluster holding the data.
A query against the endpoint therefore describes a member cluster rather than the router.
The wrapper recognizes the endpoint by its host name and resolves it to `aurora-db-cluster-group-mysql` or `aurora-db-cluster-group-pg` without querying the server, and it does not replace that dialect on the first connection.

The host list stays the routing endpoint, so no plugin receives a member cluster's instance endpoints.
See [Database URL Types Compatibility](./CompatibilityEndpoints.md#aurora-data-group-and-db-cluster-group-endpoints) for the plugins that work at this endpoint.
