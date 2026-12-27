# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [Unreleased]
### :bug: Fixed
* Scope a cached secret to the AWS credentials that read it, so a connection reading with different credentials does its own read.

### :crab: Changed
* `NewAwsSecretsManagerClientProvider` takes the resolved credentials the client reads the secret with, rather than resolving them itself.

## [1.2.2] - 2026-12-15
### :bug: Fixed
* `secretsManagerRegion` was computed and then discarded when the secret was given as a plain name rather than an ARN, so the plugin built its Secrets Manager client with no region instead of the default `us-east-1` ([PR #613](https://github.com/aws/aws-advanced-go-wrapper/pull/613)).

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.2.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.6

## [1.2.1] - 2026-10-09
### :crab: Changed
* Raise the minimum Go version to 1.26.
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.5

## [1.2.0] - 2026-09-08
### :magic_wand: Added
* New configuration parameters `secretsManagerConnectRetryTimeoutMs` and `secretsManagerConnectRetryIntervalMs` for the [AWS Secrets Manager plugin](../docs/user-guide/using-plugins/UsingTheAwsSecretsManagerPlugin.md#secret-rotation), allowing connection retries upon login errors. Retrying is off by default ([PR #598](https://github.com/aws/aws-advanced-go-wrapper/pull/598)).

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.4

## [1.1.4] - 2026-07-29
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.3
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.3

## [1.1.3] - 2026-07-02
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.2
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.2

## [1.1.2] - 2026-05-26
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.1

## [1.1.1] - 2026-04-06
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.0

## [1.1.0] - 2026-02-03
### Added
* New connection properties allowing users to load custom Secret Data format ([PR #310](https://github.com/aws/aws-advanced-go-wrapper/pull/320)), see [Using the AWS Secrets Manager Plugin](../docs/user-guide/using-plugins/UsingTheAwsSecretsManagerPlugin.md) for more details.

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.4.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.0.5

## [1.0.4] - 2025-12-16
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.3.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.0.4

## [1.0.3] - 2025-12-04
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.2.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.0.3

## [1.0.2] - 2025-10-17
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.1.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.0.2

## [1.0.1] - 2025-10-08
### :bug: Fixed
* Safe concurrent access to properties across different go-routines and monitors ([Issue #242](https://github.com/aws/aws-advanced-go-wrapper/issues/242)).

## [1.0.0] - 2025-07-31
* The AWS Secrets Manager Plugin supports usage of database credentials stored as secrets in the AWS Secrets Manager. To see information on how to configure and use AWS Secrets Manager Plugin, see [Using the AWS Secrets Manager Plugin](../docs/user-guide/using-plugins/UsingTheAwsSecretsManagerPlugin.md). 

[1.2.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.2.2
[1.2.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.2.1
[1.2.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.2.0
[1.1.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.1.4
[1.1.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.1.3
[1.1.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.1.2
[1.1.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.1.1
[1.1.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.1.0
[1.0.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.0.4
[1.0.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.0.3
[1.0.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.0.2
[1.0.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.0.1
[1.0.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/aws-secrets-manager%2Fv1.0.0
