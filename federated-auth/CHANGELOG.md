# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [Unreleased]
### :bug: Fixed
* Scope a cached authentication token to the identity provider, federated user and role that the token was signed for.

## [1.1.6] - 2026-12-15
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.2.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.6

## [1.1.5] - 2026-10-09
### :crab: Changed
* Raise the minimum Go version to 1.26.
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.5

## [1.1.4] - 2026-09-08
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.4

## [1.1.3] - 2026-07-29
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.3
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.3

## [1.1.2] - 2026-07-02
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.2
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.2

## [1.1.1] - 2026-05-26
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.1

## [1.1.0] - 2026-04-06
### :magic_wand: Added
* GDB Support ([PR #398](https://github.com/aws/aws-advanced-go-wrapper/pull/398)). For more information, see the [documentation](https://github.com/aws/aws-advanced-go-wrapper/blob/main/docs/user-guide/using-plugins/UsingTheFederatedAuthPlugin.md#using-federated-authentication-with-global-databases).

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.0

## [1.0.5] - 2026-02-03
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.5.0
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
* The Federated Authentication Plugin adds support for authentication via Microsoft Active Directory Federation Services (AD FS) and then database access via IAM. To see information on how to configure and use the Federated Authentication Plugin, see [Using the Federated Authentication Plugin](../docs/user-guide/using-plugins/UsingTheFederatedAuthPlugin.md).

[1.1.6]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.6
[1.1.5]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.5
[1.1.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.4
[1.1.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.3
[1.1.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.2
[1.1.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.1
[1.1.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.1.0
[1.0.5]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.0.5
[1.0.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.0.4
[1.0.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.0.3
[1.0.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.0.2
[1.0.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.0.1
[1.0.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/federated-auth%2Fv1.0.0
