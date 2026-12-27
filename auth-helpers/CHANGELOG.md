# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [Unreleased]
### :magic_wand: Added
* `GetIdentityCacheKey`, `GetCredentialsIdentity` and `HashCacheKeySecret`, which build an authentication token cache key scoped to the identity that signs the token.
* `GetSigningCredentials`, which resolves a connection's credentials with their identity, reusing the credentials provider across connections, and `ClearReusableAwsCredentialsProviders`, which drops the reused providers.

### :crab: Changed
* Deprecate `GetCacheKey`: a token cached under its key can be served to a connection that signs with different credentials.

## [1.1.6] - 2026-12-15
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.2.0

## [1.1.5] - 2026-10-09
### :crab: Changed
* Raise the minimum Go version to 1.26.
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.1

## [1.1.4] - 2026-09-08
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.0

## [1.1.3] - 2026-07-29
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.3

## [1.1.2] - 2026-07-02
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.2

## [1.1.1] - 2026-05-26
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.1

## [1.1.0] - 2026-04-06
### :magic_wand: Added
* GDB region utility for Global Database auth support ([PR #398](https://github.com/aws/aws-advanced-go-wrapper/pull/398)).

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.0

## [1.0.5] - 2026-02-03
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.4.0

## [1.0.4] - 2025-12-16
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.3.0

## [1.0.3] - 2025-12-04
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.2.0

## [1.0.2] - 2025-10-17
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.1.1

## [1.0.1] - 2025-10-08
### :bug: Fixed
* Safe concurrent access to properties across different go-routines and monitors ([Issue #242](https://github.com/aws/aws-advanced-go-wrapper/issues/242)).

## [1.0.0] - 2025-07-31
* Various authentication-related helpers used by the AWS Advanced Go Wrapper.

[1.1.6]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.6
[1.1.5]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.5
[1.1.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.4
[1.1.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.3
[1.1.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.2
[1.1.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.1
[1.1.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.1.0
[1.0.5]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.0.5
[1.0.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.0.4
[1.0.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.0.3
[1.0.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.0.2
[1.0.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.0.1
[1.0.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/auth-helpers%2Fv1.0.0
