# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/), and this project adheres to [Semantic Versioning](https://semver.org/#semantic-versioning-200).

## [1.1.2] - 2026-12-15
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.2.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.6

## [1.1.1] - 2026-10-09
### :crab: Changed
* Raise the minimum Go version to 1.26.
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.5

## [1.1.0] - 2026-09-08

### :magic_wand: Added
* New configuration parameters `customEndpointInfoRefreshRateBackoffFactor` and `customEndpointEnforceRoleFiltering`, allowing the custom endpoint monitoring backs off when the RDS API throttles it ([PR #584](https://github.com/aws/aws-advanced-go-wrapper/pull/584)). For more information, see [UsingTheCustomEndpointPlugin.md](../docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md)

### :bug: Fixed
* [Custom Endpoint plugin](../docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md) not filtering hosts during connect. The plugin now requires `rds:DescribeDBClusterEndpoints` ([PR #583](https://github.com/aws/aws-advanced-go-wrapper/pull/583)).

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.1.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.4

## [1.0.6] - 2026-07-29
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.3
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.3

## [1.0.5] - 2026-07-02
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.2
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.2

## [1.0.4] - 2026-05-26
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.1
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.1

## [1.0.3] - 2026-04-06
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v2.0.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.1.0

## [1.0.2] - 2026-02-03
### :bug: Fixed
* Address race conditions associated with PluginServiceImpl by implementing a separate PartialPluginService to be used by monitoring structs for plugins such as BlueGreen, CustomEndpoint, and Limitless ([Issue #318](https://github.com/aws/aws-advanced-go-wrapper/issues/318)).

### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.5.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.0.5

## [1.0.1] - 2025-12-16
### :crab: Changed
* Update dependency `github.com/aws/aws-advanced-go-wrapper/awssql` to v1.3.0
* Update dependency `github.com/aws/aws-advanced-go-wrapper/auth-helpers` to v1.0.4

## [1.0.0] - 2025-12-04
* The Custom Endpoint Plugin adds support for RDS custom endpoints. To see information on how to configure and use the Custom Endpoint Plugin, see [Using the Custom Endpoint Plugin](../docs/user-guide/using-plugins/UsingTheCustomEndpointPlugin.md).

[1.1.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.1.2
[1.1.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.1.1
[1.1.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.1.0
[1.0.6]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.6
[1.0.5]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.5
[1.0.4]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.4
[1.0.3]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.3
[1.0.2]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.2
[1.0.1]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.1
[1.0.0]: https://github.com/aws/aws-advanced-go-wrapper/releases/tag/custom-endpoint%2Fv1.0.0
