module github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager

go 1.26.0

require (
	github.com/aws/aws-advanced-go-wrapper/auth-helpers v1.1.6
	github.com/aws/aws-advanced-go-wrapper/awssql/v2 v2.2.0
	github.com/aws/aws-sdk-go-v2/config v1.34.4
	github.com/aws/aws-sdk-go-v2/service/secretsmanager v1.53.4
)

require (
	github.com/aws/aws-sdk-go-v2 v1.51.3 // indirect
	github.com/aws/aws-sdk-go-v2/credentials v1.22.4 // indirect
	github.com/aws/aws-sdk-go-v2/feature/ec2/imds v1.20.18 // indirect
	github.com/aws/aws-sdk-go-v2/feature/rds/auth v1.7.22 // indirect
	github.com/aws/aws-sdk-go-v2/internal/configsources v1.5.21 // indirect
	github.com/aws/aws-sdk-go-v2/internal/endpoints/v2 v2.8.21 // indirect
	github.com/aws/aws-sdk-go-v2/internal/v4a v1.5.21 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/accept-encoding v1.13.33 // indirect
	github.com/aws/aws-sdk-go-v2/service/internal/presigned-url v1.14.21 // indirect
	github.com/aws/aws-sdk-go-v2/service/rds v1.139.3 // indirect
	github.com/aws/aws-sdk-go-v2/service/signin v1.16.4 // indirect
	github.com/aws/aws-sdk-go-v2/service/sso v1.41.4 // indirect
	github.com/aws/aws-sdk-go-v2/service/ssooidc v1.46.4 // indirect
	github.com/aws/aws-sdk-go-v2/service/sts v1.57.4 // indirect
	github.com/aws/smithy-go v1.33.0 // indirect
	github.com/nicksnyder/go-i18n/v2 v2.7.0 // indirect
	golang.org/x/text v0.43.0 // indirect
)

replace github.com/aws/aws-advanced-go-wrapper/awssql/v2 => ../awssql

replace github.com/aws/aws-advanced-go-wrapper/auth-helpers => ../auth-helpers
