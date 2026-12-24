/*
  Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

  Licensed under the Apache License, Version 2.0 (the "License").
  You may not use this file except in compliance with the License.
  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
*/

package test

import (
	"database/sql/driver"
	"testing"

	auth_helpers "github.com/aws/aws-advanced-go-wrapper/auth-helpers"
	aws_secrets_manager "github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/region_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/aws/aws-advanced-go-wrapper/federated-auth"
	"github.com/aws/aws-advanced-go-wrapper/iam"
	"github.com/aws/aws-advanced-go-wrapper/okta"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// otherTestAwsCredentials are a second set of credentials, for a test that checks what one identity
// may read of what another cached.
var otherTestAwsCredentials = aws.Credentials{
	AccessKeyID:     "other-access-key",
	SecretAccessKey: "other-secret-key",
	Source:          "test",
}

// oktaCredentialsIdentity builds the identity the Okta plugin keys its tokens by. A test that primes
// the cache has to produce the same key, and a list that no longer matches the plugin's shows up as a
// token the plugin generates again instead of reading from the cache.
func oktaCredentialsIdentity(props *utils.RWMap[string, string]) []string {
	return []string{
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_ENDPOINT),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.APP_ID),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_USERNAME),
		auth_helpers.HashCacheKeySecret(property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_PASSWORD)),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IAM_ROLE_ARN),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IAM_IDP_ARN),
	}
}

// adfsCredentialsIdentity builds the identity the ADFS plugin keys its tokens by, as
// oktaCredentialsIdentity does for Okta.
func adfsCredentialsIdentity(props *utils.RWMap[string, string]) []string {
	return []string{
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_ENDPOINT),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_PORT),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.RELAYING_PARTY_ID),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_USERNAME),
		auth_helpers.HashCacheKeySecret(property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IDP_PASSWORD)),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IAM_ROLE_ARN),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IAM_IDP_ARN),
	}
}

// adfsCacheKey is the key the ADFS plugin stores the token for these properties under.
func adfsCacheKey(props *utils.RWMap[string, string], host string, port int, region region_util.Region) string {
	return auth_helpers.GetIdentityCacheKey(
		adfsCredentialsIdentity(props),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.DB_USER),
		host,
		port,
		region)
}

func TestGetCredentialsIdentityCoversTheSecret(t *testing.T) {
	sameKeyId := aws.Credentials{AccessKeyID: "access-key", SecretAccessKey: "other-secret"}

	assert.NotEqual(t,
		auth_helpers.GetCredentialsIdentity(aws.Credentials{AccessKeyID: "access-key", SecretAccessKey: "secret"}),
		auth_helpers.GetCredentialsIdentity(sameKeyId))
	// The session token distinguishes two sets of temporary credentials issued for the same key pair.
	assert.NotEqual(t,
		auth_helpers.GetCredentialsIdentity(sameKeyId),
		auth_helpers.GetCredentialsIdentity(aws.Credentials{
			AccessKeyID:     sameKeyId.AccessKeyID,
			SecretAccessKey: sameKeyId.SecretAccessKey,
			SessionToken:    "session-token",
		}))
	// None of the values is kept in the key.
	identity := auth_helpers.GetCredentialsIdentity(sameKeyId)
	assert.NotContains(t, identity, sameKeyId.AccessKeyID)
	assert.NotContains(t, identity, sameKeyId.SecretAccessKey)
}

func TestGetIdentityCacheKeySeparatesComponents(t *testing.T) {
	// Without escaping, a user named "a:b" with no further components and a user "a" followed by "b"
	// would produce one key.
	assert.NotEqual(t,
		auth_helpers.GetIdentityCacheKey([]string{}, "a:b", "host", 1234, region_util.US_EAST_1),
		auth_helpers.GetIdentityCacheKey([]string{"b"}, "a", "host", 1234, region_util.US_EAST_1))
	assert.NotEqual(t,
		auth_helpers.GetIdentityCacheKey([]string{"b"}, "a\\", "host", 1234, region_util.US_EAST_1),
		auth_helpers.GetIdentityCacheKey([]string{}, "a\\:b", "host", 1234, region_util.US_EAST_1))
}

// A token generated for one set of AWS credentials is not accepted for another, so a connection that
// signs with different credentials has to generate its own.
func TestIamAuthPluginTokenNotSharedAcrossCredentials(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().
		SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	require.NoError(t, err)
	connectFunc := func(_ *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	servicesContainer, tokenUtility := beforeIamAuthPluginTests(t, props)
	plugin, err := iam.NewIamAuthPlugin(servicesContainer, tokenUtility, props)
	require.NoError(t, err)

	_, err = plugin.Connect(hostInfo, props, false, connectFunc)
	require.NoError(t, err)
	require.Equal(t, 1, tokenUtility.(*MockIamTokenUtility).GenerateAuthenticationTokenCallCounter)
	require.Equal(t, 1, iam.TokenCache.Size())

	UseAwsCredentials(t, otherTestAwsCredentials)
	_, err = plugin.Connect(hostInfo, props, false, connectFunc)

	require.NoError(t, err)
	assert.Equal(t, 2, tokenUtility.(*MockIamTokenUtility).GenerateAuthenticationTokenCallCounter)
	assert.Equal(t, 2, iam.TokenCache.Size())
}

// A token is generated for the federated user who signed in, so a connection signing in as someone else
// has to generate its own.
func TestFederatedAuthPluginTokenNotSharedAcrossIdpUsers(t *testing.T) {
	connectFunc := func(_ *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }
	props := federatedIdentityTestProps("username", "password")
	plugin := setup(props)

	_, err := plugin.Connect(federatedAuthHostInfo1, props, true, connectFunc)
	require.NoError(t, err)
	require.Equal(t, 1, mockIamTokenUtility.GenerateAuthenticationTokenCallCounter)
	require.Equal(t, 1, federated_auth.TokenCache.Size())

	_, err = plugin.Connect(federatedAuthHostInfo1, federatedIdentityTestProps("otherUsername", "password"), true, connectFunc)

	require.NoError(t, err)
	assert.Equal(t, 2, mockIamTokenUtility.GenerateAuthenticationTokenCallCounter)
	assert.Equal(t, 2, federated_auth.TokenCache.Size())
}

// The federated user's password is part of the identity, so a connection that knows the user name but
// not the password does not get the token signed for the user who knows it.
func TestFederatedAuthPluginTokenNotSharedAcrossIdpPasswords(t *testing.T) {
	connectFunc := func(_ *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }
	props := federatedIdentityTestProps("username", "password")
	plugin := setup(props)

	_, err := plugin.Connect(federatedAuthHostInfo1, props, true, connectFunc)
	require.NoError(t, err)
	require.Equal(t, 1, mockIamTokenUtility.GenerateAuthenticationTokenCallCounter)

	_, err = plugin.Connect(federatedAuthHostInfo1, federatedIdentityTestProps("username", "otherPassword"), true, connectFunc)

	require.NoError(t, err)
	assert.Equal(t, 2, mockIamTokenUtility.GenerateAuthenticationTokenCallCounter)
	assert.Equal(t, 2, federated_auth.TokenCache.Size())
}

func federatedIdentityTestProps(idpUsername string, idpPassword string) *utils.RWMap[string, string] {
	return MakeMapFromKeysAndVals(
		property_util.DRIVER_PROTOCOL.Name, "postgresql",
		property_util.DB_USER.Name, federatedAuthDbUser,
		property_util.IDP_USERNAME.Name, idpUsername,
		property_util.IDP_PASSWORD.Name, idpPassword,
		property_util.IDP_ENDPOINT.Name, "idpEndpoint",
		property_util.IAM_ROLE_ARN.Name, "iamRoleArn",
		property_util.IAM_IDP_ARN.Name, "iamIdpArn",
	)
}

// The Okta user's password is part of the identity, as it is for the ADFS plugin.
func TestOktaAuthPluginTokenNotSharedAcrossIdpPasswords(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().
		SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	require.NoError(t, err)
	connectFunc := func(_ *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }

	props := oktaIdentityTestProps("password")
	_, tokenUtility, plugin, _ := newOktaAuthPluginTest(props)

	_, err = plugin.Connect(hostInfo, props, false, connectFunc)
	require.NoError(t, err)
	require.Equal(t, 1, tokenUtility.GenerateAuthenticationTokenCallCounter)
	require.Equal(t, 1, okta.OktaTokenCache.Size())

	_, err = plugin.Connect(hostInfo, oktaIdentityTestProps("otherPassword"), false, connectFunc)

	require.NoError(t, err)
	assert.Equal(t, 2, tokenUtility.GenerateAuthenticationTokenCallCounter)
	assert.Equal(t, 2, okta.OktaTokenCache.Size())
}

func oktaIdentityTestProps(idpPassword string) *utils.RWMap[string, string] {
	return MakeMapFromKeysAndVals(
		property_util.DRIVER_PROTOCOL.Name, "postgresql",
		property_util.DB_USER.Name, "jane_doe",
		property_util.IDP_USERNAME.Name, "username",
		property_util.IDP_PASSWORD.Name, idpPassword,
		property_util.IDP_ENDPOINT.Name, "idpEndpoint",
		property_util.IAM_ROLE_ARN.Name, "iamRoleArn",
		property_util.IAM_IDP_ARN.Name, "iamIdpArn",
		property_util.APP_ID.Name, "appId",
	)
}

// A secret read with one set of AWS credentials is not handed to a connection that reads with another,
// so that connection does its own read.
func TestAwsSecretsManagerSecretNotSharedAcrossCredentials(t *testing.T) {
	servicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 1,
	}
	var resultProps *utils.RWMap[string, string]
	connectFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{}, nil
	}

	props := rotationTestProps("", "")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		servicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	require.NoError(t, err)

	_, err = plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)
	require.NoError(t, err)
	require.Equal(t, int64(1), client.Fetches())
	require.NotEqual(t, postRotationPasswd, property_util.PASSWORD.Get(resultProps))

	UseAwsCredentials(t, otherTestAwsCredentials)
	_, err = plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	require.NoError(t, err)
	assert.Equal(t, int64(2), client.Fetches())
	assert.Equal(t, postRotationPasswd, property_util.PASSWORD.Get(resultProps))
}
