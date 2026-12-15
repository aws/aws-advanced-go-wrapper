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
	"strconv"
	"testing"

	"github.com/aws/aws-advanced-go-wrapper/.test/test_framework/container/test_utils"

	"github.com/stretchr/testify/assert"
)

func TestBasicConnectivityWrapper(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	dsn := test_utils.GetDsn(environment, map[string]string{"plugins": "none"})
	db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
	assert.Nil(t, err)
	assert.NotNil(t, db)
	defer func() { _ = db.Close() }()

	instanceId, err := test_utils.ExecuteInstanceQueryDB(environment.Info().Request.Engine, environment.Info().Request.Deployment, db)
	assert.Nil(t, err)
	assert.NotZero(t, instanceId)
}

func TestBasicConnectivityWrapperProxy(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	test_utils.RequireTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.NETWORK_OUTAGES_ENABLED)
	test_utils.SkipForTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.LIMITLESS_DEPLOYMENT)
	dsn := test_utils.GetDsn(environment, map[string]string{
		"host":                       environment.Info().ProxyDatabaseInfo.Instances[0].Host(),
		"port":                       strconv.Itoa(environment.Info().ProxyDatabaseInfo.InstanceEndpointPort),
		"clusterInstanceHostPattern": "?." + environment.Info().ProxyDatabaseInfo.InstanceEndpointSuffix,
		"plugins":                    "none",
	})
	db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
	assert.Nil(t, err)
	assert.NotNil(t, db)

	err = db.Ping()
	assert.Nil(t, err)

	test_utils.DisableAllConnectivity()
	instanceId, err := test_utils.ExecuteInstanceQueryDbWithTimeout(environment.Info().Request.Engine, environment.Info().Request.Deployment, db, 10)
	assert.NotNil(t, err)
	assert.Zero(t, instanceId)
	defer func() { _ = db.Close() }()

	test_utils.EnableAllConnectivity(true)
	instanceId, err2 := test_utils.ExecuteInstanceQueryDbWithTimeout(environment.Info().Request.Engine, environment.Info().Request.Deployment, db, 10)
	assert.Nil(t, err2)
	assert.NotZero(t, instanceId)
}

func TestBasicConnectivityFailoverClusterEndpoint(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	test_utils.SkipForTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.LIMITLESS_DEPLOYMENT)

	dsn := test_utils.GetDsn(environment, map[string]string{})
	db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
	assert.Nil(t, err)
	assert.NotNil(t, db)
	defer func() { _ = db.Close() }()

	instanceId, err := test_utils.ExecuteInstanceQueryDB(environment.Info().Request.Engine, environment.Info().Request.Deployment, db)
	assert.Nil(t, err)
	assert.NotZero(t, instanceId)
}

func TestBasicConnectivityFailoverInstanceEndpoint(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	test_utils.SkipForTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.LIMITLESS_DEPLOYMENT)

	dsn := test_utils.GetDsn(environment, map[string]string{
		"host": environment.Info().DatabaseInfo.Instances[0].Host(),
	})
	db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
	assert.Nil(t, err)
	assert.NotNil(t, db)
	defer func() { _ = db.Close() }()

	instanceId, err := test_utils.ExecuteInstanceQueryDB(environment.Info().Request.Engine, environment.Info().Request.Deployment, db)
	assert.Nil(t, err)
	assert.NotZero(t, instanceId)
}

func TestBasicConnectivityFailoverReaderEndpoint(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	test_utils.SkipForTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.LIMITLESS_DEPLOYMENT)

	dsn := test_utils.GetDsn(environment, map[string]string{
		"host": environment.Info().DatabaseInfo.ClusterReadOnlyEndpoint,
	})
	db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
	assert.Nil(t, err)
	assert.NotNil(t, db)
	defer func() { _ = db.Close() }()

	instanceId, err := test_utils.ExecuteInstanceQueryDB(environment.Info().Request.Engine, environment.Info().Request.Deployment, db)
	assert.Nil(t, err)
	assert.NotZero(t, instanceId)
}

// TestBasicConnectivityPasswordWithSpecialCharacters creates a database user per password shape and
// connects as each one. Aurora rejects '/' and '@' in `MasterUserPassword`, so these shapes need a user
// created inside the database, which is why no existing test reaches them. Parsing the password is not
// enough either: the wrapper rebuilds the DSN before handing it to the target driver, so only a real
// login shows the password survived.
func TestBasicConnectivityPasswordWithSpecialCharacters(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	test_utils.SkipForTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.LIMITLESS_DEPLOYMENT)

	tests := []struct {
		name     string
		user     string
		password string
	}{
		{"at sign in password", "e2e_dsn_at", "p@ssword1"},
		{"at sign and slash in password", "e2e_dsn_atslash", "p@ss/word1"},
		{"slash in password", "e2e_dsn_slash", "pa/ssword1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cleanup, err := test_utils.CreateDatabaseUser(environment, tt.user, tt.password)
			assert.Nil(t, err)
			defer cleanup()

			dsn := test_utils.GetDsn(environment, map[string]string{
				"user":     tt.user,
				"password": tt.password,
				"plugins":  "none",
			})
			db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
			assert.Nil(t, err)
			assert.NotNil(t, db)
			defer func() { _ = db.Close() }()

			instanceId, err := test_utils.ExecuteInstanceQueryDB(
				environment.Info().Request.Engine, environment.Info().Request.Deployment, db)
			assert.Nil(t, err)
			assert.NotZero(t, instanceId)
		})
	}
}

// TestBasicConnectivityAtSignInParameterValue connects with an '@' in one parameter value and a '/' in a
// later one, the shape the federated-auth and Okta parameter tables document. The plugin is not loaded,
// since what is under test is whether the connection string still resolves to a host.
func TestBasicConnectivityAtSignInParameterValue(t *testing.T) {
	defer test_utils.BasicCleanupAfterBasicSetup(t)()

	environment, err := test_utils.GetCurrentTestEnvironment()
	assert.Nil(t, err)
	test_utils.SkipForTestEnvironmentFeatures(t, environment.Info().Request.Features, test_utils.LIMITLESS_DEPLOYMENT)

	dsn := test_utils.GetDsn(environment, map[string]string{
		"plugins":     "none",
		"idpUsername": "jimbob@example.com",
		"iamIdpArn":   "arn:aws:iam::123456789012:saml-provider/adfs_example",
	})
	db, err := test_utils.OpenDb(environment.Info().Request.Engine, dsn)
	assert.Nil(t, err)
	assert.NotNil(t, db)
	defer func() { _ = db.Close() }()

	instanceId, err := test_utils.ExecuteInstanceQueryDB(
		environment.Info().Request.Engine, environment.Info().Request.Deployment, db)
	assert.Nil(t, err)
	assert.NotZero(t, instanceId)
}
