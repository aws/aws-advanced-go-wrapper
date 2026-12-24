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
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"testing"
	"time"

	mock_driver_infrastructure "github.com/aws/aws-advanced-go-wrapper/.test/test/mocks/awssql/driver_infrastructure"
	mock_telemetry "github.com/aws/aws-advanced-go-wrapper/.test/test/mocks/awssql/util/telemetry"
	auth_helpers "github.com/aws/aws-advanced-go-wrapper/auth-helpers"
	aws_secrets_manager "github.com/aws/aws-advanced-go-wrapper/aws-secrets-manager"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver_infrastructure"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/error_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/region_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/golang/mock/gomock"

	mysql_driver "github.com/aws/aws-advanced-go-wrapper/mysql-driver"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
)

func beforeAwsSecretsManagerConnectionPluginTests(t *testing.T) driver_infrastructure.ServicesContainer {
	aws_secrets_manager.SecretsCache.Clear()
	UseTestAwsCredentials(t)

	ctrl := gomock.NewController(t)
	mockPluginService := mock_driver_infrastructure.NewMockPluginService(ctrl)
	mockServicesContainer := mock_driver_infrastructure.NewMockServicesContainer(ctrl)
	mockTelemetryFactory := mock_telemetry.NewMockTelemetryFactory(ctrl)
	mockTelemetryCounter := mock_telemetry.NewMockTelemetryCounter(ctrl)
	mockTelemetryCtx := mock_telemetry.NewMockTelemetryContext(ctrl)
	ctxBefore := context.Background()

	mockServicesContainer.EXPECT().GetPluginService().Return(mockPluginService).AnyTimes()
	mockPluginService.EXPECT().GetTelemetryFactory().Return(mockTelemetryFactory).AnyTimes()
	mockPluginService.EXPECT().GetTelemetryContext().Return(ctxBefore).AnyTimes()
	mockPluginService.EXPECT().SetTelemetryContext(gomock.Any()).AnyTimes()
	mockPluginService.EXPECT().IsLoginError(gomock.Any()).DoAndReturn(func(err error) bool {
		if mysqlErr, ok := err.(*mysql.MySQLError); ok {
			return string(mysqlErr.SQLState[:]) == mysql_driver.SqlStateAccessError
		}
		return false
	}).AnyTimes()
	mockTelemetryFactory.EXPECT().CreateCounter(gomock.Any()).Return(mockTelemetryCounter, nil).AnyTimes()
	mockTelemetryFactory.EXPECT().OpenTelemetryContext(gomock.Any(), gomock.Any(), gomock.Any()).
		Return(mockTelemetryCtx, ctxBefore).AnyTimes()
	mockTelemetryCounter.EXPECT().Inc(gomock.Any()).AnyTimes()
	mockTelemetryCtx.EXPECT().CloseContext().AnyTimes()
	mockTelemetryCtx.EXPECT().SetSuccess(gomock.Any()).AnyTimes()
	mockTelemetryCtx.EXPECT().SetError(gomock.Any()).AnyTimes()

	return mockServicesContainer
}

func TestAwsSecretsManagerConnectionPluginConnect(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginForceConnect(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.ForceConnect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginProps(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_ENDPOINT.Name, "https://someEndpoint.com",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.ForceConnect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
	assert.Equal(t, "https://someEndpoint.com", property_util.SECRETS_MANAGER_ENDPOINT.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginMissingSecretId(t *testing.T) {
	props := MakeMapFromKeysAndVals(
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	_, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	assert.Equal(t,
		error_util.GetMessage("AwsSecretsManagerConnectionPlugin.secretIdMissing", property_util.SECRETS_MANAGER_SECRET_ID.Name),
		err.Error())
}

func TestAwsSecretsManagerConnectionPluginInvalidRegion(t *testing.T) {
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_REGION.Name, "invalidRegion",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	_, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	assert.Equal(t,
		error_util.GetMessage("AwsSecretsManagerConnectionPlugin.invalidRegion", "invalidRegion"),
		err.Error())
}

func TestAwsSecretsManagerConnectionPluginValidRegion(t *testing.T) {
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	_, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	assert.NoError(t, err)
}

func TestAwsSecretsManagerConnectionPluginValidIdDefaultRegion(t *testing.T) {
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	_, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	assert.NoError(t, err)
}

func TestAwsSecretsManagerRegionDefaultsForPlainSecretName(t *testing.T) {
	region, err := aws_secrets_manager.GetAwsSecretsManagerRegion("", "my-plain-secret-name")

	assert.NoError(t, err)
	assert.Equal(t, region_util.Region("us-east-1"), region)
}

func TestAwsSecretsManagerConnectionPluginValidRegionThroughArn(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "arn:aws:secretsmanager:us-west-2:account-id:secret:default",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.ForceConnect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginInvalidEndpoint(t *testing.T) {
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "arn:aws:secretsmanager:us-west-2:account-id:secret:default",
		property_util.SECRETS_MANAGER_ENDPOINT.Name, "NotAValidEndpoi nt?-!=",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	_, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	assert.Equal(t,
		error_util.GetMessage("AwsSecretsManagerConnectionPlugin.endpointOverrideMisconfigured", "NotAValidEndpoi nt?-!="),
		err.Error())
}

func TestAwsSecretsManagerConnectionPluginCacheSize1(t *testing.T) {
	// assert cache is of size 0.
	assert.Equal(t, 0, aws_secrets_manager.SecretsCache.Size())

	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.ForceConnect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())
}

func TestAwsSecretsManagerConnectionPluginUsingExpiredSecret(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}
	secretId := "myId"
	region := "us-west-2"
	cachedUsername := "cachedUsername"
	cachedPassword := "cachedPassword"

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, region,
		property_util.SECRETS_MANAGER_SECRET_ID.Name, secretId,
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	cacheKey := fmt.Sprintf("%s:%s:%s", secretId, region, auth_helpers.GetCredentialsIdentity(TestAwsCredentials))
	awsRdsSecrets := aws_secrets_manager.AwsRdsSecrets{
		Username: cachedUsername,
		Password: cachedPassword,
	}
	aws_secrets_manager.SecretsCache.Put(cacheKey, awsRdsSecrets, time.Nanosecond)
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())
}

func TestAwsSecretsManagerConnectionPluginConnectingUsingCache(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}
	secretId := "myId"
	region := "us-west-2"
	cachedUsername := "cachedUsername"
	cachedPassword := "cachedPassword"

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, region,
		property_util.SECRETS_MANAGER_SECRET_ID.Name, secretId,
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	cacheKey := fmt.Sprintf("%s:%s:%s", secretId, region, auth_helpers.GetCredentialsIdentity(TestAwsCredentials))
	awsRdsSecrets := aws_secrets_manager.AwsRdsSecrets{
		Username: cachedUsername,
		Password: cachedPassword,
	}
	aws_secrets_manager.SecretsCache.Put(cacheKey, awsRdsSecrets, time.Minute)
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, cachedUsername, property_util.USER.Get(resultProps))
	assert.Equal(t, cachedPassword, property_util.PASSWORD.Get(resultProps))
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())
}

func TestAwsSecretsManagerConnectionPluginMultipleConnectionsCache(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }
	secretIds := [4]string{"id1", "id1", "id3", "id4"}
	region := [4]string{"us-west-2", "us-west-1", "us-west-2", "us-west-2"}

	var props [4]*utils.RWMap[string, string]
	var mockPluginServices [4]driver_infrastructure.ServicesContainer

	// setup props map and mock plugin services
	for i := 0; i < 4; i++ {
		props[i] = MakeMapFromKeysAndVals(
			property_util.SECRETS_MANAGER_REGION.Name, region[i],
			property_util.SECRETS_MANAGER_SECRET_ID.Name, secretIds[i],
			property_util.DRIVER_PROTOCOL.Name, "mysql",
		)
		mockPluginServices[i] = beforeAwsSecretsManagerConnectionPluginTests(t)
	}

	assert.Equal(t, 0, aws_secrets_manager.SecretsCache.Size())

	for i := 0; i < 4; i++ {
		awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginServices[i], props[i], NewMockAwsSecretsManagerClient)
		_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props[i], false, mockConnFunc)
		assert.Nil(t, err)
	}
	assert.Equal(t, 4, aws_secrets_manager.SecretsCache.Size())
}

func TestAwsSecretsManagerConnectionPluginLoginError(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockLoginError := &mysql.MySQLError{SQLState: [5]byte(([]byte(mysql_driver.SqlStateAccessError))[:5])}
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return nil, mockLoginError
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)

	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)
	awsSecretsManagerConnectionPlugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(mockPluginService, props, NewMockAwsSecretsManagerClient)
	assert.Nil(t, err)
	connection, err := awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, connection)
	assert.NotNil(t, err)
	assert.Equal(t, mockLoginError, err)
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())
	assert.Equal(t, "testuser", property_util.USER.Get(resultProps))
	assert.Equal(t, "testpassword", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginCustomJsonKeys(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, "us-west-2",
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_SECRET_USERNAME_PROPERTY.Name, "db_user",
		property_util.SECRETS_MANAGER_SECRET_PASSWORD_PROPERTY.Name, "db_pass",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockPluginService,
		props,
		NewMockAwsSecretsManagerClientWithCustomSecret("{\"db_user\":\"foo\",\"db_pass\":\"bar\"}"))

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "foo", property_util.USER.Get(resultProps))
	assert.Equal(t, "bar", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginMissingUsernameKey(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	// SECRETS_MANAGER_SECRET_USERNAME_PROPERTY should fall back to "username"
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_SECRET_PASSWORD_PROPERTY.Name, "db_pass",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockPluginService,
		props,
		NewMockAwsSecretsManagerClientWithCustomSecret("{\"username\":\"foo\",\"db_pass\":\"bar\"}"))

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "foo", property_util.USER.Get(resultProps))
	assert.Equal(t, "bar", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginMissingPasswordKey(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	// secretsManagerSecretPasswordProperty should fall back to "password"
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_SECRET_USERNAME_PROPERTY.Name, "db_user",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockPluginService,
		props,
		NewMockAwsSecretsManagerClientWithCustomSecret("{\"db_user\":\"foo\",\"password\":\"bar\"}"))

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "foo", property_util.USER.Get(resultProps))
	assert.Equal(t, "bar", property_util.PASSWORD.Get(resultProps))
}

func TestAwsSecretsManagerConnectionPluginEmptyStringKey(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.SECRETS_MANAGER_SECRET_USERNAME_PROPERTY.Name, "db_user",
		property_util.SECRETS_MANAGER_SECRET_PASSWORD_PROPERTY.Name, "db_pass",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockPluginService,
		props,
		NewMockAwsSecretsManagerClientWithCustomSecret("{\"db_user\":\"\",\"db_pass\":\"\"}"))

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.NotNil(t, err)
	errMsg := error_util.GetMessage("AwsSecretsManagerConnectionPlugin.emptySecretValue", "db_user", "db_pass")
	assert.Equal(t, errMsg, err.Error())
}

// --- Secret rotation window: connect retry. ---

const (
	preRotationSecret    = `{"username":"testuser","password":"oldpassword"}`
	postRotationSecret   = `{"username":"testuser","password":"newpassword"}`
	postRotationPasswd   = "newpassword"
	rotationTestSecretId = "myId"
	rotationTestRegion   = "us-west-2"
)

// rotationTestProps builds the plugin properties for a rotation test. An empty connectRetryTimeoutMs omits
// both retry properties, selecting the default single-retry path.
func rotationTestProps(connectRetryTimeoutMs string, connectRetryIntervalMs string) *utils.RWMap[string, string] {
	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_REGION.Name, rotationTestRegion,
		property_util.SECRETS_MANAGER_SECRET_ID.Name, rotationTestSecretId,
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	if connectRetryTimeoutMs != "" {
		property_util.SECRETS_MANAGER_CONNECT_RETRY_TIMEOUT_MS.Set(props, connectRetryTimeoutMs)
		property_util.SECRETS_MANAGER_CONNECT_RETRY_INTERVAL_MS.Set(props, connectRetryIntervalMs)
	}
	return props
}

// primeStaleSecretsCache puts the pre-rotation credentials in the cache, so that the first connect attempt
// uses them without calling Secrets Manager. The before-hook clears the cache, so this has to be explicit.
func primeStaleSecretsCache(t *testing.T) {
	t.Helper()
	aws_secrets_manager.SecretsCache.Put(
		fmt.Sprintf("%s:%s:%s", rotationTestSecretId, rotationTestRegion,
			auth_helpers.GetCredentialsIdentity(TestAwsCredentials)),
		aws_secrets_manager.AwsRdsSecrets{Username: "testuser", Password: "oldpassword"},
		time.Minute)
}

// rotationConnectFunc counts attempts and accepts only the post-rotation password, rejecting anything else
// with a login error.
func rotationConnectFunc(attempts *int) (driver_infrastructure.ConnectFunc, *mysql.MySQLError) {
	loginError := &mysql.MySQLError{SQLState: [5]byte(([]byte(mysql_driver.SqlStateAccessError))[:5])}
	return func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		*attempts++
		if property_util.PASSWORD.Get(props) == postRotationPasswd {
			return &MockConn{}, nil
		}
		return nil, loginError
	}, loginError
}

func newRotationHostInfo(t *testing.T) *host_info_util.HostInfo {
	t.Helper()
	hostInfo, err := host_info_util.NewHostInfoBuilder().
		SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	return hostInfo
}

// The default path still re-fetches once when the cached secret is stale. This branch had no coverage before.
func TestAwsSecretsManagerConnectionPluginStaleCacheSingleRetry(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	primeStaleSecretsCache(t)
	// The rotation has already completed, so the very first fetch returns the new secret.
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 0,
	}
	attempts := 0
	connectFunc, _ := rotationConnectFunc(&attempts)

	props := rotationTestProps("", "")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, 2, attempts)
	assert.Equal(t, int64(1), client.Fetches())
}

// A rotation window that outlasts a single re-fetch is bridged by the retry budget.
func TestAwsSecretsManagerConnectionPluginRetriesAcrossRotationWindowWarmCache(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	primeStaleSecretsCache(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 2,
	}
	attempts := 0
	connectFunc, _ := rotationConnectFunc(&attempts)

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.NoError(t, err)
	assert.NotNil(t, conn)
	// Attempt 1 uses the cache, so there is one more attempt than there are fetches.
	assert.Equal(t, 4, attempts)
	assert.Equal(t, int64(3), client.Fetches())
}

// With an empty cache the first attempt already fetched, the case the single-retry path skips.
func TestAwsSecretsManagerConnectionPluginRetriesAcrossRotationWindowColdCache(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 2,
	}
	attempts := 0
	connectFunc, _ := rotationConnectFunc(&attempts)

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, 3, attempts)
	assert.Equal(t, int64(3), client.Fetches())
}

func TestAwsSecretsManagerConnectionPluginConnectRetryBudgetExhausted(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	// The secret never rotates, so no attempt can succeed.
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  preRotationSecret,
		PromoteAfterFetches: 0,
	}
	attempts := 0
	connectFunc, loginError := rotationConnectFunc(&attempts)

	timeout := 400 * time.Millisecond
	props := rotationTestProps("400", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	start := time.Now()
	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)
	elapsed := time.Since(start)

	assert.Nil(t, conn)
	assert.Equal(t, loginError, err)
	// Jitter makes the exact attempt count nondeterministic by design, so only bounds are asserted.
	assert.GreaterOrEqual(t, attempts, 2)
	assert.GreaterOrEqual(t, elapsed, timeout)
	assert.Less(t, elapsed, 5*timeout)
}

// A driver may hand back a connection alongside an error. Every discarded connection must be closed and the
// one handed to the caller must not be.
func TestAwsSecretsManagerConnectionPluginConnectRetryClosesFailedConnections(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 2,
	}
	loginError := &mysql.MySQLError{SQLState: [5]byte(([]byte(mysql_driver.SqlStateAccessError))[:5])}
	var conns []*MockConn
	connectFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		// A fresh instance per call is what makes a per-attempt leak detectable.
		c := &MockConn{}
		conns = append(conns, c)
		if property_util.PASSWORD.Get(props) == postRotationPasswd {
			return c, nil
		}
		return c, loginError
	}

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Len(t, conns, 3)
	for i, c := range conns[:len(conns)-1] {
		assert.Equal(t, 1, c.closeCounter, "failed attempt %d leaked its connection", i+1)
	}
	assert.Equal(t, 0, conns[len(conns)-1].closeCounter, "the returned connection must not be closed")
}

// A transient Secrets Manager failure mid-retry must not end the loop.
func TestAwsSecretsManagerConnectionPluginConnectRetrySurvivesFetchFailure(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 2,
		FailFetchesAt:       map[int64]bool{2: true},
	}
	attempts := 0
	connectFunc, _ := rotationConnectFunc(&attempts)

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.NoError(t, err)
	assert.NotNil(t, conn)
	// Fetch 1 is pre-rotation, fetch 2 fails, fetch 3 promotes. The failed fetch costs no connect attempt.
	assert.Equal(t, int64(3), client.Fetches())
	assert.Equal(t, 2, attempts)
}

// When the budget runs out the login failure is reported, not a fetch failure that happened along the way.
func TestAwsSecretsManagerConnectionPluginConnectRetryReportsLoginError(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  preRotationSecret,
		PromoteAfterFetches: 0,
		FailFetchesAt:       map[int64]bool{2: true},
	}
	attempts := 0
	connectFunc, loginError := rotationConnectFunc(&attempts)

	props := rotationTestProps("400", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.Nil(t, conn)
	assert.Equal(t, loginError, err)
}

func TestAwsSecretsManagerConnectionPluginConnectRetrySkipsNonLoginError(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 0,
	}
	networkError := errors.New("connection refused")
	attempts := 0
	connectFunc := func(_ *utils.RWMap[string, string]) (driver.Conn, error) {
		attempts++
		return nil, networkError
	}

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.Nil(t, conn)
	assert.Equal(t, networkError, err)
	assert.Equal(t, 1, attempts)
}

func TestAwsSecretsManagerConnectionPluginConnectRetryOffByDefault(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 2,
	}
	attempts := 0
	connectFunc, loginError := rotationConnectFunc(&attempts)

	props := rotationTestProps("", "")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.Connect(newRotationHostInfo(t), props, false, connectFunc)

	assert.Nil(t, conn)
	assert.Equal(t, loginError, err)
	// Cold cache, so the first attempt already fetched and the single-retry guard skips the retry.
	assert.Equal(t, 1, attempts)
	assert.Equal(t, int64(1), client.Fetches())
}

// ForceConnect shares the retry budget with Connect.
func TestAwsSecretsManagerConnectionPluginForceConnectRetries(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 2,
	}
	attempts := 0
	connectFunc, _ := rotationConnectFunc(&attempts)

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)

	conn, err := plugin.ForceConnect(newRotationHostInfo(t), props, false, connectFunc)

	assert.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, 3, attempts)
	assert.Equal(t, int64(3), client.Fetches())
}

func TestAwsSecretsManagerConnectionPluginConnectRetryCachesPostRotationSecret(t *testing.T) {
	mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
	client := &MockRotatingSecretsManagerClient{
		PreRotationSecret:   preRotationSecret,
		PostRotationSecret:  postRotationSecret,
		PromoteAfterFetches: 1,
	}
	attempts := 0
	connectFunc, _ := rotationConnectFunc(&attempts)

	props := rotationTestProps("5000", "100")
	plugin, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockServicesContainer, props, NewMockRotatingAwsSecretsManagerClient(client))
	assert.Nil(t, err)
	hostInfo := newRotationHostInfo(t)

	conn, err := plugin.Connect(hostInfo, props, false, connectFunc)
	assert.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, 1, aws_secrets_manager.SecretsCache.Size())
	fetchesAfterFirstConnect := client.Fetches()

	// The second connection is served from the cache, with no further call to Secrets Manager.
	conn, err = plugin.Connect(hostInfo, props, false, connectFunc)
	assert.NoError(t, err)
	assert.NotNil(t, conn)
	assert.Equal(t, fetchesAfterFirstConnect, client.Fetches())
}

func TestAwsSecretsManagerConnectionPluginNegativeConnectRetryProps(t *testing.T) {
	for _, prop := range []property_util.AwsWrapperProperty{
		property_util.SECRETS_MANAGER_CONNECT_RETRY_TIMEOUT_MS,
		property_util.SECRETS_MANAGER_CONNECT_RETRY_INTERVAL_MS,
	} {
		mockServicesContainer := beforeAwsSecretsManagerConnectionPluginTests(t)
		props := rotationTestProps("1000", "100")
		prop.Set(props, "-1")

		_, err := aws_secrets_manager.NewAwsSecretsManagerPlugin(
			mockServicesContainer, props, NewMockAwsSecretsManagerClient)

		assert.Equal(t,
			error_util.GetMessage("AwsWrapperProperty.requiresNonNegativeIntValue", prop.Name),
			err.Error())
	}
}

func TestAwsSecretsManagerConnectionPluginMixedDataTypes(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.SECRETS_MANAGER_SECRET_ID.Name, "myId",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService := beforeAwsSecretsManagerConnectionPluginTests(t)

	// Ensure the plugin can parse the JSON even if it contains different formats like integer and boolean
	awsSecretsManagerConnectionPlugin, _ := aws_secrets_manager.NewAwsSecretsManagerPlugin(
		mockPluginService,
		props,
		NewMockAwsSecretsManagerClientWithCustomSecret("{\"username\":\"foo\",\"password\":\"bar\",\"port\":3306,\"ssl\":true}"))

	_, err = awsSecretsManagerConnectionPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t, "foo", property_util.USER.Get(resultProps))
	assert.Equal(t, "bar", property_util.PASSWORD.Get(resultProps))
}
