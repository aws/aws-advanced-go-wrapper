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
	"testing"
	"time"

	mock_driver_infrastructure "github.com/aws/aws-advanced-go-wrapper/.test/test/mocks/awssql/driver_infrastructure"
	mock_telemetry "github.com/aws/aws-advanced-go-wrapper/.test/test/mocks/awssql/util/telemetry"
	auth_helpers "github.com/aws/aws-advanced-go-wrapper/auth-helpers"
	awssql "github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver_infrastructure"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/error_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/region_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/aws/aws-advanced-go-wrapper/iam"
	mysql_driver "github.com/aws/aws-advanced-go-wrapper/mysql-driver"
	"github.com/golang/mock/gomock"

	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
)

func beforeIamAuthPluginTests(t *testing.T, props *utils.RWMap[string, string]) (driver_infrastructure.ServicesContainer, auth_helpers.IamTokenUtility) {
	awssql.ClearCaches()
	UseTestAwsCredentials(t)

	ctrl := gomock.NewController(t)
	mockPluginService := mock_driver_infrastructure.NewMockPluginService(ctrl)
	mockServicesContainer := mock_driver_infrastructure.NewMockServicesContainer(ctrl)
	mockTelemetryFactory := mock_telemetry.NewMockTelemetryFactory(ctrl)
	mockTelemetryCounter := mock_telemetry.NewMockTelemetryCounter(ctrl)
	mockDatabaseDialect := mock_driver_infrastructure.NewMockDatabaseDialect(ctrl)

	mockServicesContainer.EXPECT().GetPluginService().Return(mockPluginService).AnyTimes()
	mockPluginService.EXPECT().GetTelemetryFactory().Return(mockTelemetryFactory).AnyTimes()
	mockPluginService.EXPECT().GetTelemetryContext().Return(context.Background()).AnyTimes()
	mockPluginService.EXPECT().GetDialect().Return(mockDatabaseDialect).AnyTimes()
	mockPluginService.EXPECT().IsLoginError(gomock.Any()).DoAndReturn(func(err error) bool {
		if mysqlErr, ok := err.(*mysql.MySQLError); ok {
			return string(mysqlErr.SQLState[:]) == mysql_driver.SqlStateAccessError
		}
		return false
	}).AnyTimes()
	mockTelemetryFactory.EXPECT().CreateCounter(gomock.Any()).Return(mockTelemetryCounter, nil).AnyTimes()
	mockTelemetryCounter.EXPECT().Inc(gomock.Any()).AnyTimes()
	mockDatabaseDialect.EXPECT().GetDefaultPort().Return(3306).AnyTimes()

	return mockServicesContainer, &MockIamTokenUtility{}
}

func TestIamAuthPluginConnect(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t,
		mockIamTokenUtility.(*MockIamTokenUtility).GetMockTokenValue(),
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.PASSWORD))
	assert.Equal(t, "someUser", mockIamTokenUtility.(*MockIamTokenUtility).CapturedUsername)
	assert.Equal(t, "database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com", mockIamTokenUtility.(*MockIamTokenUtility).CapturedHost)
	assert.Equal(t, 1234, mockIamTokenUtility.(*MockIamTokenUtility).CapturedPort)
	assert.Equal(t, region_util.US_EAST_2, mockIamTokenUtility.(*MockIamTokenUtility).CapturedRegion)
}

func TestIamAuthPluginConnectWithIamProps(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
		property_util.IAM_HOST.Name, "someIamHost",
		property_util.IAM_REGION.Name, string(region_util.US_EAST_1),
		property_util.IAM_DEFAULT_PORT.Name, "9999",
	)
	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, err)
	assert.Equal(t,
		mockIamTokenUtility.(*MockIamTokenUtility).GetMockTokenValue(),
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.PASSWORD))
	assert.Equal(t, "someUser", mockIamTokenUtility.(*MockIamTokenUtility).CapturedUsername)
	assert.Equal(t, "someIamHost", mockIamTokenUtility.(*MockIamTokenUtility).CapturedHost)
	assert.Equal(t, 9999, mockIamTokenUtility.(*MockIamTokenUtility).CapturedPort)
	assert.Equal(t, region_util.US_EAST_1, mockIamTokenUtility.(*MockIamTokenUtility).CapturedRegion)
}

func TestIamAuthPluginConnectInvalidRegionError(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("mydatabasewithnoregion.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
		property_util.IAM_REGION.Name, "someUnknownRegion",
	)
	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.NotNil(t, err)
	assert.Equal(t, error_util.GetMessage("IamAuthPlugin.unableToDetermineRegion", property_util.IAM_REGION.Name), err.Error())
}

func TestIamAuthPluginConnectPopulatesEmptyTokenCache(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	assert.Equal(t, 0, iam.TokenCache.Size())

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Equal(t, 1, iam.TokenCache.Size())
	assert.Nil(t, err)
}

func TestIamAuthPluginConnectUsesCachedToken(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) { return &MockConn{throwError: true}, nil }

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
		property_util.IAM_HOST.Name, "someIamHost",
		property_util.IAM_REGION.Name, string(region_util.US_EAST_1),
		property_util.IAM_DEFAULT_PORT.Name, "9999",
	)

	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	cacheExpirationDuration := time.Duration(180) * time.Second
	cachedToken := "someCachedToken"
	cacheKey := auth_helpers.GetIdentityCacheKey(
		[]string{auth_helpers.GetCredentialsIdentity(TestAwsCredentials)},
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.USER),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IAM_HOST),
		property_util.GetVerifiedWrapperPropertyValue[int](props, property_util.IAM_DEFAULT_PORT),
		region_util.US_EAST_1,
	)

	iam.TokenCache.Put(cacheKey, cachedToken, cacheExpirationDuration)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Equal(t, 0, mockIamTokenUtility.(*MockIamTokenUtility).GenerateAuthenticationTokenCallCounter)
	assert.Nil(t, err)
}

func TestIamAuthPluginConnectCacheExpiredToken(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return &MockConn{throwError: true}, nil
	}

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
		property_util.IAM_HOST.Name, "someIamHost",
		property_util.IAM_REGION.Name, string(region_util.US_EAST_1),
		property_util.IAM_DEFAULT_PORT.Name, "9999",
	)

	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	expiredCacheExpirationDuration := -(time.Duration(180) * time.Second)
	cachedToken := "someCachedToken"
	cacheKey := auth_helpers.GetIdentityCacheKey(
		[]string{auth_helpers.GetCredentialsIdentity(TestAwsCredentials)},
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.USER),
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.IAM_HOST),
		property_util.GetVerifiedWrapperPropertyValue[int](resultProps, property_util.IAM_DEFAULT_PORT),
		region_util.US_EAST_1,
	)

	iam.TokenCache.Put(cacheKey, cachedToken, expiredCacheExpirationDuration)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Equal(t, 1, mockIamTokenUtility.(*MockIamTokenUtility).GenerateAuthenticationTokenCallCounter)
	assert.Nil(t, err)
	assert.Equal(t,
		mockIamTokenUtility.(*MockIamTokenUtility).GetMockTokenValue(),
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.PASSWORD))
	assert.Equal(t, "someUser", mockIamTokenUtility.(*MockIamTokenUtility).CapturedUsername)
	assert.Equal(t, "someIamHost", mockIamTokenUtility.(*MockIamTokenUtility).CapturedHost)
	assert.Equal(t, 9999, mockIamTokenUtility.(*MockIamTokenUtility).CapturedPort)
	assert.Equal(t, region_util.US_EAST_1, mockIamTokenUtility.(*MockIamTokenUtility).CapturedRegion)
}

func TestIamAuthPluginConnectTtlExpiredCachedToken(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockLoginError := &mysql.MySQLError{SQLState: [5]byte(([]byte(mysql_driver.SqlStateAccessError))[:5])}
	mockConnFuncCallCounter := 0
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		if mockConnFuncCallCounter == 0 {
			mockConnFuncCallCounter++
			return nil, mockLoginError
		} else {
			mockConnFuncCallCounter++
			return &MockConn{throwError: true}, nil
		}
	}

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
		property_util.IAM_HOST.Name, "someIamHost",
		property_util.IAM_REGION.Name, string(region_util.US_EAST_1),
		property_util.IAM_DEFAULT_PORT.Name, "9999",
	)

	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	expiredCacheExpirationDuration := time.Duration(180) * time.Second
	cachedToken := "someCachedToken"
	cacheKey := auth_helpers.GetIdentityCacheKey(
		[]string{auth_helpers.GetCredentialsIdentity(TestAwsCredentials)},
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.USER),
		property_util.GetVerifiedWrapperPropertyValue[string](props, property_util.IAM_HOST),
		property_util.GetVerifiedWrapperPropertyValue[int](props, property_util.IAM_DEFAULT_PORT),
		region_util.US_EAST_1,
	)

	iam.TokenCache.Put(cacheKey, cachedToken, expiredCacheExpirationDuration)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Equal(t, 1, mockIamTokenUtility.(*MockIamTokenUtility).GenerateAuthenticationTokenCallCounter)
	assert.Nil(t, err)
	assert.Equal(t,
		mockIamTokenUtility.(*MockIamTokenUtility).GetMockTokenValue(),
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.PASSWORD))
	assert.Equal(t, "someUser", mockIamTokenUtility.(*MockIamTokenUtility).CapturedUsername)
	assert.Equal(t, "someIamHost", mockIamTokenUtility.(*MockIamTokenUtility).CapturedHost)
	assert.Equal(t, 9999, mockIamTokenUtility.(*MockIamTokenUtility).CapturedPort)
	assert.Equal(t, region_util.US_EAST_1, mockIamTokenUtility.(*MockIamTokenUtility).CapturedRegion)
}

// A cached token the database rejected is dropped before the retry, so a connect whose retry cannot
// mint a replacement leaves nothing behind for the next connect to present again.
func TestIamAuthPluginConnectLoginErrorDropsRejectedCachedToken(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockLoginError := &mysql.MySQLError{SQLState: [5]byte(([]byte(mysql_driver.SqlStateAccessError))[:5])}
	mockConnFunc := func(_ *utils.RWMap[string, string]) (driver.Conn, error) {
		return nil, mockLoginError
	}

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
		property_util.IAM_HOST.Name, "someIamHost",
		property_util.IAM_REGION.Name, string(region_util.US_EAST_1),
		property_util.IAM_DEFAULT_PORT.Name, "9999",
	)

	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)
	mockIamTokenUtility.(*MockIamTokenUtility).GenerateTokenError = errors.New("token generation failed")

	cacheKey := auth_helpers.GetIdentityCacheKey(
		[]string{auth_helpers.GetCredentialsIdentity(TestAwsCredentials)},
		"someUser",
		"someIamHost",
		9999,
		region_util.US_EAST_1,
	)
	iam.TokenCache.Put(cacheKey, "someCachedToken", time.Duration(180)*time.Second)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	_, err = iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Error(t, err)
	_, found := iam.TokenCache.Get(cacheKey)
	assert.False(t, found)
}

func TestIamAuthPluginConnectLoginError(t *testing.T) {
	hostInfo, err := host_info_util.NewHostInfoBuilder().SetHost("database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com").SetPort(1234).Build()
	assert.Nil(t, err)
	mockLoginError := &mysql.MySQLError{SQLState: [5]byte(([]byte(mysql_driver.SqlStateAccessError))[:5])}
	var resultProps *utils.RWMap[string, string]
	mockConnFunc := func(props *utils.RWMap[string, string]) (driver.Conn, error) {
		resultProps = props
		return nil, mockLoginError
	}

	props := MakeMapFromKeysAndVals(
		property_util.USER.Name, "someUser",
		property_util.DRIVER_PROTOCOL.Name, "mysql",
	)
	mockPluginService, mockIamTokenUtility := beforeIamAuthPluginTests(t, props)

	iamAuthPlugin, _ := iam.NewIamAuthPlugin(mockPluginService, mockIamTokenUtility, props)

	result, err := iamAuthPlugin.Connect(hostInfo, props, false, mockConnFunc)

	assert.Nil(t, result)
	assert.NotNil(t, err)
	assert.Equal(t, mockLoginError, err)
	assert.Equal(t,
		mockIamTokenUtility.(*MockIamTokenUtility).GetMockTokenValue(),
		property_util.GetVerifiedWrapperPropertyValue[string](resultProps, property_util.PASSWORD))
	assert.Equal(t, "someUser", mockIamTokenUtility.(*MockIamTokenUtility).CapturedUsername)
	assert.Equal(t, "database-test-name.cluster-XYZ.us-east-2.rds.amazonaws.com", mockIamTokenUtility.(*MockIamTokenUtility).CapturedHost)
	assert.Equal(t, 1234, mockIamTokenUtility.(*MockIamTokenUtility).CapturedPort)
	assert.Equal(t, region_util.US_EAST_2, mockIamTokenUtility.(*MockIamTokenUtility).CapturedRegion)
	assert.Equal(t, 1, mockIamTokenUtility.(*MockIamTokenUtility).GenerateAuthenticationTokenCallCounter)
}
