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
	"reflect"
	"strings"
	"testing"

	mock_driver_infrastructure "github.com/aws/aws-advanced-go-wrapper/.test/test/mocks/awssql/driver_infrastructure"
	awsDriver "github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver_infrastructure"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/plugins"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/plugins/efm"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/plugins/limitless"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils/telemetry"
	"github.com/aws/aws-advanced-go-wrapper/iam"
	"github.com/golang/mock/gomock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func setupChainBuilderMocks(ctrl *gomock.Controller) *mock_driver_infrastructure.MockServicesContainer {
	mockPluginManager := mock_driver_infrastructure.NewMockPluginManager(ctrl)
	mockPluginService := mock_driver_infrastructure.NewMockPluginService(ctrl)
	mockContainer := mock_driver_infrastructure.NewMockServicesContainer(ctrl)

	mockContainer.EXPECT().GetPluginService().Return(mockPluginService).AnyTimes()
	mockContainer.EXPECT().GetPluginManager().Return(mockPluginManager).AnyTimes()
	mockContainer.EXPECT().GetTelemetryFactory().Return(telemetry.NewNilTelemetryFactory()).AnyTimes()
	mockContainer.EXPECT().GetConnectionProvider().Return(nil).AnyTimes()
	mockPluginService.EXPECT().GetTelemetryFactory().Return(telemetry.NewNilTelemetryFactory()).AnyTimes()
	mockPluginManager.EXPECT().GetDefaultConnectionProvider().Return(nil).AnyTimes()
	mockPluginManager.EXPECT().GetEffectiveConnectionProvider().Return(nil).AnyTimes()
	mockPluginManager.EXPECT().GetConnectionProviderManager().Return(driver_infrastructure.ConnectionProviderManager{}).AnyTimes()

	return mockContainer
}

func TestSortPlugins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockContainer := setupChainBuilderMocks(ctrl)

	builder := &awsDriver.ConnectionPluginChainBuilder{}
	props := MakeMapFromKeysAndVals(property_util.PLUGINS.Name, "iam,efm,failover")
	availablePlugins := map[string]driver_infrastructure.ConnectionPluginFactory{
		"failover":      plugins.NewFailoverPluginFactory(),
		"efm":           efm.NewHostMonitoringPluginFactory(),
		"limitless":     limitless.NewLimitlessPluginFactory(),
		"executionTime": plugins.NewExecutionTimePluginFactory(),
		"iam":           iam.NewIamAuthPluginFactory(),
	}
	pluginList, err := builder.GetPlugins(mockContainer, props, availablePlugins)
	require.Nil(t, err)

	assert.Equal(t, 4, len(pluginList), "Expected 4 plugins.")
	assert.Equal(t, "*plugins.FailoverPlugin", reflect.TypeOf(pluginList[0]).String())
	assert.Equal(t, "*efm.HostMonitorConnectionPlugin", reflect.TypeOf(pluginList[1]).String())
	assert.Equal(t, "*iam.IamAuthPlugin", reflect.TypeOf(pluginList[2]).String())
	assert.Equal(t, "*plugins.DefaultPlugin", reflect.TypeOf(pluginList[3]).String())
}

func TestPreservePluginOrder(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockContainer := setupChainBuilderMocks(ctrl)

	builder := &awsDriver.ConnectionPluginChainBuilder{}
	props := MakeMapFromKeysAndVals(property_util.PLUGINS.Name, "iam,efm,failover", property_util.AUTO_SORT_PLUGIN_ORDER.Name, "false")
	availablePlugins := map[string]driver_infrastructure.ConnectionPluginFactory{
		"failover":      plugins.NewFailoverPluginFactory(),
		"efm":           efm.NewHostMonitoringPluginFactory(),
		"limitless":     limitless.NewLimitlessPluginFactory(),
		"executionTime": plugins.NewExecutionTimePluginFactory(),
		"iam":           iam.NewIamAuthPluginFactory(),
	}
	pluginList, err := builder.GetPlugins(mockContainer, props, availablePlugins)
	require.Nil(t, err)

	assert.Equal(t, 4, len(pluginList), "Expected 4 plugins.")
	assert.Equal(t, "*iam.IamAuthPlugin", reflect.TypeOf(pluginList[0]).String())
	assert.Equal(t, "*efm.HostMonitorConnectionPlugin", reflect.TypeOf(pluginList[1]).String())
	assert.Equal(t, "*plugins.FailoverPlugin", reflect.TypeOf(pluginList[2]).String())
	assert.Equal(t, "*plugins.DefaultPlugin", reflect.TypeOf(pluginList[3]).String())
}

func TestSortAllPlugins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockContainer := setupChainBuilderMocks(ctrl)

	builder := &awsDriver.ConnectionPluginChainBuilder{}
	props := MakeMapFromKeysAndVals(property_util.PLUGINS.Name, "iam,executionTime,limitless,efm,failover", property_util.LIMITLESS_USE_SHARD_GROUP_URL.Name, "false")
	availablePlugins := map[string]driver_infrastructure.ConnectionPluginFactory{
		"failover":      plugins.NewFailoverPluginFactory(),
		"efm":           efm.NewHostMonitoringPluginFactory(),
		"limitless":     limitless.NewLimitlessPluginFactory(),
		"executionTime": plugins.NewExecutionTimePluginFactory(),
		"iam":           iam.NewIamAuthPluginFactory(),
	}
	pluginList, err := builder.GetPlugins(mockContainer, props, availablePlugins)
	require.Nil(t, err)

	assert.Equal(t, 6, len(pluginList), "Expected 6 plugins.")
	assert.Equal(t, "*plugins.ExecutionTimePlugin", reflect.TypeOf(pluginList[0]).String())
	assert.Equal(t, "*limitless.LimitlessPlugin", reflect.TypeOf(pluginList[1]).String())
	assert.Equal(t, "*plugins.FailoverPlugin", reflect.TypeOf(pluginList[2]).String())
	assert.Equal(t, "*efm.HostMonitorConnectionPlugin", reflect.TypeOf(pluginList[3]).String())
	assert.Equal(t, "*iam.IamAuthPlugin", reflect.TypeOf(pluginList[4]).String())
	assert.Equal(t, "*plugins.DefaultPlugin", reflect.TypeOf(pluginList[5]).String())
}

func TestSortPluginsPlacesConnectionLifetimeFirst(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockContainer := setupChainBuilderMocks(ctrl)

	builder := &awsDriver.ConnectionPluginChainBuilder{}
	props := MakeMapFromKeysAndVals(
		property_util.PLUGINS.Name, "iam,efm,failover,connectionLifetime",
		property_util.CONNECTION_LIFETIME_MS.Name, "300000")
	availablePlugins := map[string]driver_infrastructure.ConnectionPluginFactory{
		"failover":           plugins.NewFailoverPluginFactory(),
		"efm":                efm.NewHostMonitoringPluginFactory(),
		"iam":                iam.NewIamAuthPluginFactory(),
		"connectionLifetime": plugins.NewConnectionLifetimePluginFactory(),
	}
	pluginList, err := builder.GetPlugins(mockContainer, props, availablePlugins)
	require.Nil(t, err)

	assert.Equal(t, 5, len(pluginList), "Expected 5 plugins.")
	assert.Equal(t, "*plugins.ConnectionLifetimePlugin", reflect.TypeOf(pluginList[0]).String())
	assert.Equal(t, "*plugins.FailoverPlugin", reflect.TypeOf(pluginList[1]).String())
	assert.Equal(t, "*efm.HostMonitorConnectionPlugin", reflect.TypeOf(pluginList[2]).String())
	assert.Equal(t, "*iam.IamAuthPlugin", reflect.TypeOf(pluginList[3]).String())
	assert.Equal(t, "*plugins.DefaultPlugin", reflect.TypeOf(pluginList[4]).String())
}

// weightStubPlugin stands in for a plugin so the chain builder can sort every plugin code without creating real plugins.
type weightStubPlugin struct {
	plugins.BaseConnectionPlugin
	code string
}

func (p *weightStubPlugin) GetPluginCode() string {
	return p.code
}

type weightStubPluginFactory struct {
	code string
}

func (f weightStubPluginFactory) GetInstance(
	_ driver_infrastructure.ServicesContainer,
	_ *utils.RWMap[string, string]) (driver_infrastructure.ConnectionPlugin, error) {
	return &weightStubPlugin{code: f.code}, nil
}

func (f weightStubPluginFactory) ClearCaches() {}

func TestSortPluginsPlacesConnectionLifetimeBeforeEveryOtherPlugin(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockContainer := setupChainBuilderMocks(ctrl)

	// Every plugin code with a fixed weight, with the connection lifetime plugin last. The execution time and connect
	// time plugins are left out because their weight depends on their position in the list.
	pluginCodes := []string{
		driver_infrastructure.DEVELOPER_PLUGIN_CODE,
		driver_infrastructure.OKTA_PLUGIN_CODE,
		driver_infrastructure.ADFS_PLUGIN_CODE,
		driver_infrastructure.SECRETS_MANAGER_PLUGIN_CODE,
		driver_infrastructure.IAM_PLUGIN_CODE,
		driver_infrastructure.LIMITLESS_PLUGIN_CODE,
		driver_infrastructure.EFM_PLUGIN_CODE,
		driver_infrastructure.GDB_READ_WRITE_SPLITTING_PLUGIN_CODE,
		driver_infrastructure.READ_WRITE_SPLITTING_PLUGIN_CODE,
		driver_infrastructure.GDB_FAILOVER_PLUGIN_CODE,
		driver_infrastructure.FAILOVER_PLUGIN_CODE,
		driver_infrastructure.BLUE_GREEN_PLUGIN_CODE,
		driver_infrastructure.AURORA_CONNECTION_TRACKER_PLUGIN_CODE,
		driver_infrastructure.AURORA_INITIAL_CONNECTION_STRATEGY_PLUGIN_CODE,
		driver_infrastructure.CUSTOM_ENDPOINT_PLUGIN_CODE,
		driver_infrastructure.CONNECTION_LIFETIME_PLUGIN_CODE,
	}
	availablePlugins := map[string]driver_infrastructure.ConnectionPluginFactory{}
	for _, code := range pluginCodes {
		availablePlugins[code] = weightStubPluginFactory{code: code}
	}
	builder := &awsDriver.ConnectionPluginChainBuilder{}
	props := MakeMapFromKeysAndVals(property_util.PLUGINS.Name, strings.Join(pluginCodes, ","))

	pluginList, err := builder.GetPlugins(mockContainer, props, availablePlugins)
	require.Nil(t, err)

	require.Equal(t, len(pluginCodes)+1, len(pluginList))
	assert.Equal(t, driver_infrastructure.CONNECTION_LIFETIME_PLUGIN_CODE, pluginList[0].GetPluginCode())
}

func TestNoPlugins(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	mockContainer := setupChainBuilderMocks(ctrl)

	builder := &awsDriver.ConnectionPluginChainBuilder{}
	props := MakeMapFromKeysAndVals(property_util.PLUGINS.Name, "none")
	availablePlugins := map[string]driver_infrastructure.ConnectionPluginFactory{
		"failover":      plugins.NewFailoverPluginFactory(),
		"efm":           efm.NewHostMonitoringPluginFactory(),
		"limitless":     limitless.NewLimitlessPluginFactory(),
		"executionTime": plugins.NewExecutionTimePluginFactory(),
		"iam":           iam.NewIamAuthPluginFactory(),
	}
	pluginList, err := builder.GetPlugins(mockContainer, props, availablePlugins)
	require.Nil(t, err)

	assert.Equal(t, 1, len(pluginList), "Expected 1 plugin.")
	assert.Equal(t, "*plugins.DefaultPlugin", reflect.TypeOf(pluginList[0]).String())
}
