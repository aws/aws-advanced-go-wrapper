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

package auth_helpers

import (
	"context"
	"sync"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
)

type AwsCredentialsProviderHandler interface {
	GetAwsCredentialsProvider(hostInfo host_info_util.HostInfo, props map[string]string) (aws.CredentialsProvider, error)
}

var awsCredentialsProviderHandler AwsCredentialsProviderHandler

var awsCredentialsProviderManageLock sync.RWMutex

func GetAwsCredentialsProvider(hostInfo host_info_util.HostInfo, props map[string]string) (aws.CredentialsProvider, error) {
	awsCredentialsProviderManageLock.RLock()
	defer awsCredentialsProviderManageLock.RUnlock()
	if awsCredentialsProviderHandler != nil {
		return awsCredentialsProviderHandler.GetAwsCredentialsProvider(hostInfo, props)
	}
	return getDefaultProvider(property_util.GetVerifiedWrapperPropertyValueFromMap[string](props, property_util.AWS_PROFILE))
}

func SetAwsCredentialsProviderHandler(credentialsHandler AwsCredentialsProviderHandler) {
	awsCredentialsProviderManageLock.Lock()
	defer awsCredentialsProviderManageLock.Unlock()
	awsCredentialsProviderHandler = credentialsHandler
}

// SigningCredentials holds the credentials a connection authenticates with, together with the value
// that identifies them in a cache key. Both come out of one resolution, so an entry is never cached
// under a key naming credentials other than the ones that produced it.
type SigningCredentials struct {
	Provider aws.CredentialsProvider
	Identity string
}

// Providers kept so that the AWS SDK serves credentials from the provider's own cache instead of
// walking the credentials provider chain, and reading the shared configuration files, on every
// connection. Cleared by ClearReusableAwsCredentialsProviders.
var reusableProviders = map[string]aws.CredentialsProvider{}

// GetSigningCredentials resolves the credentials for the given connection and returns them with the
// value identifying them, for a cache key that is scoped to the identity. Pass refresh to build a new
// provider, so that credentials which changed since the last call are picked up.
func GetSigningCredentials(hostInfo host_info_util.HostInfo, props map[string]string, refresh bool) (SigningCredentials, error) {
	provider, err := getReusableProvider(hostInfo, props, refresh)
	if err != nil {
		return SigningCredentials{}, err
	}
	resolved, err := provider.Retrieve(context.TODO())
	if err != nil {
		return SigningCredentials{Provider: provider, Identity: NoCredentialsIdentity}, nil
	}
	return SigningCredentials{
		Provider: credentials.StaticCredentialsProvider{Value: resolved},
		Identity: GetCredentialsIdentity(resolved),
	}, nil
}

// ClearReusableAwsCredentialsProviders drops the providers kept by GetSigningCredentials, so that the
// next connection builds its own.
func ClearReusableAwsCredentialsProviders() {
	awsCredentialsProviderManageLock.Lock()
	defer awsCredentialsProviderManageLock.Unlock()
	clear(reusableProviders)
}

func getReusableProvider(hostInfo host_info_util.HostInfo, props map[string]string, refresh bool) (aws.CredentialsProvider, error) {
	awsCredentialsProviderManageLock.RLock()
	handler := awsCredentialsProviderHandler
	awsCredentialsProviderManageLock.RUnlock()
	if handler != nil {
		return handler.GetAwsCredentialsProvider(hostInfo, props)
	}
	profile := property_util.GetVerifiedWrapperPropertyValueFromMap[string](props, property_util.AWS_PROFILE)

	awsCredentialsProviderManageLock.Lock()
	defer awsCredentialsProviderManageLock.Unlock()
	if !refresh {
		if provider, ok := reusableProviders[profile]; ok {
			return provider, nil
		}
	}
	provider, err := getDefaultProvider(profile)
	if err != nil {
		return nil, err
	}
	reusableProviders[profile] = provider
	return provider, nil
}

func getDefaultProvider(profile string) (aws.CredentialsProvider, error) {
	cfg, err := config.LoadDefaultConfig(context.TODO(),
		config.WithSharedConfigProfile(profile))
	if err != nil {
		return nil, err
	}
	return cfg.Credentials, nil
}
