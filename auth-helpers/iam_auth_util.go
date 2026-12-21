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
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"strconv"
	"strings"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/region_util"
	"github.com/aws/aws-sdk-go-v2/aws"
)

// NoCredentialsIdentity stands in for the identity of a connection whose credentials do not resolve.
// Nothing tells two such connections apart, and what they produce is signed with nobody's
// credentials, so one shared cache entry is correct for all of them.
const NoCredentialsIdentity = "none"

// Cache keys are only compared within the process, so this key does not have to be stable across
// runs. A random key means a cache key that reaches a log cannot be reversed, nor confirmed against
// a guess, as a plain unsalted hash could be.
var cacheKeyHmacKey = newCacheKeyHmacKey()

func newCacheKeyHmacKey() []byte {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return key
}

func GetIamHost(iamHost string, hostInfo host_info_util.HostInfo) string {
	if iamHost != "" {
		return iamHost
	}
	return hostInfo.Host
}

func GetIamPort(iamDefaultPort int, hostInfo host_info_util.HostInfo, dialectDefaultPort int) int {
	if iamDefaultPort > 0 {
		return iamDefaultPort
	} else if hostInfo.IsPortSpecified() {
		return hostInfo.Port
	} else {
		return dialectDefaultPort
	}
}

// GetCacheKey builds an authentication token cache key that is not scoped to a signing identity.
//
// Deprecated: a token cached under this key can be served to a connection that signs with different
// credentials, which the token was never generated for. Use GetIdentityCacheKey instead.
func GetCacheKey(user string, hostname string, port int, region region_util.Region) string {
	return fmt.Sprintf("%s:%s:%d:%s", region, hostname, port, user)
}

// GetIdentityCacheKey builds an authentication token cache key that is scoped to the identity that
// signs the token. A token is only accepted for the identity it was generated for, so two
// connections that target the same region, host, port and database user, but sign with different
// identities, must not share a cached token. The identity holds the components that select that
// identity for the connection, such as the AWS credentials it resolves, or the federated user and
// role it signs in as.
func GetIdentityCacheKey(identity []string, user string, hostname string, port int, region region_util.Region) string {
	components := make([]string, 0, 4+len(identity))
	components = append(components,
		escapeCacheKeyComponent(string(region)),
		escapeCacheKeyComponent(hostname),
		strconv.Itoa(port),
		escapeCacheKeyComponent(user))
	for _, component := range identity {
		components = append(components, escapeCacheKeyComponent(component))
	}
	return strings.Join(components, ":")
}

// escapeCacheKeyComponent escapes the separator in a cache key component, so that two different
// component lists cannot produce one key, for example a user named "a:b" and a user "a" whose next
// component is "b".
func escapeCacheKeyComponent(component string) string {
	return strings.ReplaceAll(strings.ReplaceAll(component, "\\", "\\\\"), ":", "\\:")
}

// GetCredentialsIdentity returns a value that identifies the given AWS credentials, for use as a
// cache key component. It covers the access key id, the secret access key and, for temporary
// credentials, the session token. It therefore changes whenever different credentials are used, after
// an edit to the profile in the credentials file or a refresh of temporary credentials. The key holds
// the secret because the access key id alone is not secret: without it, a connection presenting the
// right access key id and a wrong secret would be handed a token signed with the real secret. The
// values go through an HMAC, so none of them is kept in the cache key.
func GetCredentialsIdentity(credentials aws.Credentials) string {
	signed := credentials.AccessKeyID + "\x00" + credentials.SecretAccessKey
	if credentials.SessionToken != "" {
		signed += "\x00" + credentials.SessionToken
	}
	return hmacCacheKeyComponent(signed)
}

// HashCacheKeySecret hashes a secret cache key component, such as a password, so that it can be part
// of the key without being kept in it.
func HashCacheKeySecret(secret string) string {
	return hmacCacheKeyComponent(secret)
}

func hmacCacheKeyComponent(value string) string {
	mac := hmac.New(sha256.New, cacheKeyHmacKey)
	_, _ = mac.Write([]byte(value))
	return base64.StdEncoding.EncodeToString(mac.Sum(nil))
}
