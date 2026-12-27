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

package bun_pg_driver

import (
	"strconv"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver_infrastructure"
)

var defaultPropertyResolver driver_infrastructure.DriverPropertyResolver = &bunPgPropertyResolver{}

// bunPgPropertyResolver maps the wrapper's logical timeout keys onto the DSN
// parameters pgdriver reads while parsing a connection string. PrepareDsn is
// the only place this driver configures the underlying connection, so a key
// left unmapped here is a timeout the wrapper can never apply.
type bunPgPropertyResolver struct{}

func (p *bunPgPropertyResolver) GetPropertyName(key driver_infrastructure.DriverPropertyKey) string {
	switch key {
	case driver_infrastructure.ConnectTimeout:
		return "connect_timeout"
	case driver_infrastructure.SocketTimeout:
		// Bounds the socket read, which lets the caller skip a per-query deadline.
		return "read_timeout"
	default:
		return ""
	}
}

// FormatValue renders a millisecond value with its unit. A bare integer is read
// as a number of seconds, so a sub-second value would truncate to zero, and
// zero disables the timeout outright rather than leaving it at the default.
func (p *bunPgPropertyResolver) FormatValue(_ driver_infrastructure.DriverPropertyKey, valueMs int) string {
	return strconv.Itoa(valueMs) + "ms"
}

func (p *bunPgPropertyResolver) CreateProps(opts ...driver_infrastructure.DriverPropertyOption) map[string]string {
	props := make(map[string]string)
	for _, opt := range opts {
		name := p.GetPropertyName(opt.Key)
		if name != "" {
			props[name] = p.FormatValue(opt.Key, opt.Value)
		}
	}
	return props
}
