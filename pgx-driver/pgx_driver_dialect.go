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

package pgx_driver

import (
	"database/sql"
	"database/sql/driver"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver_infrastructure"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/error_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"

	"github.com/jackc/pgx/v5/stdlib"
)

var pgxPersistingProperties = []string{
	property_util.USER.Name,
	property_util.PASSWORD.Name,
	property_util.HOST.Name,
	property_util.DATABASE.Name,
	property_util.PORT.Name,
}

type PgxDriverDialect struct {
	errorHandler error_util.ErrorHandler
}

const (
	PGX_DRIVER_CLASS_NAME           = "stdlib.Driver"
	PGX_DRIVER_REGISTRATION_NAME    = "pgx"
	PGX_V5_DRIVER_REGISTRATION_NAME = "pgx/v5"
)

func NewPgxDriverDialect() *PgxDriverDialect {
	return &PgxDriverDialect{errorHandler: &PgxErrorHandler{}}
}

func (p PgxDriverDialect) IsDialect(driver driver.Driver) bool {
	driverType := reflect.TypeOf(driver).String()
	hostAddrType := reflect.TypeOf(hostAddrPgxDriver{}).String()
	return PGX_DRIVER_CLASS_NAME == driverType || "*"+PGX_DRIVER_CLASS_NAME == driverType ||
		hostAddrType == driverType || "*"+hostAddrType == driverType
}

func (p PgxDriverDialect) GetAllowedOnConnectionMethodNames() []string {
	return append(utils.REQUIRED_METHODS, utils.ROWS_COLUMN_TYPE_LENGTH)
}

func (p PgxDriverDialect) IsNetworkError(err error) bool {
	return p.errorHandler.IsNetworkError(err)
}

func (p PgxDriverDialect) IsLoginError(err error) bool {
	return p.errorHandler.IsLoginError(err)
}

func (p PgxDriverDialect) IsReadOnlyError(err error) bool {
	return p.errorHandler.IsReadOnlyError(err)
}

func (p PgxDriverDialect) IsClosed(conn driver.Conn) bool {
	// If pgx implements driver.Validator, use this
	validator, ok := conn.(driver.Validator)
	if ok {
		return !validator.IsValid()
	}

	// If driver.Validator isn't implemented, use the lower-level method
	stdLibConn, ok := conn.(*stdlib.Conn)
	if ok {
		return stdLibConn.Conn().IsClosed()
	}
	// This should not be reached.
	return false
}

func (p PgxDriverDialect) IsDriverRegistered(drivers map[string]driver.Driver) bool {
	_, existsV4 := drivers[PGX_DRIVER_REGISTRATION_NAME]
	_, existsV5 := drivers[PGX_V5_DRIVER_REGISTRATION_NAME]
	return existsV4 || existsV5
}

func (p PgxDriverDialect) RegisterDriver() {
	sql.Register(PGX_DRIVER_REGISTRATION_NAME, &stdlib.Driver{})
}

func (p PgxDriverDialect) PrepareDsn(properties map[string]string, hostInfo *host_info_util.HostInfo) string {
	var builder strings.Builder
	dialIP := ""
	tlsHost := ""
	if !hostInfo.IsNil() && utils.IsIP(hostInfo.Host) {
		if _, hasHostAddr := properties["hostaddr"]; !hasHostAddr {
			if iamHost := properties[property_util.IAM_HOST.Name]; iamHost != "" && !utils.IsIP(iamHost) {
				tlsHost = iamHost
				dialIP = hostInfo.Host
			} else if origHost := properties[property_util.HOST.Name]; origHost != "" && !utils.IsIP(origHost) {
				tlsHost = origHost
				dialIP = hostInfo.Host
			}
		}
	}

	wroteHost := false
	copyProps := property_util.RemoveInternalAwsWrapperProperties(properties)
	for k, v := range copyProps {
		if slices.Contains(pgxPersistingProperties, k) || !property_util.ALL_WRAPPER_PROPERTIES[k] {
			value := v
			if builder.Len() != 0 {
				builder.WriteString(" ")
			}
			if k == property_util.PORT.Name && !hostInfo.IsNil() && hostInfo.Port != host_info_util.HOST_NO_PORT {
				value = strconv.Itoa(hostInfo.Port)
			}
			if k == property_util.HOST.Name && !hostInfo.IsNil() {
				wroteHost = true
				if tlsHost != "" {
					value = tlsHost
				} else {
					value = hostInfo.Host
				}
			}
			fmt.Fprintf(&builder, "%s=%s", k, value)
		}
	}
	if dialIP != "" {
		if !wroteHost {
			if builder.Len() != 0 {
				builder.WriteString(" ")
			}
			fmt.Fprintf(&builder, "%s=%s", property_util.HOST.Name, tlsHost)
		}
		if builder.Len() != 0 {
			builder.WriteString(" ")
		}
		fmt.Fprintf(&builder, "hostaddr=%s", dialIP)
	}
	return builder.String()
}

func (p PgxDriverDialect) GetDriverRegistrationName() string {
	return PGX_DRIVER_REGISTRATION_NAME
}

func (p PgxDriverDialect) GetRowParser() driver_infrastructure.RowParser {
	return defaultRowParser
}

func (p PgxDriverDialect) GetPropertyResolver() driver_infrastructure.DriverPropertyResolver {
	return defaultPropertyResolver
}
