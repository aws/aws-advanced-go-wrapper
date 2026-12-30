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
	"context"
	"database/sql"
	"database/sql/driver"
	"strings"

	awsDriver "github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/driver_infrastructure"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
)

type PgxDriver struct {
}

func (d *PgxDriver) Open(dsn string) (driver.Conn, error) {
	wd := awsDriver.AwsWrapperDriver{
		DriverDialect:    NewPgxDriverDialect(),
		UnderlyingDriver: &hostAddrPgxDriver{},
	}
	return wd.Open(dsn)
}

// hostAddrPgxDriver wraps pgx's stdlib.Driver so DSNs containing both host and
// hostaddr dial hostaddr directly (avoiding stale DNS during Blue/Green
// switchovers) while keeping host for TLS certificate verification.
// pgx v5 parses hostaddr in keyword/value DSNs but ignores it when dialing.
type hostAddrPgxDriver struct {
	inner stdlib.Driver
}

func (d *hostAddrPgxDriver) Open(dsn string) (driver.Conn, error) {
	if !strings.Contains(dsn, "hostaddr=") {
		return d.inner.Open(dsn)
	}

	props, err := property_util.ParseDsn(dsn)
	if err != nil {
		return d.inner.Open(dsn)
	}

	dialIP, _ := props.Get("hostaddr")
	tlsHost, _ := props.Get(property_util.HOST.Name)
	if dialIP == "" || !utils.IsIP(dialIP) || tlsHost == "" || utils.IsIP(tlsHost) {
		return d.inner.Open(dsn)
	}

	cfg, err := pgx.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}

	cfg.Host = tlsHost
	cfg.LookupFunc = func(_ context.Context, _ string) ([]string, error) {
		return []string{dialIP}, nil
	}
	if cfg.TLSConfig != nil {
		cfg.TLSConfig.ServerName = tlsHost
	}
	for _, fb := range cfg.Fallbacks {
		fb.Host = tlsHost
		if fb.TLSConfig != nil {
			fb.TLSConfig.ServerName = tlsHost
		}
	}

	return stdlib.GetConnector(*cfg).Connect(context.Background())
}

func ClearCaches() {
	awsDriver.ClearCaches()
}

func init() {
	sql.Register(
		driver_infrastructure.AWS_PGX_DRIVER_CODE,
		&PgxDriver{})

	awsDriver.RegisterUnderlyingDriver(
		PGX_DRIVER_REGISTRATION_NAME,
		&hostAddrPgxDriver{})
}
