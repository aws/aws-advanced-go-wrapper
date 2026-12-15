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
	"fmt"
	"net"
	"strings"
	"testing"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/host_info_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/go-sql-driver/mysql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestGetHostsFromDsnWithPgxDsnUrl(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost:5432/pgx_test?sslmode=disable&foo=bar&customEndpoint=https://someendpoint.com:3456"
	hosts, err := property_util.GetHostsFromDsn(dsn, true)

	if err != nil {
		t.Errorf(`Unexpected error when calling GetHostsFromDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, 1, len(hosts))
	assert.Equal(t, "localhost", hosts[0].Host)
	assert.Equal(t, 5432, hosts[0].Port)
	assert.Equal(t, host_info_util.AVAILABLE, hosts[0].Availability)
	assert.Equal(t, host_info_util.WRITER, hosts[0].Role)
	assert.Equal(t, host_info_util.HOST_DEFAULT_WEIGHT, hosts[0].Weight)
}

func TestParseDsnPgxUrl(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost:5432/pgx_test?sslmode=disable&foo=bar&customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "disable", GetValueOrEmptyString(props, "sslmode"))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseDsnPgxUrlNoPort(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost/pgx_test"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
}

func TestParseDsnPgxUrlNoDb(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost:5432"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))

	dsnTrailingSlash := "postgres://someUser:somePassword@localhost:5432/"
	props, err = property_util.ParseDsn(dsnTrailingSlash)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
}

func TestParseDsnPgxUrlNoPortNoDb(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))

	dsnWithTrailingSlash := "postgres://someUser:somePassword@localhost/"
	props, err = property_util.ParseDsn(dsnWithTrailingSlash)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
}

func TestParseDsnPgxUrlWithoutParams(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost:5432/pgx_test"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
}

func TestParseDsnPgxUrlWithTrailingSpace(t *testing.T) {
	dsn := "postgres://someUser:somePassword@localhost:5432/pgx_test?sslmode=disable&foo=bar&customEndpoint=https://someendpoint.com:3456&randomNum=4    "
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "disable", GetValueOrEmptyString(props, "sslmode"))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
	assert.Equal(t, "4", GetValueOrEmptyString(props, "randomNum"))
}

func TestParsePgxUrlEndpointWithTrailingDot(t *testing.T) {
	dsnWithTrailingDot := "postgres://someUser:somePassword@mydatabase.com.:5432/pgx_test?foo=bar&pop=snap&customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsnWithTrailingDot)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsnWithTrailingDot, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com.", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseDsnPgxKeyValue(t *testing.T) {
	dsn := "user=someUser password=somePassword host=localhost port=5432 database=pgx_test sslmode=disable foo=bar customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "disable", GetValueOrEmptyString(props, "sslmode"))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseDsnPgxKeyValueWithTrailingSpace(t *testing.T) {
	dsn := "user=someUser password=somePassword host=localhost port=5432 database=pgx_test sslmode=disable foo=bar customEndpoint=https://someendpoint.com:3456    "
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "disable", GetValueOrEmptyString(props, "sslmode"))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseDsnPgxKeyValueWithPathInParams(t *testing.T) {
	dsn := "user=someUser password=somePassword host=localhost port=5432 database=pgx_test sslmode=verify-full sslrootcert=/Users/myuser/mywork/root.pem"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "localhost", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "verify-full", GetValueOrEmptyString(props, "sslmode"))
	assert.Equal(t, "/Users/myuser/mywork/root.pem", GetValueOrEmptyString(props, "sslrootcert"))
}

func TestParsePgxKeyValueEndpointWithTrailingDot(t *testing.T) {
	dsnWithTrailingDot := "user=someUser password=somePassword host=mydatabase.com. port=5432 database=pgx_test foo=bar pop=snap customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsnWithTrailingDot)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsnWithTrailingDot, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com.", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParsePgxKeyValueEndpointWithTrailingSlash(t *testing.T) {
	dsn := "user=someUser password=somePassword host=mydatabase.com/ port=5432 database=pgx_test foo=bar pop=snap customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com/", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParsePgxKeyValueEndpointWithTrailingSlashDot(t *testing.T) {
	dsn := "user=someUser password=somePassword host=mydatabase.com/. port=5432 database=pgx_test foo=bar pop=snap customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "postgresql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com/.", property_util.HOST.Get(props))
	assert.Equal(t, "5432", property_util.PORT.Get(props))
	assert.Equal(t, "pgx_test", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseDsnMySql(t *testing.T) {
	dsn := "someUser:somePassword@tcp(mydatabase.com:3306)/myDatabase?foo=bar&pop=snap&customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseDsnMySqlPasswordWithSpecialCharacters(t *testing.T) {
	tests := []struct {
		name     string
		dsn      string
		user     string
		password string
		host     string
		port     string
		database string
	}{
		{"at sign and slash", "user:p@ss/word@tcp(localhost:3306)/mydb", "user", "p@ss/word", "localhost", "3306", "mydb"},
		{"at sign only", "user:p@ssword@tcp(db.example.com:3306)/mydb?tls=skip-verify", "user", "p@ssword", "db.example.com", "3306", "mydb"},
		{"colon in password", "user:pa:ss@tcp(localhost:3306)/mydb", "user", "pa:ss", "localhost", "3306", "mydb"},
		{"slash only", "user:pa/ss@tcp(localhost:3306)/mydb", "user", "pa/ss", "localhost", "3306", "mydb"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			props, err := property_util.ParseDsn(tt.dsn)
			assert.NoError(t, err)
			assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
			assert.Equal(t, tt.user, property_util.USER.Get(props))
			assert.Equal(t, tt.password, property_util.PASSWORD.Get(props))
			assert.Equal(t, tt.host, property_util.HOST.Get(props))
			assert.Equal(t, tt.port, property_util.PORT.Get(props))
			assert.Equal(t, tt.database, property_util.DATABASE.Get(props))
		})
	}
}

func TestParseDsnMySqlWithoutParams(t *testing.T) {
	dsn := "someUser:somePassword@tcp(mydatabase.com:3306)/myDatabase"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "tcp", property_util.NET.Get(props))
	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
}

func TestParseDsnMySqlNoUserNoPassword(t *testing.T) {
	dsn := "tcp(mydatabase.com:3306)/myDatabase"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "tcp", property_util.NET.Get(props))
	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "", property_util.USER.Get(props))
	assert.Equal(t, "", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
}

func TestParseDsnMySqlWithNoPort(t *testing.T) {
	dsn := "someUser:somePassword@tcp(mydatabase.com)/myDatabase"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
}

func TestParseDsnMySqlWithNoDb(t *testing.T) {
	dsn := "someUser:somePassword@tcp(mydatabase.com:3306)/"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
}

func TestParseMySqlWithTrailingSpace(t *testing.T) {
	dsn := "someUser:somePassword@tcp(mydatabase.com:3306)/myDatabase?foo=bar&pop=snap&numTest=4   "
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "4", GetValueOrEmptyString(props, "numTest"))
}

func TestParseMySqlEndpointWithTrailingDot(t *testing.T) {
	dsnWithTrailingDot := "someUser:somePassword@tcp(mydatabase.com.:3306)/myDatabase?foo=bar&pop=snap&customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsnWithTrailingDot)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsnWithTrailingDot, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com.", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseMySqlEndpointWithTrailingSlash(t *testing.T) {
	dsnWithTrailingSlash := "someUser:somePassword@tcp(mydatabase.com/:3306)/myDatabase?foo=bar&pop=snap&customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsnWithTrailingSlash)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsnWithTrailingSlash, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com/", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseMySqlEndpointWithTrailingSlashDot(t *testing.T) {
	dsn := "someUser:somePassword@tcp(mydatabase.com/.:3306)/myDatabase?foo=bar&pop=snap&customEndpoint=https://someendpoint.com:3456"
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, "somePassword", property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com/.", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestParseMySqlDsnWithIamToken(t *testing.T) {
	iamToken := "mydatabase.com:3306/?Action=connect&DBUser=someUser%"
	dsn := fmt.Sprintf("someUser:%s@tcp(mydatabase.com:3306)/myDatabase?foo=bar&pop=snap&customEndpoint=https://someendpoint.com:3456",
		iamToken)
	props, err := property_util.ParseDsn(dsn)

	if err != nil {
		t.Errorf(`Unexpected error when calling ParseDsn: %s, Error: %q`, dsn, err)
	}

	assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "someUser", property_util.USER.Get(props))
	assert.Equal(t, iamToken, property_util.PASSWORD.Get(props))
	assert.Equal(t, "mydatabase.com", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "myDatabase", property_util.DATABASE.Get(props))
	assert.Equal(t, "bar", GetValueOrEmptyString(props, "foo"))
	assert.Equal(t, "snap", GetValueOrEmptyString(props, "pop"))
	assert.Equal(t, "https://someendpoint.com:3456", GetValueOrEmptyString(props, "customEndpoint"))
}

func TestGetHostsFromDsnWithMultipleHosts(t *testing.T) {
	testDsns := []string{
		"user=someUser password=somePassword host=host1,host2%s database=pgx_test",
		"postgres://someUser:somePassword@host1,host2%s/pgx_test",
		"someUser:somePassword@tcp(host1,host2%s)/myDatabase",
	}
	strBeforePort := []string{" port=", ":", ":"}

	for i, testDsn := range testDsns {
		GetHostsFromDsnWithMultipleHostsNoPort(testDsn, t)
		GetHostsFromDsnWithMultipleHostsOnePort(testDsn, strBeforePort[i], t)
		GetHostsFromDsnWithMultipleHostsMultiplePorts(testDsn, strBeforePort[i], t)
	}
}

func GetHostsFromDsnWithMultipleHostsNoPort(dsn string, t *testing.T) {
	dsn = fmt.Sprintf(dsn, "")
	hosts, err := property_util.GetHostsFromDsn(dsn, true)
	if err != nil {
		t.Errorf(`Unexpected error when calling GetHostsFromDsn: %s, Error: %q`, dsn, err)
	}
	assert.Equal(t, 2, len(hosts))
	assert.Equal(t, host_info_util.HOST_NO_PORT, hosts[0].Port)
	assert.Equal(t, host_info_util.HOST_NO_PORT, hosts[1].Port)
	assert.Equal(t, "host1", hosts[0].Host)
	assert.Equal(t, "host2", hosts[1].Host)
}

func GetHostsFromDsnWithMultipleHostsOnePort(dsn string, strBeforePort string, t *testing.T) {
	dsn = fmt.Sprintf(dsn, strBeforePort+"1234")
	hosts, err := property_util.GetHostsFromDsn(dsn, true)
	if err != nil {
		t.Errorf(`Unexpected error when calling GetHostsFromDsn: %s, Error: %q`, dsn, err)
	}
	assert.Equal(t, 2, len(hosts))
	assert.Equal(t, 1234, hosts[0].Port)
	assert.Equal(t, 1234, hosts[1].Port)
	assert.Equal(t, "host1", hosts[0].Host)
	assert.Equal(t, "host2", hosts[1].Host)
}

func GetHostsFromDsnWithMultipleHostsMultiplePorts(dsn string, strBeforePort string, t *testing.T) {
	dsn = fmt.Sprintf(dsn, strBeforePort+"1234,5678")
	_, err := property_util.GetHostsFromDsn(dsn, true)
	if err == nil {
		t.Errorf("GetHostsFromDsn should throw an error with an invalid value for the port parameter")
	} else {
		assert.True(t, strings.Contains(err.Error(), "port"))
	}
}

func TestParseHostPortPair_ValidWriterWithPort(t *testing.T) {
	hostInfo, err := property_util.ParseHostPortPair("test.cluster-abc.us-west-2.rds.amazonaws.com:5432", 3306)
	assert.NoError(t, err)
	assert.Equal(t, "test.cluster-abc.us-west-2.rds.amazonaws.com", hostInfo.Host)
	assert.Equal(t, 5432, hostInfo.Port)
	assert.Equal(t, host_info_util.WRITER, hostInfo.Role)
}

func TestParseHostPortPair_ValidReaderWithPort(t *testing.T) {
	hostInfo, err := property_util.ParseHostPortPair("test.cluster-ro-abc.us-west-2.rds.amazonaws.com:5433", 3306)
	assert.NoError(t, err)
	assert.Equal(t, "test.cluster-ro-abc.us-west-2.rds.amazonaws.com", hostInfo.Host)
	assert.Equal(t, 5433, hostInfo.Port)
	assert.Equal(t, host_info_util.READER, hostInfo.Role)
}

func TestParseHostPortPair_NoPortProvided(t *testing.T) {
	hostInfo, err := property_util.ParseHostPortPair("test.cluster-ro-abc.us-west-2.rds.amazonaws.com", 3306)
	assert.NoError(t, err)
	assert.Equal(t, "test.cluster-ro-abc.us-west-2.rds.amazonaws.com", hostInfo.Host)
	assert.Equal(t, 3306, hostInfo.Port)
	assert.Equal(t, host_info_util.READER, hostInfo.Role)
}

func TestParseHostPortPair_InvalidPort(t *testing.T) {
	hostInfo, err := property_util.ParseHostPortPair("invalid-host:abc", 3306)
	assert.Nil(t, hostInfo)
	assert.Error(t, err)
}

func TestParseDatabaseFromDsn_PgxUrl(t *testing.T) {
	dsn := "postgres://user:pass@localhost:5432/mydb"
	db, err := property_util.ParseDatabaseFromDsn(dsn)
	assert.NoError(t, err)
	assert.Equal(t, "mydb", db)
}

func TestParseUserFromDsn_PgxUrl(t *testing.T) {
	dsn := "postgres://myuser:mypassword@localhost:5432/mydb"
	user, err := property_util.ParseUserFromDsn(dsn)
	assert.NoError(t, err)
	assert.Equal(t, "myuser", user)
}

func TestParsePasswordFromDsn_PgxUrl(t *testing.T) {
	dsn := "postgres://myuser:mypassword@localhost:5432/mydb"
	pass, err := property_util.ParsePasswordFromDsn(dsn)
	assert.NoError(t, err)
	assert.Equal(t, "mypassword", pass)
}

func TestParseDatabaseFromDsn_MySQL(t *testing.T) {
	dsn := "myuser:mypassword@tcp(localhost:3306)/mydb"
	db, err := property_util.ParseDatabaseFromDsn(dsn)
	assert.NoError(t, err)
	assert.Equal(t, "mydb", db)
}

func TestParseUserFromDsn_MySQL(t *testing.T) {
	dsn := "myuser:mypassword@tcp(localhost:3306)/mydb"
	user, err := property_util.ParseUserFromDsn(dsn)
	assert.NoError(t, err)
	assert.Equal(t, "myuser", user)
}

func TestParsePasswordFromDsn_MySQL(t *testing.T) {
	dsn := "myuser:mypassword@tcp(localhost:3306)/mydb"
	pass, err := property_util.ParsePasswordFromDsn(dsn)
	assert.NoError(t, err)
	assert.Equal(t, "mypassword", pass)
}

func TestGetProtocol_PgxUrl(t *testing.T) {
	dsn := "postgres://user:pass@localhost:5432/db"
	protocol, err := property_util.GetProtocol(dsn)
	assert.NoError(t, err)
	assert.Equal(t, property_util.PGX_DRIVER_PROTOCOL, protocol)
}

func TestGetProtocol_PgxKeyValue(t *testing.T) {
	dsn := "user=postgres password=secret host=localhost dbname=mydb"
	protocol, err := property_util.GetProtocol(dsn)
	assert.NoError(t, err)
	assert.Equal(t, property_util.PGX_DRIVER_PROTOCOL, protocol)
}

func TestGetProtocol_MySQL(t *testing.T) {
	dsn := "myuser:mypassword@tcp(localhost:3306)/mydb"
	protocol, err := property_util.GetProtocol(dsn)
	assert.NoError(t, err)
	assert.Equal(t, property_util.MYSQL_DRIVER_PROTOCOL, protocol)
}

func TestGetProtocol_Invalid(t *testing.T) {
	dsn := "user=postgres password=secret host=localhost dbname=mydb"
	protocol, err := property_util.GetProtocol(dsn)
	assert.NoError(t, err)
	assert.Equal(t, property_util.PGX_DRIVER_PROTOCOL, protocol)

	dsn = "myuser:mypassword@tcp(localhost:3306)/mydb"
	protocol, err = property_util.GetProtocol(dsn)
	assert.NoError(t, err)
	assert.Equal(t, property_util.MYSQL_DRIVER_PROTOCOL, protocol)

	dsn = "postgres://user:pass@localhost:5432/db"
	protocol, err = property_util.GetProtocol(dsn)
	assert.NoError(t, err)
	assert.Equal(t, property_util.PGX_DRIVER_PROTOCOL, protocol)
}

// TestGetProtocolSupportedFormats covers every connection-string form the two
// target drivers document, so that a change to one detection pattern cannot
// quietly claim a DSN belonging to the other format.
//
// The PostgreSQL cases come from the keyword/value and URL examples in the pgx
// ParseConfig documentation, the parameter keywords it lists, and the grammar its
// keyword/value parser implements. The MySQL cases come from the go-sql-driver
// "DSN (Data Source Name)" section and its Examples.
func TestGetProtocolSupportedFormats(t *testing.T) {
	testCases := []struct {
		name     string
		dsn      string
		protocol string
	}{
		// PostgreSQL URL form.
		{"pg url", "postgres://jack:secret@pg.example.com:5432/mydb?sslmode=verify-ca", property_util.PGX_DRIVER_PROTOCOL},
		{"pg url alternate scheme", "postgresql://jack:secret@pg.example.com:5432/mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg url multiple hosts", "postgres://jack:secret@foo.example.com:5432,bar.example.com:5432/mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg url no port", "postgres://jack:secret@pg.example.com/mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg url no database", "postgres://jack:secret@pg.example.com:5432", property_util.PGX_DRIVER_PROTOCOL},
		{"pg url no credentials", "postgres://pg.example.com:5432/mydb", property_util.PGX_DRIVER_PROTOCOL},

		// PostgreSQL keyword/value form.
		{"pg keyword value", "user=jack password=secret host=pg.example.com port=5432 dbname=mydb sslmode=verify-ca", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value single keyword", "dbname=mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value host only", "host=localhost", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value multiple hosts", "host=host1,host2 port=5432,5433 dbname=mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value unix socket directory", "host=/var/run/postgresql dbname=mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value file paths", "host=h sslcert=/tmp/c.pem sslkey=/tmp/k.pem sslrootcert=/tmp/r.pem passfile=/tmp/pgpass", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value service file", "host=h service=svc servicefile=/tmp/svc", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value timeouts and attrs", "host=h connect_timeout=10 target_session_attrs=read-write", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value protocol versions", "host=h min_protocol_version=3.0 max_protocol_version=3.2", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value auth parameters", "host=h channel_binding=require require_auth=scram-sha-256 sslnegotiation=postgres", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value kerberos", "host=h krbsrvname=postgres krbspn=spn sslsni=1", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value application name", "host=h application_name=myapp", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value runtime parameter", "host=h dbname=d plpgsql.check_asserts=on", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value monitoring prefix", "host=h connect_timeout=30 monitoring-connect_timeout=10", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value blue green monitoring prefix", "host=h blue-green-monitoring-connect_timeout=10", property_util.PGX_DRIVER_PROTOCOL},
		{"pg keyword value limitless monitor prefix", "host=h limitless-router-monitor-connect_timeout=10", property_util.PGX_DRIVER_PROTOCOL},

		// PostgreSQL keyword/value grammar details.
		{"pg quoted value with space", "host=localhost password='my secret' dbname=mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg backslash escaped space", `host=localhost password=my\ secret dbname=mydb`, property_util.PGX_DRIVER_PROTOCOL},
		{"pg escaped quote in value", `host=localhost password='it\'s' dbname=mydb`, property_util.PGX_DRIVER_PROTOCOL},
		{"pg whitespace around equals", "host = localhost dbname = mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg leading and trailing whitespace", "  host=localhost dbname=mydb  ", property_util.PGX_DRIVER_PROTOCOL},
		{"pg empty value", "host=localhost password=", property_util.PGX_DRIVER_PROTOCOL},
		{"pg empty quoted value", "host=localhost password=''", property_util.PGX_DRIVER_PROTOCOL},
		{"pg at sign in value", "host=localhost password=p@ss dbname=mydb", property_util.PGX_DRIVER_PROTOCOL},
		{"pg url in value", "host=localhost customEndpoint=https://endpoint.example.com:3456", property_util.PGX_DRIVER_PROTOCOL},

		// MySQL form.
		{"mysql fullest form", "username:password@protocol(address)/dbname?param=value", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql database only", "/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql no database", "/", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql escaped database", "/dbname%2Fwithslash", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql tcp with port", "user:password@tcp(localhost:5555)/mydb?tls=skip-verify&autocommit=true", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql tcp without port", "user:password@tcp(localhost)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql tcp without address", "user:password@tcp/mydb?charset=utf8mb4,utf8", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql default protocol", "user:password@/mydb?sql_mode=TRADITIONAL", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql user without password", "user@unix(/path/to/socket)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql unix socket", "root:pw@unix(/tmp/mysql.sock)/myDatabase?loc=Local", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql unix socket instance path", "user:password@unix(/cloudsql/project-id:region-name:instance-name)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql ipv6 literal", "user:password@tcp([de:ad:be:ef::ca:fe]:80)/mydb?timeout=90s", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql rds endpoint", "id:password@tcp(mydb.cluster-abc.us-east-2.rds.amazonaws.com:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql multiple hosts", "user:password@tcp(host1,host2:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql no credentials", "tcp(localhost:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql empty dsn", "", property_util.MYSQL_DRIVER_PROTOCOL},

		// MySQL credentials need no escaping, which is what issue #587 broke.
		{"mysql space in password", "user:pa ss@tcp(localhost:3306)/mydb?parseTime=true", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql space in user", "us er:pass@tcp(localhost:3306)/mydb?parseTime=true", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql space in password without parameters", "user:pa ss@tcp(localhost:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql tab in password", "user:pa\tss@tcp(localhost:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql space in database", "user:pass@tcp(localhost:3306)/my db", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql space in parameter value", "user:pass@tcp(localhost:3306)/mydb?comment=a b", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql equals in password", "user:pa=ss@tcp(localhost:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql at sign in password", "user:p@ss@tcp(localhost:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql slash in password", "user:pa/ss@tcp(localhost:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
		{"mysql iam token as password", "user:mydb.example.com:3306/?Action=connect&DBUser=user%@tcp(mydb.example.com:3306)/mydb", property_util.MYSQL_DRIVER_PROTOCOL},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			protocol, err := property_util.GetProtocol(testCase.dsn)
			assert.NoError(t, err)
			assert.Equal(t, testCase.protocol, protocol)

			props, err := property_util.ParseDsn(testCase.dsn)
			assert.NoError(t, err)
			assert.Equal(t, testCase.protocol, property_util.DRIVER_PROTOCOL.Get(props))
		})
	}
}

func TestParseDsnMySqlWithSpaceInPassword(t *testing.T) {
	dsn := "user:pa ss@tcp(myhost:3306)/db?parseTime=true"
	props, err := property_util.ParseDsn(dsn)

	assert.NoError(t, err)
	assert.Equal(t, property_util.MYSQL_DRIVER_PROTOCOL, property_util.DRIVER_PROTOCOL.Get(props))
	assert.Equal(t, "user", property_util.USER.Get(props))
	assert.Equal(t, "pa ss", property_util.PASSWORD.Get(props))
	assert.Equal(t, "myhost", property_util.HOST.Get(props))
	assert.Equal(t, "3306", property_util.PORT.Get(props))
	assert.Equal(t, "db", property_util.DATABASE.Get(props))
	assert.Equal(t, "true", GetValueOrEmptyString(props, "parseTime"))
}

func TestMaskSensitiveInfoFromDsnMySqlWithSpaceInPassword(t *testing.T) {
	maskedDsn := property_util.MaskSensitiveInfoFromDsn("user:pa ss@tcp(myhost:3306)/db?parseTime=true")

	assert.Equal(t, "user:***@tcp(myhost:3306)/db?parseTime=true", maskedDsn)
}

func TestParseDsnKeywordValueUnterminatedQuoteEndingInBackslash(t *testing.T) {
	// A backslash as the final byte used to slice past the end of the value.
	_, err := property_util.ParseDsn(`host=h password='secret\`)

	assert.Error(t, err)
}

// An '@' in one parameter value and a '/' in a later one is the order the federated-auth and Okta parameter
// tables document, since idpUsername is an email address and iamIdpArn ends in "saml-provider/...". The
// credentials end at the '@' separating them from the network address, not at one inside a parameter value.
func TestParseDsnMySqlCredentialBoundary(t *testing.T) {
	tests := []struct {
		name     string
		dsn      string
		user     string
		password string
		host     string
		port     string
		database string
	}{
		{
			"at in a parameter, slash in a later parameter",
			"user:password@tcp(h.example.com:3306)/mydb?idpUsername=jimbob@example.com&iamIdpArn=arn:aws:iam::1:saml-provider/adfs",
			"user", "password", "h.example.com", "3306", "mydb",
		},
		{
			"at in a parameter, url in a later parameter",
			"user:password@tcp(h.example.com:3306)/mydb?idpUsername=jimbob@example.com&idpEndpoint=https://example.okta.com",
			"user", "password", "h.example.com", "3306", "mydb",
		},
		{
			"at in a parameter, no credentials of its own",
			"tcp(h.example.com:3306)/mydb?idpUsername=jimbob@example.com&iamIdpArn=arn:aws:iam::1:saml-provider/adfs",
			"", "", "h.example.com", "3306", "mydb",
		},
		{
			// Issue #587 pins a space in the password; the user half has no case of its own.
			"space in the user name",
			"us er:pass@tcp(myhost:3306)/db?parseTime=true", "us er", "pass", "myhost", "3306", "db",
		},
		{
			"parenthesis in the password, no address",
			"user:pa(ss@tcp/mydb", "user", "pa(ss", "", "", "mydb",
		},
		{
			"parenthesis in the password, default network",
			"user:pa(ss@/mydb", "user", "pa(ss", "", "", "mydb",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			props, err := property_util.ParseDsn(tt.dsn)
			require.NoError(t, err)
			require.NotNil(t, props)
			assert.Equal(t, "mysql", property_util.DRIVER_PROTOCOL.Get(props))
			assert.Equal(t, tt.user, property_util.USER.Get(props))
			assert.Equal(t, tt.password, property_util.PASSWORD.Get(props))
			assert.Equal(t, tt.host, property_util.HOST.Get(props))
			assert.Equal(t, tt.port, property_util.PORT.Get(props))
			assert.Equal(t, tt.database, property_util.DATABASE.Get(props))
		})
	}
}

// The wrapper rebuilds the DSN and hands it back to the target driver, so a disagreement about where the
// credentials end is a connection that fails or authenticates as the wrong user. Rather than pin expected
// values by hand, this compares against go-sql-driver/mysql over a cross-product of the components that
// make the boundary ambiguous, for every shape both parsers accept.
func TestParseDsnMySqlMatchesTargetDriver(t *testing.T) {
	users := []string{"user", "u(1", "us@er", "", "u:x"}
	passwords := []string{"pass", "p(w", "p@ss/word", "pa/ss", "p?w", ""}
	networks := []string{"tcp(h:3306)", "tcp", "", "unix(/tmp/s.sock)"}
	databases := []string{"mydb", "my(db)", ""}
	parameters := []string{"", "?x=1", "?x=a@b/c", "?idpUsername=a@b.com"}

	compared := 0
	for _, user := range users {
		for _, password := range passwords {
			for _, network := range networks {
				for _, database := range databases {
					for _, parameter := range parameters {
						credentials := ""
						if user != "" || password != "" {
							credentials = user
							if password != "" {
								credentials += ":" + password
							}
							credentials += "@"
						}
						dsn := credentials + network + "/" + database + parameter

						// Only shapes the target driver accepts are comparable; the wrapper deliberately
						// accepts more, and those have their own cases above.
						config, driverErr := mysql.ParseDSN(dsn)
						if driverErr != nil {
							continue
						}
						compared++

						props, err := property_util.ParseDsn(dsn)
						require.NoError(t, err, "wrapper rejected a DSN the target driver accepts: %q", dsn)
						require.NotNil(t, props, "wrapper returned no properties for %q", dsn)
						assert.Equal(t, config.User, property_util.USER.Get(props), "user for %q", dsn)
						assert.Equal(t, config.Passwd, property_util.PASSWORD.Get(props), "password for %q", dsn)
					}
				}
			}
		}
	}
	assert.Greater(t, compared, 1000, "the cross-product should reach the target driver for most shapes")
}

// The DSNs below are the connection strings go-sql-driver/mysql pins in its own TestDSNParser
// table, which is the complete set of shapes that driver documents as valid. The wrapper rebuilds
// the DSN and hands it back to that driver, so for every one of them the wrapper must agree with
// the driver about the user, the password, the network, the host, the port and the database.
func TestParseDsnMySqlMatchesTargetDriverTable(t *testing.T) {
	driverTableDsns := []string{
		"username:password@protocol(address)/dbname?param=value",
		"username:password@protocol(address)/dbname?param=value&columnsWithAlias=true",
		"username:password@protocol(address)/dbname?param=value&columnsWithAlias=true&multiStatements=true",
		"user@unix(/path/to/socket)/dbname?charset=utf8",
		"user:password@tcp(localhost:5555)/dbname?charset=utf8&tls=true",
		"user:password@tcp(localhost:5555)/dbname?charset=utf8mb4,utf8&tls=skip-verify",
		"user:password@/dbname?loc=UTC&timeout=30s&readTimeout=1s&writeTimeout=1s&allowAllFiles=1" +
			"&clientFoundRows=true&allowOldPasswords=TRUE&collation=utf8mb4_unicode_ci" +
			"&maxAllowedPacket=16777216&tls=false&allowCleartextPasswords=true&parseTime=true&rejectReadOnly=true",
		"user:password@/dbname?allowNativePasswords=false&checkConnLiveness=false&maxAllowedPacket=0&allowFallbackToPlaintext=true",
		"user:p@ss(word)@tcp([de:ad:be:ef::ca:fe]:80)/dbname?loc=Local",
		"/dbname",
		"/dbname%2Fwithslash",
		"@/",
		"/",
		"",
		"user:p@/ssword@/",
		"unix/?arg=%2Fsome%2Fpath.ext",
		"tcp(127.0.0.1)/dbname",
		"tcp(de:ad:be:ef::ca:fe)/dbname",
		"user:password@/dbname?loc=UTC&timeout=30s&parseTime=true&timeTruncate=1h",
		"foo:bar@tcp(192.168.1.50:3307)/baz?timeout=10s&connectionAttributes=program_name:MySQLGoDriver%2FTest,program_version:1.2.3",
	}

	for _, dsn := range driverTableDsns {
		t.Run(dsn, func(t *testing.T) {
			config, driverErr := mysql.ParseDSN(dsn)
			require.NoError(t, driverErr, "the driver's own table must parse: %q", dsn)

			props, err := property_util.ParseDsn(dsn)
			require.NoError(t, err, "wrapper rejected a DSN the target driver accepts: %q", dsn)
			require.NotNil(t, props)

			assert.Equal(t, config.User, property_util.USER.Get(props), "user")
			assert.Equal(t, config.Passwd, property_util.PASSWORD.Get(props), "password")
			assert.Equal(t, config.DBName, property_util.DATABASE.Get(props), "database")

			// The driver substitutes its own default address when the DSN omits one; the wrapper
			// leaves host and port unset and lets PrepareDsn hand the bare network name back.
			if !strings.Contains(dsn, "(") {
				return
			}
			host, port, splitErr := net.SplitHostPort(config.Addr)
			if splitErr != nil {
				host, port = config.Addr, ""
			}
			assert.Equal(t, strings.Trim(host, "[]"), property_util.HOST.Get(props), "host")
			if port != "" && strings.Contains(dsn, ":"+port+")") {
				assert.Equal(t, port, property_util.PORT.Get(props), "port")
			}
		})
	}
}

// A credential boundary must not land inside a parameter value. Each DSN below carries an '@' in
// one parameter and a '/' in a later one, which is the order the federated-auth, Okta and Secrets
// Manager property tables document.
func TestParseDsnMySqlBoundaryNotInsideParameters(t *testing.T) {
	tests := []struct{ name, dsn string }{
		{"wrapper properties, at then slash", "user:password@tcp(h.example.com:3306)/mydb?clusterId=jimbob@example.com&secretsManagerSecretId=prod/db/creds"},
		{"colon-free arn after an email", "user:password@tcp(h.example.com:3306)/mydb?idpUsername=jimbob@example.com&iamIdpArn=saml-provider/adfs"},
		{"time zone after an email", "user:password@tcp(h.example.com:3306)/mydb?idpUsername=a@corp.com&loc=America/New_York"},
		{"generic parameter pair", "user:password@tcp(h.example.com:3306)/mydb?x=a@b&y=c/d"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			props, err := property_util.ParseDsn(tt.dsn)
			require.NoError(t, err)
			assert.Equal(t, "user", property_util.USER.Get(props), "user")
			assert.Equal(t, "password", property_util.PASSWORD.Get(props), "password")
			assert.Equal(t, "h.example.com", property_util.HOST.Get(props), "host")
			assert.Equal(t, "3306", property_util.PORT.Get(props), "port")
			assert.Equal(t, "mydb", property_util.DATABASE.Get(props), "database")
		})
	}
}

// A literal IPv6 address carries colons of its own, so the address cannot be split on the first
// one. The driver documents net.SplitHostPort as the function for this address form.
func TestParseDsnMySqlIpv6Address(t *testing.T) {
	tests := []struct{ name, dsn, host, port string }{
		{"bracketed with a port", "user:password@tcp([de:ad:be:ef::ca:fe]:80)/mydb?timeout=90s", "de:ad:be:ef::ca:fe", "80"},
		{"bracketed without a port", "user:password@tcp([de:ad:be:ef::ca:fe])/mydb", "de:ad:be:ef::ca:fe", ""},
		{"loopback literal", "user:password@tcp([::1]:3306)/mydb", "::1", "3306"},
		{"host name still splits", "user:password@tcp(h.example.com:3306)/mydb", "h.example.com", "3306"},
		{"host name without a port", "user:password@tcp(h.example.com)/mydb", "h.example.com", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			props, err := property_util.ParseDsn(tt.dsn)
			require.NoError(t, err)
			assert.Equal(t, tt.host, property_util.HOST.Get(props), "host")
			assert.Equal(t, tt.port, property_util.PORT.Get(props), "port")
		})
	}
}

func TestParseDsnMySqlFormerlyKnownWrongShapes(t *testing.T) {
	tests := []struct{ name, dsn, user, password, host, port, database string }{
		{
			"password with @ and / when the database name is omitted",
			"user:p@ss/word@tcp(localhost:3306)", "user", "p@ss/word", "localhost", "3306", "",
		},
		{
			"bracketed IPv6 address",
			"user:password@tcp([de:ad:be:ef::ca:fe]:80)/mydb?timeout=90s", "user", "password", "de:ad:be:ef::ca:fe", "80", "mydb",
		},
		{
			"an @ and a / inside one parameter value",
			"user:pass@tcp(h:3306)/mydb?x=a@b/c", "user", "pass", "h", "3306", "mydb",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			props, err := property_util.ParseDsn(tt.dsn)
			require.NoError(t, err)
			assert.Equal(t, tt.user, property_util.USER.Get(props), "user")
			assert.Equal(t, tt.password, property_util.PASSWORD.Get(props), "password")
			assert.Equal(t, tt.host, property_util.HOST.Get(props), "host")
			assert.Equal(t, tt.port, property_util.PORT.Get(props), "port")
			assert.Equal(t, tt.database, property_util.DATABASE.Get(props), "database")
		})
	}
}

// A network name with no address resolves only for tcp and unix.
func TestGetProtocolRejectsBareUnresolvableNetwork(t *testing.T) {
	for _, dsn := range []string{"user:pass@mynet/mydb", "user:pass@protocol/mydb"} {
		_, driverErr := mysql.ParseDSN(dsn)
		require.Error(t, driverErr, "the target driver must reject %q for this test to mean anything", dsn)

		_, err := property_util.GetProtocol(dsn)
		assert.Error(t, err, "a bare network name with no default address is not a MySQL DSN: %q", dsn)
	}

	// The same network names carry credentials correctly once the DSN states an address.
	for _, dsn := range []string{"user:pass@mynet(h:3306)/mydb", "user:pass@tcp6(h:3306)/mydb"} {
		props, err := property_util.ParseDsn(dsn)
		require.NoError(t, err)
		assert.Equal(t, "user", property_util.USER.Get(props), "user for %q", dsn)
		assert.Equal(t, "pass", property_util.PASSWORD.Get(props), "password for %q", dsn)
		assert.Equal(t, "h", property_util.HOST.Get(props), "host for %q", dsn)
	}
}
