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
	"strings"
	"testing"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/stretchr/testify/assert"
)

func TestMaskProperties_WithSensitiveProps(t *testing.T) {
	props := MakeMapFromKeysAndVals(
		property_util.PASSWORD.Name, "DoNotShow",
		property_util.IDP_PASSWORD.Name, "AlsoDoNotShow",
		property_util.USER.Name, "username",
	)
	maskedProps := property_util.MaskProperties(props)
	assert.Equal(t, "***", maskedProps[property_util.PASSWORD.Name])
	assert.Equal(t, "***", maskedProps[property_util.IDP_PASSWORD.Name])
	assert.Equal(t, "username", maskedProps[property_util.USER.Name])
}

func TestMaskProperties_WithNoSensitiveProps(t *testing.T) {
	props := MakeMapFromKeysAndVals(property_util.USER.Name, "username")

	maskedProps := property_util.MaskProperties(props)
	assert.Equal(t, "username", maskedProps[property_util.USER.Name])
}

func TestMaskProperties_WithEmptyProps(t *testing.T) {
	props := utils.NewRWMap[string, string]()
	maskedProps := property_util.MaskProperties(props)
	assert.Equal(t, 0, len(maskedProps))
}

func TestMaskSensitiveInfoFromDsn_PgxUrl(t *testing.T) {
	dsnWithPass := "postgres://someUser:somePassword@mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:5432/pgx_test?sslmode=disable&foo=bar&idpPassword=myIdpPassword"

	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithPass)

	// Cannot check with string because order is not guaranteed with Url.
	assert.True(t, strings.Contains(maskedDsn, "someUser:***"))
	assert.True(t, strings.Contains(maskedDsn, "idpPassword=***"))
	assert.False(t, strings.Contains(maskedDsn, "somePassword"))
	assert.False(t, strings.Contains(maskedDsn, "myIdpPassword"))

dsnWithNoPassWithIdpPassword :=  "postgres://@mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:5432/pgx_test?sslmode=disable&foo=bar&idpPassword=myIdpPassword"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoPassWithIdpPassword)
	assert.False(t, strings.Contains(maskedDsn, "myIdpPassword"))

	dsnWithNoSensitiveInfo := "postgres://@mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:5432/pgx_test?sslmode=disable&foo=bar"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoSensitiveInfo)
	assert.Equal(t, len(dsnWithNoSensitiveInfo), len(maskedDsn))
}

func TestMaskSensitiveInfoFromDsn_PgxUrlPasswordWithAtAndSlash(t *testing.T) {
	// url.Parse ends the userinfo at the first '@' and reads the rest of the password as the host, so
	// this DSN used to mask only 'p' and to quote '55' as the host.
	dsnWithAtAndSlash := "postgres://someUser:p@55/Zkq@myHost:5432/myDb"
	assert.Equal(t, "postgres://someUser:***@myHost:5432/myDb", property_util.MaskSensitiveInfoFromDsn(dsnWithAtAndSlash))

	dsnWithAtOnly := "postgres://someUser:p@ss@myHost:5432/myDb"
	assert.Equal(t, "postgres://someUser:***@myHost:5432/myDb", property_util.MaskSensitiveInfoFromDsn(dsnWithAtOnly))

	// The same DSN carrying a sensitive query parameter: both the credentials and the parameter are
	// masked, and the address the message quotes is the real one.
	dsnWithIdpPassword := "postgres://someUser:p@55/Zkq@myHost:5432/myDb?idpPassword=qp55Secret&sslmode=disable"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithIdpPassword)
	assert.True(t, strings.Contains(maskedDsn, "someUser:***@myHost:5432/myDb"))
	assert.True(t, strings.Contains(maskedDsn, "idpPassword=***"))
	assert.False(t, strings.Contains(maskedDsn, "qp55Secret"))
	assert.False(t, strings.Contains(maskedDsn, "p@55"))
}

func TestMaskSensitiveInfoFromDsn_MySQL(t *testing.T) {
	dsnWithPass := "someUser:somePassword@tcp(mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:3306)/myDatabase?foo=bar&pop=snap&idpPassword=myIdpPassword"

	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithPass)

	// Cannot check with string because order is not guaranteed with Url.
	assert.True(t, strings.Contains(maskedDsn, "someUser:***"))
	assert.True(t, strings.Contains(maskedDsn, "idpPassword=***"))
	assert.False(t, strings.Contains(maskedDsn, "somePassword"))
	assert.False(t, strings.Contains(maskedDsn, "myIdpPassword"))

	dsnWithNoPassWithIdpPassword := "@tcp(mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:3306)/myDatabase?foo=bar&pop=snap&idpPassword=myIdpPassword"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoPassWithIdpPassword)
	assert.False(t, strings.Contains(maskedDsn, "myIdpPassword"))

	dsnWithNoSensitiveInfo := "@tcp(mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:3306)/myDatabase?foo=bar&pop=snap"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoSensitiveInfo)
	assert.Equal(t, dsnWithNoSensitiveInfo, maskedDsn)
}

func TestMaskSensitiveInfoFromDsn_PgxKeywordValue(t *testing.T) {
	dsnWithPass := "host=myHost port=5432 user=user password=somePassword dbname=db idpPassword=myIdpPassword"

	expectedMaskedDsnWithPass := "host=myHost port=5432 user=user password=*** dbname=db idpPassword=***"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithPass)

	assert.Equal(t, expectedMaskedDsnWithPass, maskedDsn)

	dsnWithNoPassWithIdpPassword := "host=myHost port=5432 user=user dbname=db idpPassword=myIdpPassword"
	expectedMaskedDsnWithNoPassWithIdpPassword := "host=myHost port=5432 user=user dbname=db idpPassword=***"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoPassWithIdpPassword)
	assert.Equal(t, expectedMaskedDsnWithNoPassWithIdpPassword, maskedDsn)

	dsnWithNoSensitiveInfo := "host=myHost port=5432 user=user dbname=db"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoSensitiveInfo)
	assert.Equal(t, dsnWithNoSensitiveInfo, maskedDsn)
}

func TestMaskSensitiveInfoFromDsn_PgxKeywordValue_QuotedPasswordWithSpaces(t *testing.T) {
	dsnWithQuotedPass := "host=myHost port=5432 user=user password='my secret  password' dbname=db"
	expectedMasked := "host=myHost port=5432 user=user password=*** dbname=db"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithQuotedPass)
	assert.Equal(t, expectedMasked, maskedDsn)
}

func TestMaskSensitiveInfoFromDsn_PgxKeywordValue_QuotedPasswordWithSpecialChars(t *testing.T) {
	dsnWithSpecialChars := "host=myHost port=5432 user=user password='p@ss=w0rd!#$' dbname=db"
	expectedMasked := "host=myHost port=5432 user=user password=*** dbname=db"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithSpecialChars)
	assert.Equal(t, expectedMasked, maskedDsn)
}

func TestMaskSensitiveInfoFromDsn_PgxKeywordValue_QuotedPasswordWithEscapedQuote(t *testing.T) {
	dsnWithEscapedQuote := `host=myHost port=5432 user=user password='it\'s a secret' dbname=db`
	expectedMasked := "host=myHost port=5432 user=user password=*** dbname=db"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithEscapedQuote)
	assert.Equal(t, expectedMasked, maskedDsn)
}

func TestMaskSensitiveInfoFromDsn_PgxKeywordValue_QuotedIdpPassword(t *testing.T) {
	dsn := "host=myHost port=5432 user=user password='secret pass' idpPassword='idp secret' dbname=db"
	expectedMasked := "host=myHost port=5432 user=user password=*** idpPassword=*** dbname=db"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsn)
	assert.Equal(t, expectedMasked, maskedDsn)
}

func TestMaskSensitiveInfoFromDsn_MySQL_PasswordWithAtSign(t *testing.T) {
	dsnWithAtInPass := "someUser:p@ssword@tcp(mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:3306)/myDatabase"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithAtInPass)
	assert.True(t, strings.Contains(maskedDsn, "someUser:***@tcp("))
	assert.False(t, strings.Contains(maskedDsn, "p@ssword"))
}

func TestMaskSensitiveInfoFromDsn_MySQL_PasswordWithMultipleAtSigns(t *testing.T) {
	dsnWithMultiAt := "someUser:p@ss@word@tcp(mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:3306)/myDatabase"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithMultiAt)
	assert.True(t, strings.Contains(maskedDsn, "someUser:***@tcp("))
	assert.False(t, strings.Contains(maskedDsn, "p@ss@word"))
}

func TestMaskSensitiveInfoFromDsn_MySQL_PasswordWithSpecialChars(t *testing.T) {
	dsnWithSpecial := "someUser:pass!#$%^&*()@tcp(mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:3306)/myDatabase?foo=bar&blim=blam"
	maskedDsn := property_util.MaskSensitiveInfoFromDsn(dsnWithSpecial)
	assert.True(t, strings.Contains(maskedDsn, "someUser:***@tcp("))
	assert.False(t, strings.Contains(maskedDsn, "pass"))
}

// The two DSN forms without a network or an address are documented in the parser, and both used to
// keep the password in clear text in the error messages that quote the DSN.
func TestMaskSensitiveInfoFromDsn_MySQL_WithoutNetworkOrAddress(t *testing.T) {
	tests := []struct{ dsn, expected string }{
		{"someUser:somePassword@/myDatabase", "someUser:***@/myDatabase"},
		{"someUser:somePassword@tcp/myDatabase", "someUser:***@tcp/myDatabase"},
		{"someUser:somePassword@tcp(mydatabase:3306)/myDatabase", "someUser:***@tcp(mydatabase:3306)/myDatabase"},
		{"someUser:p@ss@word@/myDatabase", "someUser:***@/myDatabase"},
		{"@/myDatabase", "@/myDatabase"},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.expected, property_util.MaskSensitiveInfoFromDsn(tt.dsn))
	}
}

// The parser documents "host = pg.example.com dbname = mydb" as accepted, and libpq accepts spaces
// around the equals sign, so the keyword-value masking has to match those too.
func TestMaskSensitiveInfoFromDsn_PgxKeywordValue_SpacesAroundEquals(t *testing.T) {
	tests := []struct{ dsn, expected string }{
		{"host = h password = secret dbname = db", "host = h password=*** dbname = db"},
		{"host=h password = secret", "host=h password=***"},
		{"host=h password\t=\tsecret", "host=h password=***"},
		{"host=h password = 'my secret' dbname=db", "host=h password=*** dbname=db"},
		{"host = h dbname = db", "host = h dbname = db"},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.expected, property_util.MaskSensitiveInfoFromDsn(tt.dsn))
	}
}

// A URL DSN with an unescaped '/' in the password does not parse, and an unparsable DSN is the one
// an error message quotes back, so its credentials have to be masked by hand.
func TestMaskSensitiveInfoFromDsn_PgxUrl_Unparsable(t *testing.T) {
	tests := []struct{ dsn, expected string }{
		{"postgres://someUser:pa/ss@myHost:5432/myDb", "postgres://someUser:***@myHost:5432/myDb"},
		{"postgres://someUser:p@ss@word@myHost:5432/myDb", "postgres://someUser:***@myHost:5432/myDb"},
		{"postgres://someUser:secret@myHost/myDb", "postgres://someUser:***@myHost/myDb"},
		{"postgres://myHost/myDb", "postgres://myHost/myDb"},
	}

	for _, tt := range tests {
		assert.Equal(t, tt.expected, property_util.MaskSensitiveInfoFromDsn(tt.dsn))
	}
}

// A query string url.ParseQuery rejects - a malformed percent escape, or a ';' separator - used to
// come back unchanged from maskSensitiveQueryParams, sensitive parameter and all. The substitution
// now runs on the raw text, so those DSNs mask like any other and the rest of the query, order and
// encoding included, is left as the caller wrote it.
func TestMaskSensitiveInfoFromDsn_QueryParams_UnparsableQuery(t *testing.T) {
	tests := []struct {
		dsn      string
		expected string
	}{
		{"postgres://someUser:somePassword@myHost:5432/myDb?idpPassword=qp%zzSecret&sslmode=disable", "postgres://someUser:***@myHost:5432/myDb?idpPassword=***&sslmode=disable"},
		{"postgres://someUser:somePassword@myHost:5432/myDb?sslmode=disable;idpPassword=qp55Secret", "postgres://someUser:***@myHost:5432/myDb?sslmode=disable;idpPassword=***"},
		{"someUser:somePassword@tcp(myHost:3306)/myDatabase?foo=bar;idpPassword=myIdpPassword", "someUser:***@tcp(myHost:3306)/myDatabase?foo=bar;idpPassword=***"},
		{"postgres://someUser:somePassword@myHost:5432/myDb?myPassword=notSensitive&sslmode=disable", "postgres://someUser:***@myHost:5432/myDb?myPassword=notSensitive&sslmode=disable"},
		{"postgres://someUser:somePassword@myHost:5432/myDb?z=last%20value&idpPassword=qp55Secret&a=first", "postgres://someUser:***@myHost:5432/myDb?z=last%20value&idpPassword=***&a=first"},
	}
	for _, tt := range tests {
		assert.Equal(t, tt.expected, property_util.MaskSensitiveInfoFromDsn(tt.dsn))
	}
}
