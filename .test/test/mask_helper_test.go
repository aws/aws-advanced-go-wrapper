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

	dsnWithNoPassWithIdpPassword := "postgres://@mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:5432/pgx_test?sslmode=disable&foo=bar&idpPassword=myIdpPassword"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoPassWithIdpPassword)
	assert.False(t, strings.Contains(maskedDsn, "myIdpPassword"))

	dsnWithNoSensitiveInfo := "postgres://@mydatabase.cluster-xyz.us-east-2.rds.amazonaws.com:5432/pgx_test?sslmode=disable&foo=bar"
	maskedDsn = property_util.MaskSensitiveInfoFromDsn(dsnWithNoSensitiveInfo)
	assert.Equal(t, len(dsnWithNoSensitiveInfo), len(maskedDsn))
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

// Every MySQL DSN form the parser accepts has to mask, because a form the parser reads and the masker does
// not is a password in clear text in a log line.
func TestMaskSensitiveInfoFromDsn_MySQL_EveryAcceptedForm(t *testing.T) {
	tests := []struct {
		name     string
		dsn      string
		expected string
	}{
		{"ipv6 network name", "user:topsecret@tcp6(db.example.com:3306)/mydb", "user:***@tcp6(db.example.com:3306)/mydb"},
		{"at sign in password", "user:top@secret@tcp(localhost:3306)/mydb", "user:***@tcp(localhost:3306)/mydb"},
		{"at sign in user", "us@er:topsecret@tcp(localhost:3306)/mydb", "us@er:***@tcp(localhost:3306)/mydb"},
		{"empty user", ":topsecret@tcp(localhost:3306)/mydb", ":***@tcp(localhost:3306)/mydb"},
		{"no database", "user:topsecret@tcp(localhost:3306)", "user:***@tcp(localhost:3306)"},
		{"slash in password without database", "user:top/secret@tcp(localhost:3306)", "user:***@tcp(localhost:3306)"},
		{"default network", "user:topsecret@/mydb", "user:***@/mydb"},
		{"network without address", "user:topsecret@tcp/mydb", "user:***@tcp/mydb"},
		{"custom network name", "user:topsecret@protocol(address)/mydb", "user:***@protocol(address)/mydb"},
		{"at sign in a parameter", "user:topsecret@tcp(h:3306)/mydb?idpUsername=a@b.com", "user:***@tcp(h:3306)/mydb?idpUsername=a@b.com"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			masked := property_util.MaskSensitiveInfoFromDsn(tt.dsn)
			assert.Equal(t, tt.expected, masked)
			assert.NotContains(t, masked, "topsecret")
			assert.NotContains(t, masked, "top/secret")
			assert.NotContains(t, masked, "top@secret")
		})
	}
}

// A connection string the parser does not recognize still reaches error messages, so it has to be masked
// even though where its password ends is unknown.
func TestMaskSensitiveInfoFromDsn_UnrecognizedFormat(t *testing.T) {
	// A secret can sit in a credentials prefix or in a parameter, and an unrecognized string reaches error
	// messages either way, so both are masked.
	assert.Equal(t, "jack:***@pg.example.com:5432/mydb",
		property_util.MaskSensitiveInfoFromDsn("jack:topsecret@pg.example.com:5432/mydb"))
	assert.Equal(t, "pg.example.com:5432/mydb?password=***",
		property_util.MaskSensitiveInfoFromDsn("pg.example.com:5432/mydb?password=topsecret"))
	assert.Equal(t, "pg.example.com:5432/mydb?idpPassword=***",
		property_util.MaskSensitiveInfoFromDsn("pg.example.com:5432/mydb?idpPassword=topsecret"))
	// A string carrying no credentials is left alone.
	assert.Equal(t, "pg.example.com:5432/mydb",
		property_util.MaskSensitiveInfoFromDsn("pg.example.com:5432/mydb"))
}
