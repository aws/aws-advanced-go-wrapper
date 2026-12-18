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

package property_util

import (
	"net/url"
	"regexp"
	"strings"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
)

var SENSITIVE_PROPERTIES = map[string]struct{}{
	PASSWORD.Name:     {},
	IDP_PASSWORD.Name: {},
}

var pgxKeywordValueRegexp *regexp.Regexp

func init() {
	var keys []string
	for k := range SENSITIVE_PROPERTIES {
		keys = append(keys, regexp.QuoteMeta(k))
	}
	pgxKeywordValueRegexp = regexp.MustCompile(`\b(` + strings.Join(keys, "|") + `)\s*=\s*('(?:[^'\\]|\\.)*'|[^\s]*)`)
}

func maskSensitiveInfoFromPgxKeywordValue(dsn string) string {
	return pgxKeywordValueRegexp.ReplaceAllString(dsn, `$1=***`)
}

func MaskProperties(props *utils.RWMap[string, string]) map[string]string {
	maskedProps := props.GetAllEntries()

	for key, property := range maskedProps {
		if _, exists := SENSITIVE_PROPERTIES[key]; exists {
			maskedProps[key] = "***"
		} else {
			maskedProps[key] = property
		}
	}

	return maskedProps
}

func MaskSensitiveInfoFromDsn(dsn string) string {
	if isDsnPgxUrl(dsn) {
		return maskSensitiveInfoFromPgxUrl(dsn)
	}

	if isDsnMySql(dsn) {
		return maskSensitiveInfoFromMySQL(dsn)
	}

	if isDsnPgxKeyValueString(dsn) {
		return maskSensitiveInfoFromPgxKeywordValue(dsn)
	}

	return dsn
}

// A URL DSN whose password carries an unescaped '@' or '/' does not parse the way it reads: url.Parse
// ends the userinfo at the first '@' and treats the rest of the password as the host, and that is
// exactly the DSN an error message quotes back at the user. Mask the credentials by hand instead,
// with the password running to the last '@' before the query string.
var pgxUrlUserInfoRegexp = regexp.MustCompile(`^([a-zA-Z][a-zA-Z0-9+.\-]*://)([^:@/?]*):([^?]*)@`)

func maskSensitiveInfoFromPgxUrl(dsn string) string {
	// Mask the credentials by hand rather than through url.Parse: a password holding an unescaped
	// '@' or '/' makes the parser read part of the password as the host, which both under-masks the
	// password and rewrites the address in the message.
	masked := pgxUrlUserInfoRegexp.ReplaceAllString(dsn, `$1$2:***@`)
	masked = maskSensitiveQueryParams(masked)

	// Url escapes '*' to '%2A'
	return strings.ReplaceAll(masked, "%2A%2A%2A", "***")
}

// maskSensitiveQueryParams masks the values of the sensitive parameters in the query string and
// leaves everything else alone. It works on the raw string because a DSN whose credentials do not
// parse cannot be handed to url.Parse either.
func maskSensitiveQueryParams(dsn string) string {
	parts := strings.SplitN(dsn, "?", 2)
	if len(parts) != 2 {
		return dsn
	}
	values, err := url.ParseQuery(parts[1])
	if err != nil {
		return dsn
	}
	changed := false
	for key := range SENSITIVE_PROPERTIES {
		if _, ok := values[key]; ok {
			values.Set(key, "***")
			changed = true
		}
	}
	if !changed {
		return dsn
	}
	return parts[0] + "?" + values.Encode()
}

var mysqlDsnRegexp = regexp.MustCompile(`^([^:@]+):(.*)@((?:tcp|udp|unix)?\()`)

func maskSensitiveInfoFromMySQL(dsn string) string {
	// The regexp above only recognises the forms that carry a network and an address, so mask from
	// the same credential boundary the parser uses and keep the regexp as the fallback for DSNs the
	// parser rejects. Without this, a DSN such as user:password@/mydb or user:password@tcp/mydb kept
	// its password in clear text in the error messages that quote the DSN.
	masked := mysqlDsnRegexp.ReplaceAllString(dsn, `$1:***@$3`)
	if user, password, rest, ok := splitMySqlCredentials(dsn); ok && password != "" {
		masked = user + ":***@" + rest
	}

	masked = maskSensitiveQueryParams(masked)

	// Url excapes '*' to '%2A'
	return strings.ReplaceAll(masked, "%2A%2A%2A", "***")
}
