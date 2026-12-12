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
	pgxKeywordValueRegexp = regexp.MustCompile(`\b(` + strings.Join(keys, "|") + `)=('(?:[^'\\]|\\.)*'|[^\s]*)`)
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

	return maskSensitiveInfoFromUnknownDsn(dsn)
}

// unknownDsnCredentialsPattern matches the "user:password@" prefix of a connection string that no supported
// format recognizes.
//
// Where the password ends is unknown for such a string, so the match runs to the last '@' and takes
// everything between the first ':' and that '@' as the secret. These strings reach error messages and log
// lines, so masking too much is preferable to masking too little. The user group admits '@' because a
// MySQL user name may contain one, and (?s) is needed because a pasted password may contain a newline,
// which '.' would otherwise stop at.
var unknownDsnCredentialsPattern = regexp.MustCompile(`(?s)^([^:]*):.*@`)

func maskSensitiveInfoFromUnknownDsn(dsn string) string {
	// A secret may also arrive as a parameter rather than in a credentials prefix, which the prefix pattern
	// cannot reach, so both are masked.
	return maskSensitiveInfoFromPgxKeywordValue(
		unknownDsnCredentialsPattern.ReplaceAllString(dsn, `$1:***@`))
}

func maskSensitiveInfoFromPgxUrl(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return dsn
	}

	// Mask Username and Password
	if u.User != nil {
		if _, hasPassword := u.User.Password(); hasPassword {
			u.User = url.UserPassword(u.User.Username(), "***")
		}
	}

	// Mask Query params
	query := u.Query()
	for key := range SENSITIVE_PROPERTIES {
		if _, ok := query[key]; ok {
			query.Set(key, "***")
		}
	}
	u.RawQuery = query.Encode()

	// Url escapes '*' to '%2A'
	return strings.ReplaceAll(u.String(), "%2A%2A%2A", "***")
}

// mysqlCredentialsEnd returns the index of the '@' that ends the credentials of a MySQL DSN, or -1 when the
// DSN carries none.
//
// A user name and a password need no escaping, so either may hold every character the grammar uses as a
// delimiter. The database name settles that: it follows the last '/', so the credentials end at the last '@'
// before that slash. A DSN may also omit the database name, which leaves no slash to anchor on, and then the
// last '@' in the whole string is the best available answer.
//
// Where the choice is ambiguous this errs towards an earlier '@', so the result masks more of the string
// rather than less. That is the right way to be wrong in a masker: redacting part of a host is a worse error
// message, where leaving a password is a disclosed credential.
func mysqlCredentialsEnd(dsn string) int {
	slash := strings.LastIndexByte(dsn, '/')
	if slash < 0 {
		return strings.LastIndexByte(dsn, '@')
	}
	if at := strings.LastIndexByte(dsn[:slash], '@'); at >= 0 {
		return at
	}
	return strings.LastIndexByte(dsn, '@')
}

func maskSensitiveInfoFromMySQL(dsn string) string {
	// The credentials are located by position rather than by a pattern listing the network forms, because a
	// pattern that lists them masks only the forms it happens to know and leaves the rest in clear text.
	masked := dsn
	if at := mysqlCredentialsEnd(dsn); at > 0 {
		if colon := strings.IndexByte(dsn[:at], ':'); colon >= 0 {
			masked = dsn[:colon] + ":***" + dsn[at:]
		}
	}

	parts := strings.SplitN(masked, "?", 2)
	if len(parts) == 2 {
		base := parts[0]
		query := parts[1]
		values, err := url.ParseQuery(query)
		if err == nil {
			changed := false
			for key := range SENSITIVE_PROPERTIES {
				if _, ok := values[key]; ok {
					values.Set(key, "***")
					changed = true
				}
			}
			if changed {
				masked = base + "?" + values.Encode()
			}
		}
	}

	// Url excapes '*' to '%2A'
	return strings.ReplaceAll(masked, "%2A%2A%2A", "***")
}
