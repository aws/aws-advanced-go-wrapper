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

package utils

import (
	"regexp"
	"strings"
)

const SET_AUTOCOMMIT_0 = "set autocommit = 0"

var (
	whitespaceRegexp = regexp.MustCompile(`\s+`)
)

func DoesOpenTransaction(methodName string, methodArgs ...any) bool {
	opensTransaction, _ := GetTransactionBoundary(methodName, nil, methodArgs...)
	return opensTransaction
}

func DoesCloseTransaction(methodName string, methodArgs ...any) bool {
	_, closesTransaction := GetTransactionBoundary(methodName, nil, methodArgs...)
	return closesTransaction
}

type SqlStatementAnalysis struct {
	Query             string
	OpensTransaction  bool
	ClosesTransaction bool
}

func AnalyzeStatements(query string, statements []string) *SqlStatementAnalysis {
	return &SqlStatementAnalysis{
		Query:             query,
		OpensTransaction:  doesStatementStartTransaction(statements),
		ClosesTransaction: doesStatementCloseTransaction(statements),
	}
}

// GetTransactionBoundary reports whether a method call opens or closes a transaction.
func GetTransactionBoundary(
	methodName string,
	analyzed *SqlStatementAnalysis,
	methodArgs ...any) (opensTransaction bool, closesTransaction bool) {
	return GetTransactionBoundaryForDialect(defaultSqlDialect, methodName, analyzed, methodArgs...)
}

// GetTransactionBoundaryForDialect is GetTransactionBoundary with the lexical
// rules of a specific dialect.
func GetTransactionBoundaryForDialect(
	dialect SqlDialect,
	methodName string,
	analyzed *SqlStatementAnalysis,
	methodArgs ...any) (opensTransaction bool, closesTransaction bool) {
	opensTransaction = methodName == CONN_BEGIN_TX || methodName == CONN_BEGIN
	closesTransaction = methodName == TX_ROLLBACK || methodName == TX_COMMIT

	if opensTransaction || closesTransaction || len(methodArgs) == 0 {
		return
	}
	query, ok := methodArgs[0].(string)
	if !ok || len(query) == 0 {
		return
	}

	if analyzed == nil || analyzed.Query != query {
		analyzed = AnalyzeStatements(query, GetSeparateSqlStatementsForDialect(query, dialect))
	}
	return opensTransaction || analyzed.OpensTransaction, closesTransaction || analyzed.ClosesTransaction
}

// GetSeparateSqlStatements splits a query with the default dialect rules. Prefer
// GetSeparateSqlStatementsForDialect wherever the database is known.
func GetSeparateSqlStatements(query string) []string {
	return GetSeparateSqlStatementsForDialect(query, defaultSqlDialect)
}

// GetSeparateSqlStatementsForDialect splits a query using the lexical rules of
// the given dialect.
func GetSeparateSqlStatementsForDialect(query string, dialect SqlDialect) []string {
	statementList := parseMultiStatementQueries(query, dialect)
	if len(statementList) == 0 {
		return []string{}
	}

	var statements []string
	for _, statement := range statementList {
		stmt := stripSqlCommentsForDialect(statement, dialect)
		if stmt != "" {
			statements = append(statements, stmt)
		}
	}
	return statements
}

func DoesSetReadOnly(query string, dialectFunc func(string) (bool, bool)) (bool, bool) {
	return DoesSetReadOnlyForDialect(defaultSqlDialect, query, dialectFunc)
}

// DoesSetReadOnlyForDialect is DoesSetReadOnly with the lexical rules of a specific dialect.
func DoesSetReadOnlyForDialect(dialect SqlDialect, query string, dialectFunc func(string) (bool, bool)) (bool, bool) {
	statements := parseMultiStatementQueries(query, dialect)
	for _, statement := range statements {
		cleanStmt := stripSqlCommentsForDialect(statement, dialect)
		if cleanStmt == "" {
			continue
		}
		readOnly, found := dialectFunc(cleanStmt)
		if found {
			return readOnly, true
		}
	}
	return false, false
}

func parseMultiStatementQueries(query string, dialect SqlDialect) []string {
	if query == "" {
		return []string{}
	}

	statements := splitOnStatementSeparators(query, dialect)
	result := make([]string, 0, len(statements))
	for _, statement := range statements {
		// Collapse the runs of whitespace a statement may span, as before.
		statement = whitespaceRegexp.ReplaceAllString(statement, " ")
		statement = strings.TrimSpace(statement)
		if statement != "" {
			result = append(result, statement)
		}
	}
	return result
}

// SqlDialect carries the lexical rules that differ between the SQL dialects the
// wrapper supports. Everything else about statement splitting is shared.
type SqlDialect struct {
	// HashLineComment treats '#' as the start of a line comment (MySQL). PostgreSQL uses '#' as an
	// operator, including the jsonb path operators #> and #>>.
	HashLineComment bool
	// DashCommentNeedsSpace requires whitespace or a control character after "--" before it starts a
	// comment (MySQL). PostgreSQL starts a comment on "--" alone.
	DashCommentNeedsSpace bool
	// BackslashEscapes makes a backslash escape the next character inside a quoted string (MySQL).
	// In PostgreSQL a backslash inside a standard string is an ordinary character.
	BackslashEscapes bool
	// NestedBlockComments allows a block comment inside a block comment (PostgreSQL). MySQL ends the
	// first comment at the first "*/".
	NestedBlockComments bool
	// DollarQuoting recognises $$...$$ and $tag$...$tag$ strings (PostgreSQL).
	DollarQuoting bool
	// BacktickIdentifiers quotes identifiers with backticks (MySQL). PostgreSQL uses double quotes.
	BacktickIdentifiers bool
}

var (
	// MySQLSqlDialect is the rule set for MySQL and its forks.
	MySQLSqlDialect = SqlDialect{
		HashLineComment:       true,
		DashCommentNeedsSpace: true,
		BackslashEscapes:      true,
		BacktickIdentifiers:   true,
	}
	// PostgreSQLSqlDialect is the rule set for PostgreSQL and its forks.
	PostgreSQLSqlDialect = SqlDialect{
		NestedBlockComments: true,
		DollarQuoting:       true,
	}
	// defaultSqlDialect keeps the historical behaviour of the shared helpers for callers that do not
	// know which database they are talking to.
	defaultSqlDialect = MySQLSqlDialect
)

// splitOnStatementSeparators splits a query on the semicolons that separate
// statements. A semicolon inside a quoted string, a quoted identifier or a
// comment is part of that token, not a separator: `INSERT INTO t VALUES
// ('a;commit')` is one statement, and its text must not be read as a COMMIT.
func splitOnStatementSeparators(query string, dialect SqlDialect) []string {
	var statements []string
	var current strings.Builder
	var quote rune
	escaped := false
	lineComment := false
	blockDepth := 0
	runes := []rune(query)

	write := func(r rune) {
		current.WriteRune(r)
	}

	for i := 0; i < len(runes); i++ {
		c := runes[i]

		if lineComment {
			write(c)
			if c == '\n' {
				lineComment = false
			}
			continue
		}
		if blockDepth > 0 {
			write(c)
			if c == '*' && i+1 < len(runes) && runes[i+1] == '/' {
				write('/')
				i++
				blockDepth--
				continue
			}
			if dialect.NestedBlockComments && c == '/' && i+1 < len(runes) && runes[i+1] == '*' {
				write('*')
				i++
				blockDepth++
			}
			continue
		}
		if quote != 0 {
			write(c)
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				if dialect.BackslashEscapes {
					escaped = true
				}
			case quote:
				quote = 0
			}
			continue
		}

		switch c {
		case '\'', '"':
			quote = c
			write(c)
		case '`':
			write(c)
			if dialect.BacktickIdentifiers {
				quote = c
			}
		case '$':
			if dialect.DollarQuoting {
				if tag, ok := dollarQuoteTag(runes[i:]); ok {
					closing := tag
					for _, r := range tag {
						write(r)
					}
					i += len([]rune(tag)) - 1
					j := i + 1
					for ; j < len(runes); j++ {
						if runes[j] == '$' && strings.HasPrefix(string(runes[j:]), closing) {
							for _, r := range closing {
								write(r)
							}
							i = j + len([]rune(closing)) - 1
							break
						}
						write(runes[j])
					}
					if j >= len(runes) {
						i = len(runes) - 1
					}
					continue
				}
			}
			write(c)
		case '-':
			if i+1 < len(runes) && runes[i+1] == '-' {
				startsComment := true
				if dialect.DashCommentNeedsSpace && i+2 < len(runes) {
					next := runes[i+2]
					startsComment = next == ' ' || next == '\t' || next == '\n' || next == '\r' || next < ' '
				}
				if startsComment {
					write('-')
					write('-')
					i++
					lineComment = true
				} else {
					write(c)
				}
			} else {
				write(c)
			}
		case '#':
			write(c)
			if dialect.HashLineComment {
				lineComment = true
			}
		case '/':
			if i+1 < len(runes) && runes[i+1] == '*' {
				write('/')
				write('*')
				i++
				blockDepth = 1
			} else {
				write(c)
			}
		case ';':
			statements = append(statements, current.String())
			current.Reset()
		default:
			write(c)
		}
	}
	statements = append(statements, current.String())
	return statements
}

// dollarQuoteTag reports whether s starts a dollar-quoted string and returns the
// opening tag, for example "$$" or "$body$".
func dollarQuoteTag(s []rune) (string, bool) {
	if len(s) < 2 || s[0] != '$' {
		return "", false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if c == '$' {
			return string(s[:i+1]), true
		}
		isStart := c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isContinuation := isStart || (c >= '0' && c <= '9')
		if i == 1 && !isStart {
			return "", false
		}
		if i > 1 && !isContinuation {
			return "", false
		}
	}
	return "", false
}

// stripSqlCommentsForDialect removes line and block comments from a statement using the dialect's
// nesting and quoting rules, and collapses the whitespace the removal leaves behind.
func stripSqlCommentsForDialect(statement string, dialect SqlDialect) string {
	var out strings.Builder
	var quote rune
	escaped := false
	lineComment := false
	blockDepth := 0
	runes := []rune(statement)

	for i := 0; i < len(runes); i++ {
		c := runes[i]

		if lineComment {
			// Line comments are kept in the statement text, as they always have been; only block
			// comments are removed.
			out.WriteRune(c)
			if c == '\n' {
				lineComment = false
			}
			continue
		}
		if blockDepth > 0 {
			if c == '*' && i+1 < len(runes) && runes[i+1] == '/' {
				i++
				blockDepth--
				if blockDepth == 0 {
					out.WriteRune(' ')
				}
				continue
			}
			if dialect.NestedBlockComments && c == '/' && i+1 < len(runes) && runes[i+1] == '*' {
				i++
				blockDepth++
			}
			continue
		}
		if quote != 0 {
			out.WriteRune(c)
			if escaped {
				escaped = false
				continue
			}
			switch c {
			case '\\':
				if dialect.BackslashEscapes {
					escaped = true
				}
			case quote:
				quote = 0
			}
			continue
		}

		switch c {
		case '\'', '"':
			quote = c
			out.WriteRune(c)
		case '`':
			out.WriteRune(c)
			if dialect.BacktickIdentifiers {
				quote = c
			}
		case '-':
			if i+1 < len(runes) && runes[i+1] == '-' {
				startsComment := true
				if dialect.DashCommentNeedsSpace && i+2 < len(runes) {
					next := runes[i+2]
					startsComment = next == ' ' || next == '\t' || next == '\n' || next == '\r' || next < ' '
				}
				if startsComment {
					out.WriteString("--")
					i++
					lineComment = true
				} else {
					out.WriteRune(c)
				}
			} else {
				out.WriteRune(c)
			}
		case '#':
			out.WriteRune(c)
			if dialect.HashLineComment {
				lineComment = true
			}
		case '/':
			if i+1 < len(runes) && runes[i+1] == '*' {
				i++
				blockDepth = 1
			} else {
				out.WriteRune(c)
			}
		default:
			out.WriteRune(c)
		}
	}
	return whitespaceRegexp.ReplaceAllString(strings.TrimSpace(out.String()), " ")
}

func doesStatementStartTransaction(statements []string) bool {
	for _, statement := range statements {
		lowerStatement := strings.ToLower(statement)
		if strings.HasPrefix(lowerStatement, "begin") || strings.HasPrefix(lowerStatement, "start transaction") || lowerStatement == SET_AUTOCOMMIT_0 {
			return true
		}
	}
	return false
}

func doesStatementCloseTransaction(statements []string) bool {
	for _, statement := range statements {
		lowerStatement := strings.ToLower(statement)
		if strings.HasPrefix(lowerStatement, "commit") ||
			strings.HasPrefix(lowerStatement, "rollback") ||
			strings.HasPrefix(lowerStatement, "end") ||
			strings.HasPrefix(lowerStatement, "abort") {
			return true
		}
	}
	return false
}
