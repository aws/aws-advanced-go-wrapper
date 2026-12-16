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
	sqlCommentRegexp = regexp.MustCompile(`\s*/\*(.*?)\*/\s*`)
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
		analyzed = AnalyzeStatements(query, GetSeparateSqlStatements(query))
	}
	return opensTransaction || analyzed.OpensTransaction, closesTransaction || analyzed.ClosesTransaction
}

func GetSeparateSqlStatements(query string) []string {
	statementList := parseMultiStatementQueries(query)
	if len(statementList) == 0 {
		return []string{}
	}

	var statements []string
	for _, statement := range statementList {
		stmt := stripSqlComments(statement)
		if stmt != "" {
			statements = append(statements, stmt)
		}
	}
	return statements
}

func stripSqlComments(statement string) string {
	if !strings.Contains(statement, "/*") {
		return strings.TrimSpace(statement)
	}
	return strings.TrimSpace(sqlCommentRegexp.ReplaceAllString(statement, " "))
}

func DoesSetReadOnly(query string, dialectFunc func(string) (bool, bool)) (bool, bool) {
	statements := parseMultiStatementQueries(query)
	for _, statement := range statements {
		cleanStmt := stripSqlComments(statement)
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

func parseMultiStatementQueries(query string) []string {
	if query == "" {
		return []string{}
	}

	statements := splitOnStatementSeparators(query)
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

// splitOnStatementSeparators splits a query on the semicolons that separate
// statements. A semicolon inside a quoted string, a quoted identifier or a
// comment is part of that token, not a separator: `INSERT INTO t VALUES
// ('a;commit')` is one statement, and its text must not be read as a COMMIT.
func splitOnStatementSeparators(query string) []string {
	var statements []string
	var current strings.Builder
	var quote rune
	escaped := false
	lineComment := false
	blockComment := false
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
		if blockComment {
			write(c)
			if c == '*' && i+1 < len(runes) && runes[i+1] == '/' {
				write('/')
				i++
				blockComment = false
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
				escaped = true
			case quote:
				quote = 0
			}
			continue
		}

		switch c {
		case '\'', '"', '`':
			quote = c
			write(c)
		case '-':
			if i+1 < len(runes) && runes[i+1] == '-' {
				write('-')
				write('-')
				i++
				lineComment = true
			} else {
				write(c)
			}
		case '#':
			write(c)
			lineComment = true
		case '/':
			if i+1 < len(runes) && runes[i+1] == '*' {
				write('/')
				write('*')
				i++
				blockComment = true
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
