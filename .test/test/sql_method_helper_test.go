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
	"testing"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/utils"
	"github.com/stretchr/testify/assert"
)

func TestOpenTransaction(t *testing.T) {
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "start transaction;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "START TRANSACTION"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "  bEgIn ; "))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " select 1; bEgIn ; "))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "START /* COMMENT */ TRANSACTION; SELECT 1;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "START/* COMMENT */TRANSACTION;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "START      /* COMMENT */    TRANSACTION;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "START   /*COMMENT*/TRANSACTION;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "/*COMMENT*/START   /*COMMENT*/TRANSACTION;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " /*COMMENT*/ START   /*COMMENT*/TRANSACTION;"))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " /*COMMENT*/ begin"))
	assert.Equal(t, false, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, "commit"))
	assert.Equal(t, false, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " select 1"))
	assert.Equal(t, false, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " INSERT INTO test_table VALUES (1) ; "))
	assert.Equal(t, false, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " set autocommit = 1 "))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " set autocommit = 0 "))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, " set   autocommit    =    0 "))
	assert.Equal(t, false, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT, ""))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_BEGIN, ""))
	assert.Equal(t, true, utils.DoesOpenTransaction(utils.CONN_BEGIN_TX, ""))
}

func TestCloseTransaction(t *testing.T) {
	assert.Equal(t, true, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT, "rollback;"))
	assert.Equal(t, true, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT, "commit;"))
	assert.Equal(t, true, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT, "end"))
	assert.Equal(t, true, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT, "abort;"))
	assert.Equal(t, false, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT, "select 1"))
	assert.Equal(t, true, utils.DoesCloseTransaction(utils.TX_COMMIT, ""))
	assert.Equal(t, true, utils.DoesCloseTransaction(utils.TX_ROLLBACK, ""))
}

func TestGetTransactionBoundaryFromMethodName(t *testing.T) {
	opens, closes := utils.GetTransactionBoundary(utils.CONN_BEGIN, nil)
	assert.True(t, opens)
	assert.False(t, closes)

	opens, closes = utils.GetTransactionBoundary(utils.CONN_BEGIN_TX, nil)
	assert.True(t, opens)
	assert.False(t, closes)

	opens, closes = utils.GetTransactionBoundary(utils.TX_COMMIT, nil)
	assert.False(t, opens)
	assert.True(t, closes)

	opens, closes = utils.GetTransactionBoundary(utils.TX_ROLLBACK, nil)
	assert.False(t, opens)
	assert.True(t, closes)

	// A transaction method decides the boundary on its own; its arguments are not parsed as SQL.
	opens, closes = utils.GetTransactionBoundary(utils.CONN_BEGIN, nil, "commit")
	assert.True(t, opens)
	assert.False(t, closes)
}

func TestGetTransactionBoundaryFromQuery(t *testing.T) {
	tests := []struct {
		name   string
		args   []any
		opens  bool
		closes bool
	}{
		{"opens", []any{"begin"}, true, false},
		{"closes", []any{"commit"}, false, true},
		{"opens and closes", []any{"begin; select 1; commit"}, true, true},
		{"neither", []any{"select 1"}, false, false},
		{"comment only", []any{"/* begin */ select 1"}, false, false},
		{"empty query", []any{""}, false, false},
		{"non-string argument", []any{42}, false, false},
		{"no arguments", nil, false, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			opens, closes := utils.GetTransactionBoundary(utils.CONN_QUERY_CONTEXT, nil, tt.args...)
			assert.Equal(t, tt.opens, opens)
			assert.Equal(t, tt.closes, closes)
		})
	}
}

func TestGetTransactionBoundaryUsesMatchingAnalysis(t *testing.T) {
	// The analysis disagrees with the query text, so a true result shows it was used instead of reparsing.
	analysis := &utils.SqlStatementAnalysis{Query: "select 1", OpensTransaction: true, ClosesTransaction: true}

	opens, closes := utils.GetTransactionBoundary(utils.CONN_QUERY_CONTEXT, analysis, "select 1")

	assert.True(t, opens)
	assert.True(t, closes)
}

func TestGetTransactionBoundaryIgnoresAnalysisOfAnotherQuery(t *testing.T) {
	analysis := &utils.SqlStatementAnalysis{Query: "begin", OpensTransaction: true}

	opens, closes := utils.GetTransactionBoundary(utils.CONN_QUERY_CONTEXT, analysis, "select 1")

	assert.False(t, opens)
	assert.False(t, closes)
}

func TestAnalyzeStatements(t *testing.T) {
	query := "begin; update t set a = 1; commit"

	analysis := utils.AnalyzeStatements(query, utils.GetSeparateSqlStatements(query))

	assert.Equal(t, query, analysis.Query)
	assert.True(t, analysis.OpensTransaction)
	assert.True(t, analysis.ClosesTransaction)
}

func TestGetSeparateSqlStatementsStripsComments(t *testing.T) {
	assert.Equal(t, []string{"select 1", "begin"}, utils.GetSeparateSqlStatements("  select 1 ; begin  "))
	assert.Equal(t, []string{"select 1", "begin"}, utils.GetSeparateSqlStatements("select /* a */ 1; /* b */ begin"))
	assert.Equal(t, []string{"select 1"}, utils.GetSeparateSqlStatements("select 1; /* only a comment */"))
}

func TestGetSeparateSqlStatementsKeepsSeparatorsInsideQuotesAndComments(t *testing.T) {
	assert.Equal(t, []string{"select 'a;b'"}, utils.GetSeparateSqlStatements("select 'a;b'"))
	assert.Equal(t, []string{`select "a;b"`}, utils.GetSeparateSqlStatements(`select "a;b"`))
	assert.Equal(t, []string{"select `a;b`"}, utils.GetSeparateSqlStatements("select `a;b`"))
	assert.Equal(t, []string{"select 'it''s; fine'"}, utils.GetSeparateSqlStatements("select 'it''s; fine'"))
	assert.Equal(t, []string{"select 'a\\';b'"}, utils.GetSeparateSqlStatements("select 'a\\';b'"))
	// A block comment is stripped, so the separator inside it never splits the query.
	assert.Equal(t, []string{"select 1"}, utils.GetSeparateSqlStatements("select 1 /* a; b */"))
	assert.Equal(t, []string{"select 1 -- a; b"}, utils.GetSeparateSqlStatements("select 1 -- a; b"))

	// Statements that really are separate still split.
	assert.Equal(t, []string{"begin", "update t set a = 1", "commit"},
		utils.GetSeparateSqlStatements("begin; update t set a = 1; commit"))
	assert.Equal(t, []string{"select 1", "select 'a;b'"},
		utils.GetSeparateSqlStatements("select 1; select 'a;b'"))
}

func TestGetSeparateSqlStatementsFollowsTheDialect(t *testing.T) {
	// MySQL needs whitespace after "--" before it starts a comment; PostgreSQL does not.
	assert.Equal(t, []string{"select 1--2", "commit"},
		utils.GetSeparateSqlStatementsForDialect("select 1--2; commit", utils.MySQLSqlDialect))
	assert.Equal(t, []string{"select 1--2; commit"},
		utils.GetSeparateSqlStatementsForDialect("select 1--2; commit", utils.PostgreSQLSqlDialect))

	// A backslash escapes the next character in MySQL and is an ordinary character in PostgreSQL.
	assert.Equal(t, []string{`INSERT INTO t VALUES ('C:\'); COMMIT`},
		utils.GetSeparateSqlStatementsForDialect(`INSERT INTO t VALUES ('C:\'); COMMIT`, utils.MySQLSqlDialect))
	assert.Equal(t, []string{`INSERT INTO t VALUES ('C:\')`, "COMMIT"},
		utils.GetSeparateSqlStatementsForDialect(`INSERT INTO t VALUES ('C:\'); COMMIT`, utils.PostgreSQLSqlDialect))

	// '#' starts a comment in MySQL and is an operator in PostgreSQL.
	assert.Equal(t, []string{"SELECT data #> '{a,b}' FROM t; COMMIT"},
		utils.GetSeparateSqlStatementsForDialect("SELECT data #> '{a,b}' FROM t; COMMIT", utils.MySQLSqlDialect))
	assert.Equal(t, []string{"SELECT data #> '{a,b}' FROM t", "COMMIT"},
		utils.GetSeparateSqlStatementsForDialect("SELECT data #> '{a,b}' FROM t; COMMIT", utils.PostgreSQLSqlDialect))

	// PostgreSQL nests block comments, so the whole query is a comment.
	assert.Empty(t,
		utils.GetSeparateSqlStatementsForDialect("/* a /* b */ ; COMMIT */", utils.PostgreSQLSqlDialect))

	// PostgreSQL dollar quoting.
	assert.Equal(t, []string{"SELECT $$ a ; b $$", "COMMIT"},
		utils.GetSeparateSqlStatementsForDialect("SELECT $$ a ; b $$; COMMIT", utils.PostgreSQLSqlDialect))

	// The whitespace collapse runs after the split, so the newline still ends the line comment and the
	// separator after it splits. Collapsing first would swallow the COMMIT.
	assert.Equal(t, []string{"select 1 -- note", "commit"},
		utils.GetSeparateSqlStatements("select 1 -- note\n; commit"))
	assert.True(t, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT, "select 1 -- note\n; commit"))
}

func TestTransactionBoundaryFollowsTheDialect(t *testing.T) {
	_, closesPg := utils.GetTransactionBoundaryForDialect(utils.PostgreSQLSqlDialect,
		utils.CONN_QUERY_CONTEXT, nil, `INSERT INTO t VALUES ('C:\'); COMMIT`)
	assert.True(t, closesPg)

	_, closesMy := utils.GetTransactionBoundaryForDialect(utils.MySQLSqlDialect,
		utils.CONN_QUERY_CONTEXT, nil, `INSERT INTO t VALUES ('C:\'); COMMIT`)
	assert.False(t, closesMy)

	opensPg, _ := utils.GetTransactionBoundaryForDialect(utils.PostgreSQLSqlDialect,
		utils.CONN_QUERY_CONTEXT, nil, "SELECT 5 # 3; BEGIN")
	assert.True(t, opensPg)

	opensMy, _ := utils.GetTransactionBoundaryForDialect(utils.MySQLSqlDialect,
		utils.CONN_QUERY_CONTEXT, nil, "SELECT 5 # 3; BEGIN")
	assert.False(t, opensMy)

	_, closesNested := utils.GetTransactionBoundaryForDialect(utils.PostgreSQLSqlDialect,
		utils.CONN_QUERY_CONTEXT, nil, "/* a /* b */ ; COMMIT */")
	assert.False(t, closesNested)
}

func TestTransactionBoundaryIgnoresSeparatorsInsideQuotesAndComments(t *testing.T) {
	// A COMMIT inside a string literal or a comment does not close a transaction.
	assert.False(t, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT,
		"INSERT INTO audit VALUES ('closed;commit')"))
	assert.False(t, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT,
		"select 1 /* note; commit */"))
	assert.False(t, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT,
		"select 1 -- note; commit"))
	assert.False(t, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT,
		"INSERT INTO audit VALUES ('opened;begin')"))

	// The keyword as a statement of its own still counts.
	assert.True(t, utils.DoesCloseTransaction(utils.CONN_QUERY_CONTEXT,
		"INSERT INTO audit VALUES ('closed;commit'); commit"))
	assert.True(t, utils.DoesOpenTransaction(utils.CONN_QUERY_CONTEXT,
		"select 'a;begin'; begin"))
}
