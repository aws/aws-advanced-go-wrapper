package test

import (
	"testing"

	"github.com/aws/aws-advanced-go-wrapper/awssql/v2/property_util"
	"github.com/stretchr/testify/assert"
)

func TestParseDsnMySqlPasswordSpecialChars(t *testing.T) {
	cases := []struct {
		name     string
		dsn      string
		password string
		host     string
	}{
		{"at only", "user:p@ss@tcp(localhost:3306)/mydb", "p@ss", "localhost"},
		{"at and slash", "user:p@ss/word@tcp(localhost:3306)/mydb", "p@ss/word", "localhost"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			props, err := property_util.ParseDsn(tc.dsn)
			assert.NoError(t, err)
			assert.Equal(t, tc.password, property_util.PASSWORD.Get(props))
			assert.Equal(t, tc.host, property_util.HOST.Get(props))
		})
	}
}
