package cypher

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestN152312PaginationRuntimeExpression(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, kind := range []string{"SKIP", "LIMIT"} {
			for _, tt := range []struct{ expr, code string }{
				{"-null", "TypeError"}, {"toInteger(ceil(null))", "TypeError"}, {"toInteger(-1.1)", "ArgumentError"}, {"toInteger(rand())-2", "ArgumentError"}, {"null", "SyntaxError"}, {"-2", "SyntaxError"}, {"1-2", "SyntaxError"}, {"1.5", "SyntaxError"},
			} {
				q := "MATCH (n) RETURN n " + kind + " " + tt.expr
				t.Run(kind+tt.expr, func(t *testing.T) {
					_, err := e.Execute(ctx, q, nil)
					requireErrorStatus(t, err, "Neo.ClientError.Statement."+tt.code, q)
					if tt.code != "SyntaxError" {
						_, err = e.Execute(ctx, "EXPLAIN "+q, nil)
						require.NoError(t, err, q)
					}
				})
			}
		}
	})
}
