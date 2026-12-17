package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestN152312PaginationRuntimeExpression(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, kind := range []string{"SKIP", "LIMIT"} {
			for _, tt := range []struct{ expr, code string }{
				{"sum($x)", "SyntaxError"},
				{"'$x'", "SyntaxError"},
				{"sum(1)", "SyntaxError"},
				{"count({a:1})", "SyntaxError"},
				{"$x + toInteger(ceil(null))", "TypeError"},
				{"$n", "TypeError"},
				{"$n+1", "TypeError"},
				{"ceil(null)", "SyntaxError"},
				{"-null", "TypeError"},
				{"toInteger(ceil(null))", "TypeError"},
				{"toInteger(-1.1)", "ArgumentError"},
				{"toInteger(rand())-2", "ArgumentError"},
				{"null", "SyntaxError"},
				{"-2", "SyntaxError"},
				{"1-2", "SyntaxError"},
				{"1.5", "SyntaxError"},
			} {
				q := "MATCH (n) RETURN n " + kind + " " + tt.expr
				t.Run(kind+tt.expr, func(t *testing.T) {
					params := map[string]any{"x": int64(1), "n": nil}
					_, err := e.Execute(ctx, q, params)
					requireErrorStatus(t, err, "Neo.ClientError.Statement."+tt.code, q)
					_, err = e.Execute(ctx, "EXPLAIN "+q, params)
					if tt.code != "SyntaxError" {
						require.NoError(t, err, q)
					} else {
						requireErrorStatus(t, err, "Neo.ClientError.Statement.SyntaxError", q)
					}
				})
			}
		}
	})
}
