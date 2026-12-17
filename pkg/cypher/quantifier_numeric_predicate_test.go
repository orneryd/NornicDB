package cypher

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestN152315QuantifierPredicate(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, tt := range []struct {
			fn, items, code string
			value           any
		}{
			{"single", "false,null", "TypeError", nil}, {"none", "'a',null", "TypeError", nil}, {"all", "null,'a'", "TypeError", nil}, {"any", "'a',null", "TypeError", nil}, {"single", "'a'", "SyntaxError", nil}, {"all", "false,true", "SyntaxError", nil}, {"single", "1,null", "", nil}, {"any", "2,'bad',null", "", true},
		} {
			q := "RETURN " + tt.fn + "(x IN [" + tt.items + "] WHERE x % 2 = 0) AS v"
			t.Run(tt.fn+tt.items, func(t *testing.T) {
				res, err := e.Execute(ctx, q, nil)
				if tt.code == "" {
					require.NoError(t, err)
					require.Equal(t, [][]any{{tt.value}}, res.Rows)
					return
				}
				requireErrorStatus(t, err, "Neo.ClientError.Statement."+tt.code, q)
				if tt.code == "TypeError" {
					_, err = e.Execute(ctx, "EXPLAIN "+q, nil)
					require.NoError(t, err)
				}
			})
		}
	})
}
