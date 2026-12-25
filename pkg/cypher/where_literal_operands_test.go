package cypher

import (
	"github.com/stretchr/testify/require"
	"testing"
)

func TestN152309WhereLiteralOperands(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		_, err := e.Execute(ctx, "CREATE (:C)-[:S]->({x:42})", nil)
		require.NoError(t, err)
		for _, prefix := range []string{"MATCH (n)<-[r:S]-(m:C) WHERE ", "WITH 1 AS x WHERE "} {
			for _, tt := range []struct {
				pred string
				rows int
			}{
				{"false IN [1,2,'a',null]", 0}, {"true IN [1,2,'a',null]", 0}, {"null IN [1,2,'a',null]", 0}, {"FaLsE IN [false]", 1}, {"true IN [true]", 1}, {"null IN [null]", 0},
			} {
				q := prefix + tt.pred + " RETURN 1 AS v"
				res, err := e.Execute(ctx, q, nil)
				require.NoError(t, err, q)
				require.Len(t, res.Rows, tt.rows, q)
			}
			_, err := e.Execute(ctx, prefix+"missing IN [1,2] RETURN 1", nil)
			require.ErrorContains(t, err, "missing")
		}
	})
}
