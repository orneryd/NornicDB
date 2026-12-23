package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestN152300RangeBoundaries(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, tt := range []struct {
			args string
			want []any
		}{
			{"-1,1,-123", []any{}},
			{"0,1,-2", []any{}},
			{"1,0,2", []any{}},
			{"0,2,-2", []any{}},
			{"2,0,2", []any{}},
			{"0,1,-1", []any{}},
			{"1,1,-2", []any{int64(1)}},
			{"0,1,2", []any{int64(0)}},
			{"1,-1,-1", []any{int64(1), int64(0), int64(-1)}},
		} {
			for _, q := range []string{"RETURN range(" + tt.args + ") AS xs", "UNWIND range(" + tt.args + ") AS i RETURN collect(i) AS xs"} {
				res, err := e.Execute(ctx, q, nil)
				require.NoError(t, err, q)
				require.Len(t, res.Rows, 1, q)
				require.EqualValues(t, tt.want, res.Rows[0][0], q)
			}
		}
	})
}
