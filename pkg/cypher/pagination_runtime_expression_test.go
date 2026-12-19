package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/apoc/registry"

	"github.com/stretchr/testify/require"
)

func TestN152312PaginationRuntimeExpression(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		e, ctx := newUnitExecutor(t)
		for _, kind := range []string{"SKIP", "LIMIT"} {
			for _, tt := range []struct{ expr, code string }{
				{"CASE WHEN rand() > 2 THEN 1 ELSE '$' END", "TypeError"},
				{"CASE WHEN rand() > 2 THEN 1 ELSE 'x' END", "TypeError"},
				{"CASE WHEN rand() > 2 THEN $x ELSE 'x' END", "TypeError"},
				{"CASE WHEN rand() > 2 THEN 1 ELSE 1.5 END", "ArgumentError"},
				{"nosuchfunction($x)", "SyntaxError"},
				{"sum($x)", "SyntaxError"},
				{"'$x'", "SyntaxError"},
				{"sum(1)", "SyntaxError"},
				{"count({a:1})", "SyntaxError"},
				{"$x + toInteger(ceil(null))", "TypeError"},
				{"$n", "TypeError"},
				{"$n+1", "TypeError"},
				{"ceil(null)", "SyntaxError"},
				{"[1][2]", "TypeError"},
				{"{}.k", "TypeError"},
				{"CASE WHEN true THEN -1 ELSE 0 END", "ArgumentError"},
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

func TestN152312PaginationSamplesOnce(t *testing.T) {
	forEachStatementParser(t, func(t *testing.T) {
		calls := 0
		handler, err := registry.Compile(func() int64 { calls++; return 1 }, registry.OpaqueReads)
		require.NoError(t, err)
		previous := PluginFunctionLookup
		t.Cleanup(func() { PluginFunctionLookup = previous })
		PluginFunctionLookup = func(name string) (*PluginFunctionHandler, bool) {
			if name == "plan.bound" {
				return handler, true
			}
			if previous != nil {
				return previous(name)
			}
			return nil, false
		}
		e, ctx := newUnitExecutor(t)
		for _, tc := range []struct {
			q    string
			want int
		}{
			{"EXPLAIN RETURN 1 LIMIT plan.bound()", 0},
			{"RETURN 1 LIMIT plan.bound()", 1},
			{"UNWIND [1,2,3] AS i RETURN i SKIP plan.bound() LIMIT plan.bound()", 2},
			{"MATCH (n) RETURN n LIMIT plan.bound()", 1},
			{"WITH 1 AS x LIMIT plan.bound() RETURN x", 1},
		} {
			t.Run(tc.q, func(t *testing.T) {
				calls = 0
				res, err := e.Execute(ctx, tc.q, nil)
				require.NoError(t, err)
				require.Equal(t, tc.want, calls)
				if tc.want == 2 {
					require.Equal(t, [][]any{{int64(2)}}, res.Rows)
				}
			})
		}
	})
}
