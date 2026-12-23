package cypher

import (
	"context"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-675 subcase: the projection validators walk each projection expression
// for every row. The expression-only parts of that validation (whether the
// item is a size() call, its static checks, and a trailing subscript's
// receiver form) are fixed by the projection text and must be computed once
// per clause instead of once per row. Row-dependent values and errors remain
// evaluated per row.
func TestN152_675ProjectionValidationReusesImmutableResults(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "n152_675"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	ctx := context.Background()

	for _, tc := range []struct {
		name       string
		query      string
		wantResult func(rows int64) [][]interface{}
	}{
		{
			name:  "with_projection",
			query: "UNWIND range(0, $n - 1) AS i WITH i, size('constant') AS s RETURN count(s) AS n",
			wantResult: func(rows int64) [][]interface{} {
				return [][]interface{}{{rows}}
			},
		},
		{
			name:  "aggregate_return_projection",
			query: "UNWIND range(0, $n - 1) AS i RETURN size('constant') AS s, count(*) AS c",
			wantResult: func(rows int64) [][]interface{} {
				return [][]interface{}{{int64(8), rows}}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			run := func(rows int64, check bool) {
				params := map[string]interface{}{"n": rows}
				result, err := exec.Execute(ctx, tc.query, params)
				if err != nil {
					panic(err)
				}
				if check {
					require.Equal(t, tc.wantResult(rows), result.Rows)
				}
			}
			// Warm the statement, expression programs and planning caches so
			// the measured allocations are the row work, not one-time setup.
			run(8, true)
			run(64, true)
			run(8, true)
			const smallRows, largeRows = int64(8), int64(64)
			allocations := func(rows int64) float64 {
				return testing.AllocsPerRun(5, func() { run(rows, false) })
			}
			small := allocations(smallRows)
			large := allocations(largeRows)
			perRow := (large - small) / float64(largeRows-smallRows)
			t.Logf("%s: %.0f allocations for %d rows, %.0f for %d rows, %.2f per additional row",
				tc.name, small, smallRows, large, largeRows, perRow)
			require.Less(t, perRow, 1.0,
				"projection validation must reuse immutable expression results instead of allocating per row")
		})
	}
}

// A projection expression carrying a long immutable argument remains cheap per
// row once its validation shape is compiled once.
func BenchmarkN152_675ProjectionValidation(b *testing.B) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "n152_675_bench"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	ctx := context.Background()
	long := strings.Repeat("z", 8000)
	const rows = 128
	params := map[string]interface{}{"n": int64(rows)}
	for _, tc := range []struct {
		name, expression string
	}{
		{"size_constant", "size('x') AS s"},
		{"size_8000_char_literal", "size('" + long + "') AS s"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			query := "UNWIND range(0, $n - 1) AS i WITH i, " + tc.expression + " RETURN count(s) AS n"
			result, err := exec.Execute(ctx, query, params)
			if err != nil {
				b.Fatal(err)
			}
			if len(result.Rows) != 1 || result.Rows[0][0] != int64(rows) {
				b.Fatalf("unexpected result %v", result.Rows)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := exec.Execute(ctx, query, params); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
