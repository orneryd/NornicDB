package cypher

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestReturnDistinctScopeReuse(t *testing.T) {
	values := []interface{}{nil, int64(1), float64(1), int64(2), nil, []interface{}{int64(1)}, []interface{}{float64(1)}, map[string]interface{}{"k": int64(1)}, map[string]interface{}{"k": float64(1)}}
	tests := []struct{ query, expected string }{
		{"UNWIND $values AS x RETURN DISTINCT x", "[[null],[1],[2],[[1]],[{\"k\":1}]]"},
		{"UNWIND $values AS x RETURN DISTINCT x SKIP 1 LIMIT 3", "[[1],[2],[[1]]]"},
		{"UNWIND [3,1,1,2,null] AS x RETURN DISTINCT x ORDER BY x", "[[1],[2],[3],[null]]"},
		{"UNWIND [3,1,1,2,null] AS x RETURN DISTINCT x AS value ORDER BY value DESC", "[[null],[3],[2],[1]]"},
		{"UNWIND [] AS x RETURN DISTINCT x", "[]"},
		{"UNWIND [1,1,2] AS x RETURN DISTINCT x, x+1 AS y", "[[1,2],[2,3]]"},
	}
	for _, tt := range tests {
		t.Run(tt.query, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "distinct-scope"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
			result, err := exec.Execute(context.Background(), tt.query, map[string]interface{}{"values": values})
			require.NoError(t, err)
			actual, err := json.Marshal(result.Rows)
			require.NoError(t, err)
			require.JSONEq(t, tt.expected, string(actual))
		})
	}
}

func BenchmarkReturnDistinctScopeReuse(b *testing.B) {
	for _, size := range []int{1000, 10000} {
		for _, unique := range []int{8, size} {
			b.Run(fmt.Sprintf("rows=%d/unique=%d", size, unique), func(b *testing.B) {
				exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "distinct"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
				values := make([]interface{}, size)
				for i := range values {
					values[i] = int64(i % unique)
				}
				params := map[string]interface{}{"values": values}
				ctx := context.Background()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					rs, err := exec.Execute(ctx, "UNWIND $values AS x RETURN DISTINCT x", params)
					if err != nil || len(rs.Rows) != unique {
						b.Fatalf("wrong distinct cardinality %v %v", rs, err)
					}
				}
			})
		}
	}
}
