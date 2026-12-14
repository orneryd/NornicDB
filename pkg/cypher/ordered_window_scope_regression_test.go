package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestOrderedWithWindowFiltersItsOwnScope(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "scope-window"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
		for _, tc := range []struct {
			name, query string
			want        [][]interface{}
		}{
			{"ascending", "UNWIND [3,1,2] AS x WITH x ORDER BY x LIMIT 2 WHERE x > 1 RETURN x", [][]interface{}{{int64(2)}}},
			{"renamed", "UNWIND [3,1,2] AS x WITH x AS y ORDER BY y LIMIT 2 WHERE y > 1 RETURN y", [][]interface{}{{int64(2)}}},
			{"descending", "UNWIND [1,3,2] AS x WITH x ORDER BY x DESC LIMIT 2 WHERE x < 3 RETURN x", [][]interface{}{{int64(2)}}},
			{"skip", "UNWIND [3,1,2,4] AS x WITH x ORDER BY x SKIP 1 LIMIT 2 WHERE x = 3 RETURN x", [][]interface{}{{int64(3)}}},
			{"distinct", "UNWIND [3,1,2,3] AS x WITH DISTINCT x ORDER BY x LIMIT 2 WHERE x > 1 RETURN x", [][]interface{}{{int64(2)}}},
			{"aggregate", "UNWIND [3,1,2] AS x WITH x, count(*) AS c ORDER BY x LIMIT 2 WHERE x > 1 RETURN x,c", [][]interface{}{{int64(2), int64(1)}}},
			{"all_bindings_control", "UNWIND [3,1,2] AS x WITH * ORDER BY x LIMIT 2 WHERE x > 1 RETURN x", [][]interface{}{{int64(2)}}},
			{"already_ordered_control", "UNWIND [1,2,3] AS x WITH x ORDER BY x LIMIT 2 WHERE x > 1 RETURN x", [][]interface{}{{int64(2)}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r, err := exec.Execute(t.Context(), tc.query, nil)
				require.NoError(t, err, tc.query)
				require.Equal(t, tc.want, r.Rows, tc.query)
			})
		}
	})
}
