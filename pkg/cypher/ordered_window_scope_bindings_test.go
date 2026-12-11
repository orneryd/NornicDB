package cypher

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestOrderedWithWindowKeepsNonKeyBindings(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "scope-bindings"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
		for _, tc := range []struct {
			name, query string
			columns     []string
			want        [][]interface{}
		}{
			{"non_key_filter", "UNWIND [{k:3,tag:'c'},{k:1,tag:'a'},{k:2,tag:'b'}] AS r WITH r.k AS k,r.tag AS tag ORDER BY k LIMIT 2 WHERE tag='b' RETURN k,tag", []string{"k", "tag"}, [][]interface{}{{int64(2), "b"}}},
			{"incoming_scope_filter", "UNWIND [{k:3,tag:'c'},{k:1,tag:'a'},{k:2,tag:'b'}] AS r WITH r.k AS k ORDER BY k LIMIT 2 WHERE r.tag='b' RETURN k", []string{"k"}, [][]interface{}{{int64(2)}}},
			{"stable_tied_scopes", "UNWIND [{k:2,tag:'c'},{k:1,tag:'a'},{k:1,tag:'b'}] AS r WITH r.k AS k,r.tag AS tag ORDER BY k LIMIT 2 WHERE tag='b' RETURN k,tag", []string{"k", "tag"}, [][]interface{}{{int64(1), "b"}}},
			{"multiple_order_terms", "UNWIND [{k:1,tag:'a'},{k:0,tag:'x'},{k:1,tag:'b'}] AS r WITH r.k AS k,r.tag AS tag ORDER BY k,tag DESC SKIP 1 LIMIT 1 WHERE tag='b' RETURN k,tag", []string{"k", "tag"}, [][]interface{}{{int64(1), "b"}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r, err := exec.Execute(t.Context(), tc.query, nil)
				require.NoError(t, err, tc.query)
				require.Equal(t, tc.columns, r.Columns)
				require.Equal(t, tc.want, r.Rows, tc.query)
			})
		}
	})
}
