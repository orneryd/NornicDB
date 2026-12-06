package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func seedExistsFirstPaths(t testing.TB, store storage.Engine, width, depth int) {
	t.Helper()
	ctx := t.Context()
	_, err := store.CreateNode(ctx, &storage.Node{ID: "root", Labels: []string{"FirstPathRoot"}})
	require.NoError(t, err)
	previous := []storage.NodeID{"root"}
	for level := 0; level < depth; level++ {
		next := make([]storage.NodeID, width)
		for i := range next {
			next[i] = storage.NodeID(fmt.Sprintf("level-%d-%d", level, i))
			_, err := store.CreateNode(ctx, &storage.Node{ID: next[i], Labels: []string{"FirstPathNode"}, Properties: map[string]interface{}{"k": int64(i)}})
			require.NoError(t, err)
			for _, parent := range previous {
				require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("%s-%s", parent, next[i])), Type: "R", StartNode: parent, EndNode: next[i]}))
			}
		}
		previous = next
	}
}

func TestExistsStopsAfterQualifiedVariableLengthPath(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ledger := newNOR406ReadLedger(t)
		store := storage.NewNamespacedEngine(ledger, "first-path")
		seedExistsFirstPaths(t, store, 4, 4)
		exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
		count, err := exec.Execute(t.Context(), "MATCH (r:FirstPathRoot) RETURN COUNT { MATCH (r)-[:R*4]->(n) }", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(256)}}, count.Rows)
		fullReads := ledger.snapshot().AdjacencyByType["R"]
		for _, test := range []struct {
			predicate string
			want      bool
		}{
			{"", true},
			{" WHERE n.k = 3", true},
			{" WHERE n.k = -1", false},
		} {
			ledger.reset()
			result, err := exec.Execute(t.Context(), "MATCH (r:FirstPathRoot) RETURN EXISTS { MATCH (r)-[:R*4]->(n)"+test.predicate+" }", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{test.want}}, result.Rows)
			if test.want {
				require.Less(t, ledger.snapshot().AdjacencyByType["R"], fullReads, "EXISTS should stop expanding after a qualifying path")
			}
		}
	})
}

func BenchmarkExistsFirstVariableLengthPath(b *testing.B) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "first-path-bench")
	seedExistsFirstPaths(b, store, 8, 4)
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, test := range []struct {
		name, predicate string
		want            bool
	}{
		{"present", "", true},
		{"filtered", " WHERE n.k = 7", true},
		{"absent", " WHERE n.k = -1", false},
	} {
		b.Run(test.name, func(b *testing.B) {
			query := "MATCH (r:FirstPathRoot) RETURN EXISTS { MATCH (r)-[:R*4]->(n)" + test.predicate + " }"
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				result, err := exec.Execute(b.Context(), query, nil)
				if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != test.want {
					b.Fatalf("unexpected result %v %v", result, err)
				}
			}
		})
	}
}
