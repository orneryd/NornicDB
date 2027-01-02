package cypher

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Reproduce the previous fallback on precisely the same links, storage,
// parser and executor. Both arms invalidate plan results between queries.
type endpointCountBenchStore struct {
	*storage.NamespacedEngine
	forceTraversal bool
}

func (s *endpointCountBenchStore) ReadCountStore(ctx context.Context, request storage.CountStoreReadRequest) (storage.CountStoreRead, error) {
	result, err := s.NamespacedEngine.ReadCountStore(ctx, request)
	if s.forceTraversal {
		result.DescribesRows = false
	}
	return result, err
}

func BenchmarkSparseEdgeEndpointCount(b *testing.B) {
	base, err := testfixture.TrackResult[*storage.BadgerEngine](b, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(b, err)
	b.Cleanup(func() { _ = base.Close() })
	store := &endpointCountBenchStore{NamespacedEngine: storage.NewNamespacedEngine(base, "links")}
	for _, id := range []storage.NodeID{"x", "y"} {
		_, err = store.CreateNode(b.Context(), &storage.Node{ID: id, Labels: []string{"Thing"}})
		require.NoError(b, err)
	}
	const n = 10000
	for i := 0; i < n; i += 1000 {
		edges := make([]*storage.Edge, 1000)
		for j := range edges {
			edges[j] = &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("a%d", i+j)), StartNode: "x", EndNode: "y", Type: "A"}
		}
		require.NoError(b, store.BulkCreateEdges(b.Context(), edges))
	}
	require.NoError(b, store.CreateEdge(b.Context(), &storage.Edge{ID: "link", StartNode: storage.EdgeEndpointID("a1"), EndNode: storage.EdgeEndpointID("a2"), Type: "A"}))
	for _, name := range []string{"traversal", "counter"} {
		b.Run(name, func(b *testing.B) {
			store.forceTraversal = name == "traversal"
			exec := NewStorageExecutor(store)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				base.InvalidateEdgeTypeCache()
				query := fmt.Sprintf("MATCH ()-[r:A]->() RETURN count(r) AS c%d", i)
				result, err := exec.Execute(b.Context(), query, nil)
				if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(n) {
					b.Fatalf("count=%v, error=%v", result, err)
				}
			}
		})
	}
}
