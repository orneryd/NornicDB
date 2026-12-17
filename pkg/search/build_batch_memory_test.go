package search

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type wideBuildStream struct {
	storage.StreamingEngine
	beforeEOF func()
}

func (it *wideBuildStream) StreamNodes(_ context.Context, yield func(*storage.Node) error) error {
	// Reuse an immutable backing array so the test itself does not need a
	// large working set. Real storage scans decode one array per row.
	payload := make([]int64, 60000)
	for i := range 45 {
		node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("wide-%d", i)), Properties: map[string]any{"values": payload, "text": "needle"}}
		if i == 44 {
			node.ChunkEmbeddings = [][]float32{{1, 0, 0}}
		}
		if err := yield(node); err != nil {
			return err
		}
	}
	it.beforeEOF()
	return nil
}

type wideBuildIterator struct{ *wideBuildStream }

func (it *wideBuildIterator) IterateNodes(yield func(*storage.Node) bool) error {
	return it.StreamNodes(context.Background(), func(node *storage.Node) error {
		if !yield(node) {
			return context.Canceled
		}
		return nil
	})
}

func TestBuildIndexesBoundsWideNumericBatches(t *testing.T) {
	for _, path := range []string{"iterator", "stream"} {
		t.Run(path, func(t *testing.T) {
			stream, ok := storage.ResolveStreamingEngine(newNamespacedEngine(t))
			require.True(t, ok)
			it := &wideBuildStream{StreamingEngine: stream}
			var engine storage.Engine = it
			if path == "iterator" {
				engine = &wideBuildIterator{it}
			}
			svc := NewService(engine, 1024, nil)
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			it.beforeEOF = func() {
				require.Positive(t, svc.fulltext().Count(), "a scan over 20 MiB must flush before the final partial batch")
			}
			require.NoError(t, svc.BuildIndexes(t.Context()))
			require.Equal(t, 45, svc.fulltext().Count())
			require.Equal(t, 3, svc.vectorIndex.GetDimensions(), "an earlier batch without vectors must not settle dimensions")
			require.True(t, svc.vectorIndex.HasVector("wide-44"))
		})
	}
}
