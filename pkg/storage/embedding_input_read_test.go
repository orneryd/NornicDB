package storage

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestEmbeddingReadSelectsPropertiesFromOneRevision(t *testing.T) {
	for name, open := range map[string]func(*testing.T) *BadgerEngine{"ordinary": newSidecarTestBadger, "projected": newProjectedBodyCacheTestEngine} {
		t.Run(name, func(t *testing.T) {
			b := open(t)
			now := time.Now().UTC().Truncate(time.Millisecond)
			node := sidecarTestNode(t, b, "project", map[string]any{"title": "alpha", "id": "structured-id", "blob": strings.Repeat("p", 32<<10)}, now)
			payload := embeddingWriteback(t, b, node.ID, [][]float32{{1, 2, 3}}, map[string]any{"chunk_count": 1, "has_embedding": true}, now)
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(t.Context(), payload))
			engine := NewNamespacedEngine(b, "test")
			for _, selection := range []struct{ include, exclude []string }{
				{[]string{"id", "title", "blob"}, []string{"blob"}},
				{nil, []string{"blob"}},
			} {
				got, err := ReadNodeForEmbedding(t.Context(), engine, "project", selection.include, selection.exclude)
				require.NoError(t, err)
				require.Equal(t, NodeID("project"), got.ID)
				require.Equal(t, map[string]any{"id": "structured-id", "title": "alpha"}, got.Properties)
				require.Equal(t, true, got.EmbedMeta["has_embedding"])
				require.Empty(t, got.ChunkEmbeddings)
				require.False(t, got.EmbeddingRevision().isZero())
				got.Properties["title"] = "private"
			}
			whole, err := ReadNodeForEmbedding(t.Context(), engine, "project", nil, nil)
			require.NoError(t, err)
			require.Equal(t, "alpha", whole.Properties["title"])
			require.Len(t, whole.Properties["blob"], 32<<10)
			require.Equal(t, [][]float32{{1, 2, 3}}, whole.ChunkEmbeddings)
		})
	}
}

func TestWriteNoticesScopeIDsAndReportEmbeddingOutcomes(t *testing.T) {
	b := newSidecarTestBadger(t)
	e := NewNamespacedEngine(b, "test")
	var nodes []NodeWriteNotice
	var edges []EdgeID
	require.NoError(t, e.SubscribeEvents(EventHandlers{NodeWritten: func(n NodeWriteNotice) { nodes = append(nodes, n) }, EdgeWritten: func(id EdgeID) { edges = append(edges, id) }}))
	b.deliverNodeEvent(&Node{ID: "other:one"}, false, false)
	b.deliverNodeEvent(&Node{ID: "test:one"}, false, false)
	outcome := &Node{ID: "test:one"}
	outcome.SetEmbeddingAttempt(&EmbeddingAttempt{})
	b.deliverNodeEvent(outcome, true, false)
	b.dispatchEdgeCreated(&Edge{ID: "other:two"})
	b.dispatchEdgeCreated(&Edge{ID: "test:two"})
	b.dispatchEdgeUpdated(&Edge{ID: "test:two"})
	require.Equal(t, []NodeWriteNotice{{ID: "one"}, {ID: "one", EmbeddingOutcome: true}}, nodes)
	require.Equal(t, []EdgeID{"two", "two"}, edges)
}
