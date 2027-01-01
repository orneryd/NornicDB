package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestTraversalEndpointMemoDropsImagesWhenGraphChanges(t *testing.T) {
	store := newTestMemoryEngine(t).BadgerEngine
	node := &storage.Node{ID: "test:target", Properties: map[string]any{"name": "before"}}
	_, err := store.CreateNode(t.Context(), node)
	require.NoError(t, err)
	revision, available, err := storage.ReadGraphMutationVersion(store)
	require.NoError(t, err)
	require.True(t, available)

	memo := traversalEndpointMemo{store: store, revision: revision, left: 1 << 20, nodes: make(map[storage.NodeID]*storage.Node)}
	memo.keep(node.ID, node)
	require.Same(t, node, memo.get(t.Context(), node.ID))

	err = store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: node.ID, Properties: map[string]any{"name": "after"}}})
	require.NoError(t, err)
	require.Nil(t, memo.get(t.Context(), node.ID))
	require.Empty(t, memo.nodes)
	require.Zero(t, memo.left)
}
