package auth

import (
	"context"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// hidesAfterRead gives a node another label as soon as it has been read once.
type hidesAfterRead struct {
	*storage.NamespacedEngine
	reads int
}

func (h *hidesAfterRead) hide(node *storage.Node, err error) (*storage.Node, error) {
	if h.reads++; err != nil || h.reads > 1 {
		return node, err
	}
	hidden := storage.CopyNode(node)
	hidden.Labels = []string{"Secret"}
	hidden.EmbedMeta = map[string]any{"chunk_count": 1, "chunk_texts": []string{"secret text"}}
	return node, h.NamespacedEngine.UpdateNode(context.Background(), storage.NodeUpdateRequest{After: hidden, Policy: storage.StoredNodeImages})
}

func (h *hidesAfterRead) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return h.hide(h.NamespacedEngine.GetQueryNode(ctx, id))
}

func (h *hidesAfterRead) GetNodeWithoutEmbeddings(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return h.hide(h.NamespacedEngine.GetNodeWithoutEmbeddings(ctx, id))
}

// The metadata of an embedding holds texts of the node. A user with limited rights gets that
// of the image that was checked for them, and none of a node that they may not see.
func TestFineGrainedEmbeddingMetaIsOfTheCheckedNode(t *testing.T) {
	raw, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, raw.Close()) })
	policy, err := CompileFineGrainedPolicy(GraphFineGrainedActions(), FineGrainedCatalog{
		Definitions: []FineGrainedEntitlement{
			{ID: "see", Action: "graph.node.traverse", Scope: FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "vectors", Action: "graph.node.embedding.read", Scope: FineGrainedScope{Kind: FineGrainedNode, Types: []string{"Doc"}}},
			{ID: "properties", Action: "graph.node.property.read", Scope: FineGrainedScope{Kind: FineGrainedNode}},
		},
		Assignments: map[string][]string{"reader": {"see", "vectors", "properties"}, "blind": {"see", "properties"}},
	})
	require.NoError(t, err)
	view := func(role, database string) (storage.NodeEmbeddingMetaReader, storage.NodeID) {
		engine := storage.NewNamespacedEngine(raw, database)
		id, err := engine.CreateNode(t.Context(), &storage.Node{ID: "n", Labels: []string{"Doc"}, Properties: map[string]any{"content": "open"},
			ChunkEmbeddings: [][]float32{{1, 0}}, EmbedMeta: map[string]any{"chunk_count": 1, "chunk_texts": []string{"open text"}}})
		require.NoError(t, err)
		request := &FineGrainedRequest{Access: policy.ForRoles([]string{role}), DatabaseID: func(string) string { return "id" }}
		return request.Graph(&hidesAfterRead{NamespacedEngine: engine}, database).(storage.NodeEmbeddingMetaReader), id
	}
	reader, id := view("reader", "one")
	meta, err := reader.GetNodeEmbeddingMeta(t.Context(), id)
	require.NoError(t, err)
	require.NotContains(t, meta["chunk_texts"], "secret text")
	require.NotEmpty(t, meta, "the user may see the metadata of the node as it was read")
	_, err = reader.GetNodeEmbeddingMeta(t.Context(), id)
	require.ErrorIs(t, err, storage.ErrNotFound, "the node is hidden now")

	blind, id := view("blind", "two")
	meta, err = blind.GetNodeEmbeddingMeta(t.Context(), id)
	require.NoError(t, err)
	require.Empty(t, meta, "no right to read embeddings")
}
