package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// A decorator may return an object that remains shared with its own cache.
type sharedEmbeddingNodeReader struct {
	Engine
	node *Node
}

func (s sharedEmbeddingNodeReader) GetNode(context.Context, NodeID) (*Node, error) {
	return s.node, nil
}

func TestEmbeddingInputOwnsCustomEngineProperties(t *testing.T) {
	for _, keys := range [][]string{nil, {"keep"}} {
		src := &Node{ID: "n", Properties: map[string]any{"keep": []string{"old"}, "other": true}}
		node, err := ReadNodeForEmbedding(t.Context(), sharedEmbeddingNodeReader{node: src}, src.ID, keys, nil)
		require.NoError(t, err)
		require.NotSame(t, node, src)
		node.Properties["keep"].([]string)[0] = "new"
		require.Equal(t, []string{"old"}, src.Properties["keep"])
		_, hasOther := node.Properties["other"]
		require.Equal(t, len(keys) == 0, hasOther)
	}
}

func TestEmbeddingCandidateScopesStorageRead(t *testing.T) {
	for _, tc := range []struct {
		name      string
		newEngine func(*testing.T) *BadgerEngine
	}{
		{"regular", newTestEngine},
		{"projected", newProjectedBodyCacheTestEngine},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := tc.newEngine(t)
			engine.SetEmbeddingsEnabled(true)
			src := &Node{ID: "test:embed", Labels: []string{"Document"}, Properties: map[string]any{"title": "keep", "unused": "omit"}}
			_, err := engine.CreateNode(t.Context(), src)
			require.NoError(t, err)
			candidate, err := FindEmbeddingCandidate(t.Context(), engine)
			require.NoError(t, err)
			require.NotNil(t, candidate)
			require.Equal(t, src.ID, candidate.ID)
			require.Empty(t, candidate.Properties)
			full, err := engine.FindNodeNeedingEmbedding(t.Context())
			require.NoError(t, err)
			require.Equal(t, src.Properties, full.Properties)
			claim, err := ReadNodeForEmbedding(t.Context(), engine, src.ID, nil, []string{"unused"})
			require.NoError(t, err)
			require.Equal(t, map[string]any{"title": "keep"}, claim.Properties)
			require.False(t, claim.EmbeddingRevision().isZero())
		})
	}
}

type embeddingFieldView struct {
	Engine
	allow func(*Node) bool
}

func (v embeddingFieldView) GetNode(ctx context.Context, id NodeID) (*Node, error) {
	node, err := v.Engine.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	if v.allow != nil && !v.allow(node) {
		return nil, ErrNotFound
	}
	delete(node.Properties, "internal")
	return node, nil
}

func TestEmbeddingInputPreservesDecoratorViewWhenBindingRevision(t *testing.T) {
	engine := newTestEngine(t)
	src := &Node{ID: "test:visible", Properties: map[string]any{"name": "visible", "internal": "private"}}
	_, err := engine.CreateNode(t.Context(), src)
	require.NoError(t, err)
	view := embeddingFieldView{Engine: engine}
	original, err := view.GetNode(t.Context(), src.ID)
	require.NoError(t, err)
	require.True(t, original.EmbeddingRevision().isZero(), "write-cache fixture must exercise revision binding")
	body, err := ReadNodeForEmbedding(t.Context(), view, src.ID, nil, nil)
	require.NoError(t, err)
	require.False(t, body.EmbeddingRevision().isZero())
	require.Equal(t, map[string]any{"name": "visible"}, body.Properties)
}

func TestEmbeddingInputRechecksDecoratorVisibilityAfterBinding(t *testing.T) {
	engine := newTestEngine(t)
	src := &Node{ID: "test:visible", Properties: map[string]any{"name": "visible"}}
	_, err := engine.CreateNode(t.Context(), src)
	require.NoError(t, err)
	reads := 0
	view := embeddingFieldView{Engine: engine, allow: func(*Node) bool {
		reads++
		return reads == 1
	}}
	body, err := ReadNodeForEmbedding(t.Context(), view, src.ID, []string{"name"}, nil)
	require.ErrorIs(t, err, ErrNotFound)
	require.Nil(t, body)
	require.Equal(t, 2, reads)
}
