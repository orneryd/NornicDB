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
