package storage

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBadgerEngine_RebuildMVCCHeads_NonCancellableContext(t *testing.T) {
	engine := newRebuildHeadsFixture(t, 100)

	_, err := engine.CreateNode(t.Context(), &Node{ID: "test:nx", Labels: []string{"Doc"}, Properties: map[string]any{"v": 1}})
	require.NoError(t, err)
	require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:nx", Labels: []string{"Doc"}, Properties: map[string]any{"v": 2}}}))

	// A caller-owned non-cancellable context permits the full rebuild.
	require.NoError(t, engine.RebuildMVCCHeads(context.Background()))
	_, err = engine.GetNodeCurrentHead(context.Background(), "test:nx")
	require.NoError(t, err)

	// Also keep a direct context path active for the same test flow.
	require.NoError(t, engine.RebuildMVCCHeads(context.Background()))
}
