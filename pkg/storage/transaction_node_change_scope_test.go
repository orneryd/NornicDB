package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCurrentNodeChangesSinceSnapshotRetainsPeerIDsOrRequiresScan(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	_, err := engine.CreateNode(ctx, &Node{ID: "scope:seed", Labels: []string{"Target"}, Properties: map[string]any{"key": 0}})
	require.NoError(t, err)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("scope"))
	_, err = tx.GetNode(ctx, "scope:seed")
	require.NoError(t, err)
	ids, complete, err := tx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, ids)
	_, err = engine.CreateNode(ctx, &Node{ID: "scope:other", Labels: []string{"Other"}, Properties: map[string]any{"key": 1}})
	require.NoError(t, err)
	ids, complete, err = tx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, ids, "another label did not change the target label")
	_, err = engine.CreateNode(ctx, &Node{ID: "scope:peer", Labels: []string{"Target"}, Properties: map[string]any{"key": 2}})
	require.NoError(t, err)
	ids, complete, err = tx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"scope:other", "scope:peer"}, ids)
	// The engine coarsens this same scope when it exceeds the cache budget.
	// A caller must return to the full scan instead of missing the peer.
	engine.durableCaches.mu.Lock()
	engine.durableCaches.advanceFloorLocked()
	engine.durableCaches.mu.Unlock()
	ids, complete, err = tx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.False(t, complete)
	require.Empty(t, ids)
}
