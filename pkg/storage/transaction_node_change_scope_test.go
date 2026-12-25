package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCurrentNodeChangesSinceSnapshotSurvivesCacheCoarsening(t *testing.T) {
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
	// Cache eviction must not discard the change identities that an open
	// transaction still needs for indexed repair.
	engine.durableCaches.mu.Lock()
	engine.durableCaches.advanceFloorLocked()
	engine.durableCaches.mu.Unlock()
	ids, complete, err = tx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.True(t, complete)
	require.ElementsMatch(t, []NodeID{"scope:other", "scope:peer"}, ids)
	// A genuinely unclassified physical mutation is different from bounded
	// cache eviction: its missing scope still requires a complete scan.
	engine.durableCaches.mu.Lock()
	engine.durableCaches.indexUncertainThrough = tx.badgerReadTs + 1
	engine.durableCaches.mu.Unlock()
	ids, complete, err = tx.CurrentNodeChangesSinceSnapshot(ctx, "Target")
	require.NoError(t, err)
	require.False(t, complete)
	require.Empty(t, ids)
}
