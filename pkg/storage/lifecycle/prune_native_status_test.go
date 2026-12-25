package lifecycle

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestNativePruneReportsWorkAndAppliesChainCap(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true, EngineOptions: storage.EngineOptions{
		RetentionPolicy: storage.RetentionPolicy{MaxVersionsPerKey: 100},
	}}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	cfg := DefaultLifecycleConfig()
	cfg.Enabled = true
	cfg.MaxVersionsPerKey = 100
	cfg.MaxChainHardCap = 5
	manager := NewMVCCLifecycleManager(cfg, engine)
	engine.SetLifecycleController(manager)
	id := storage.NodeID("db:n")
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"v": 0}})
	require.NoError(t, err)
	for v := 1; v <= 20; v++ {
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
	}
	var logical []byte
	require.NoError(t, engine.IterateMVCCHeads(t.Context(), func(key []byte, _ storage.MVCCHead) error {
		logical = append([]byte(nil), key...)
		return nil
	}))
	require.NotEmpty(t, logical)
	protected, err := manager.RunPruneNow(context.Background(), storage.MVCCPruneOptions{MinRetentionAge: time.Hour})
	require.NoError(t, err)
	require.Zero(t, protected, "retention age remains stronger than the chain cap")
	deleted, err := manager.RunPruneNow(context.Background(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	require.Positive(t, deleted)
	versions := 0
	require.NoError(t, engine.IterateMVCCVersions(t.Context(), logical, func(storage.MVCCVersion, bool, int64) error {
		versions++
		return nil
	}))
	require.LessOrEqual(t, versions, 4, "five-chain cap includes the live head")
	status := manager.Status()
	last, ok := status["last_run"].(map[string]interface{})
	require.True(t, ok)
	require.Positive(t, last["keys_processed"])
	require.Positive(t, last["bytes_freed"])
	require.Positive(t, status["mvcc_pruned_bytes_total"])
	require.Positive(t, status["mvcc_prune_run_keys_scanned_total"])
	perNamespace, ok := status["per_namespace"].(map[string]map[string]int64)
	require.True(t, ok)
	require.Positive(t, perNamespace["db"]["pruned_bytes_total"])
}

func TestNativeChainCapDoesNotDiscardActiveReaderVersion(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true, EngineOptions: storage.EngineOptions{
		RetentionPolicy: storage.RetentionPolicy{MaxVersionsPerKey: 100},
	}}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	cfg := DefaultLifecycleConfig()
	cfg.Enabled = true
	cfg.MaxVersionsPerKey = 100
	cfg.MaxChainHardCap = 5
	manager := NewMVCCLifecycleManager(cfg, engine)
	engine.SetLifecycleController(manager)
	id := storage.NodeID("db:n")
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"v": 0}})
	require.NoError(t, err)
	for v := 1; v <= 4; v++ {
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
	}
	tx, err := engine.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, tx.SetNamespace("db"))
	for v := 5; v <= 10; v++ {
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
	}
	_, err = manager.RunPruneNow(t.Context(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	visible, err := tx.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.EqualValues(t, 4, visible.Properties["v"])
	var logical []byte
	require.NoError(t, engine.IterateMVCCHeads(t.Context(), func(key []byte, _ storage.MVCCHead) error {
		logical = append([]byte(nil), key...)
		return nil
	}))
	versions := func() int {
		count := 0
		require.NoError(t, engine.IterateMVCCVersions(t.Context(), logical, func(storage.MVCCVersion, bool, int64) error {
			count++
			return nil
		}))
		return count
	}
	require.Greater(t, versions(), 4, "the reader's version can extend the chain")
	require.NoError(t, tx.Rollback())
	_, err = manager.RunPruneNow(t.Context(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	require.LessOrEqual(t, versions(), 4)
}

func TestNativePrunePressureExpiresOldReader(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true, EngineOptions: storage.EngineOptions{
		RetentionPolicy: storage.RetentionPolicy{MaxVersionsPerKey: 100},
	}}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	cfg := DefaultLifecycleConfig()
	cfg.Enabled = true
	cfg.MaxVersionsPerKey = 2
	cfg.HighEnterBytes, cfg.HighExitBytes = 1, 0
	cfg.CriticalEnterBytes, cfg.CriticalExitBytes = 2, 1
	cfg.PressureEnterWindow, cfg.PressureExitWindow = 0, 0
	cfg.MaxSnapshotLifetime = time.Nanosecond
	manager := NewMVCCLifecycleManager(cfg, engine)
	engine.SetLifecycleController(manager)
	id := storage.NodeID("pressure:n")
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: id, Properties: map[string]any{"v": 0}})
	require.NoError(t, err)
	for v := 1; v <= 4; v++ {
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
	}
	tx, err := engine.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, tx.SetNamespace("pressure"))
	for v := 5; v <= 10; v++ {
		require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
	}
	_, err = manager.RunPruneNow(t.Context(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	require.Equal(t, storage.PressureCritical, manager.Status()["pressure_band"])
	_, err = tx.GetNode(t.Context(), id)
	require.ErrorIs(t, err, storage.ErrMVCCSnapshotHardExpired)
}
