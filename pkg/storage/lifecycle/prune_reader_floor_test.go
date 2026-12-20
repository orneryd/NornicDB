package lifecycle

// Written by the prune-lockup lane (Claude Opus 5.5), 9 November 2026.
//
// One open transaction must not stop pruning everywhere. Before this fix the
// engine's prune skipped its whole cycle while any snapshot reader was
// registered, so a busy server never pruned and built a backlog. The reader
// now only protects what it can see: its own database's versions from the one
// visible at its snapshot onward. Regression of 7b14b9133 (fix for GitHub
// #732); no NOR issue, recorded on NOR-405.

import (
	"bytes"
	"context"
	"testing"
	"time"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

func activeMVCCPressureBand(t *testing.T, registry *prometheus.Registry) string {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "nornicdb_mvcc_pressure_band" {
			continue
		}
		for _, metric := range family.Metric {
			if metric.GetGauge().GetValue() != 1 {
				continue
			}
			for _, label := range metric.GetLabel() {
				if label.GetName() == "band" {
					return label.GetValue()
				}
			}
		}
	}
	return ""
}

func TestManagerPrunesPastLongLivedReader(t *testing.T) {
	engine, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true, EngineOptions: storage.EngineOptions{
		RetentionPolicy: storage.RetentionPolicy{MaxVersionsPerKey: 100},
	}}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	config := DefaultLifecycleConfig()
	config.Enabled = true
	config.MaxVersionsPerKey = 2
	config.HighEnterBytes, config.HighExitBytes = 1, 0
	config.PressureEnterWindow, config.PressureExitWindow = 0, 0
	manager := NewMVCCLifecycleManager(config, engine)
	engine.SetLifecycleController(manager)
	registry := prometheus.NewRegistry()
	engine.AttachMetrics(observability.NewStorageMetrics(registry, false, nil), observability.NewMVCCMetrics(registry, false, engine))

	update := func(id storage.NodeID, from, to int) {
		for v := from; v <= to; v++ {
			require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: &storage.Node{ID: id, Properties: map[string]any{"v": v}}}))
		}
	}
	held := storage.NodeID("dba:n")
	other := storage.NodeID("dbb:n")
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: held, Properties: map[string]any{"v": 0}})
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &storage.Node{ID: other, Properties: map[string]any{"v": 0}})
	require.NoError(t, err)
	update(held, 1, 4)
	head4, err := engine.GetNodeCurrentHead(context.Background(), held)
	require.NoError(t, err)

	// A long-lived transaction in dba sees v=4.
	tx, err := engine.BeginTransaction(context.Background(), storage.OrdinaryBegin)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	require.NoError(t, tx.SetNamespace("dba"))
	update(held, 5, 10)
	update(other, 1, 10)

	// Node heads are listed in numeric-ID order: dba:n was created first.
	var logical [][]byte
	require.NoError(t, engine.IterateMVCCHeads(context.Background(), func(key []byte, _ storage.MVCCHead) error {
		if key[0] == 0x0c {
			logical = append(logical, bytes.Clone(key))
		}
		return nil
	}))
	require.Len(t, logical, 2)
	versions := func(key []byte) int {
		count := 0
		require.NoError(t, engine.IterateMVCCVersions(context.Background(), key, func(storage.MVCCVersion, bool, int64) error {
			count++
			return nil
		}))
		return count
	}
	require.Equal(t, 10, versions(logical[0]))
	require.Equal(t, 10, versions(logical[1]))

	deleted, err := manager.RunPruneNow(context.Background(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	// dbb has no reader: retention alone applies (2 kept of 10).
	require.Equal(t, 2, versions(logical[1]), "pruning runs in a database without readers")
	// dba keeps v4 (the reader's version) and everything newer: v4..v9.
	require.Equal(t, 6, versions(logical[0]), "below the reader's version, its own database is pruned too")
	require.Equal(t, int64(8+4), deleted)

	// Only v4..v7 in dba are retained solely for the reader. The
	// two most recent predecessors are protected by retention anyway.
	var pinned int64
	var index int
	require.NoError(t, engine.IterateMVCCVersions(t.Context(), logical[0], func(_ storage.MVCCVersion, _ bool, size int64) error {
		if index < 4 {
			pinned += size
		}
		index++
		return nil
	}))
	require.Positive(t, pinned)
	require.Equal(t, pinned, engine.PinnedBytes())
	require.Equal(t, pinned, manager.Status()["mvcc_bytes_pinned_by_oldest_reader"])
	require.Equal(t, storage.PressureHigh, manager.Status()["pressure_band"])
	require.Equal(t, "high", activeMVCCPressureBand(t, registry))
	status := manager.Status()
	require.Equal(t, pinned, status["mvcc_compaction_debt_bytes"])
	require.Positive(t, status["mvcc_compaction_debt_keys"])
	require.NotEmpty(t, manager.TopLifecycleDebtKeys(10))
	perNamespace, ok := status["per_namespace"].(map[string]map[string]int64)
	require.True(t, ok)
	require.Equal(t, pinned, perNamespace["dba"]["compaction_debt_bytes"])
	// A cancelled traversal must not replace the last complete sample.
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = manager.RunPruneNow(cancelled, storage.MVCCPruneOptions{})
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, pinned, engine.PinnedBytes())
	require.Equal(t, pinned, manager.Status()["mvcc_compaction_debt_bytes"], "failed traversal cannot publish partial debt")
	// A retention age protecting the entire chain leaves no extra bytes
	// charged to the same reader.
	_, err = manager.RunPruneNow(t.Context(), storage.MVCCPruneOptions{MinRetentionAge: time.Hour})
	require.NoError(t, err)
	require.Zero(t, engine.PinnedBytes())
	node, err := tx.GetNode(context.Background(), held)
	require.NoError(t, err)
	require.EqualValues(t, 4, node.Properties["v"], "the reader keeps its view")
	at, err := engine.GetNodeVisibleAt(t.Context(), held, head4.Version)
	require.NoError(t, err)
	require.EqualValues(t, 4, at.Properties["v"], "its version stays readable as of its snapshot")

	require.NoError(t, tx.Rollback())
	_, err = manager.RunPruneNow(context.Background(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	require.Equal(t, int64(0), manager.Status()["mvcc_bytes_pinned_by_oldest_reader"])
	require.Equal(t, storage.PressureNormal, manager.Status()["pressure_band"])
	require.Equal(t, "normal", activeMVCCPressureBand(t, registry))
	status = manager.Status()
	require.Zero(t, status["mvcc_compaction_debt_bytes"])
	perNamespace, ok = status["per_namespace"].(map[string]map[string]int64)
	require.True(t, ok)
	require.Positive(t, perNamespace["dba"]["pruned_bytes_total"])
	require.Equal(t, 2, versions(logical[0]), "after the reader ends, retention alone applies")
}
