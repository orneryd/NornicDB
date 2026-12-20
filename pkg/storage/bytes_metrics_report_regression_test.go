package storage

import (
	"context"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// An idle Badger store can reserve 512 MiB of value-log address space without
// writing a single NornicDB journal entry. The alert must measure the latter.
type reportIdleSizeSource struct{}

func (reportIdleSizeSource) EstimateSize(prefix []byte) (uint64, uint64) {
	if len(prefix) == 1 && prefix[0] == prefixNode {
		return 100, 200 // physical table bytes, then their uncompressed form
	}
	return 0, 0
}

func (reportIdleSizeSource) Size() (int64, int64) { return 0, 512 << 20 }

func TestBytesMetricsDoNotTreatPreallocatedValueLogAsWAL(t *testing.T) {
	_, reg, metrics, _ := setupSweeperEnv(t, time.Second)
	sweeper := NewBytesMetricsSweeper(metrics, reportIdleSizeSource{}, nil, time.Second)
	sweeper.sweep()
	got := gatherBytesByKind(t, reg)
	var kinds []string
	for kind := range got {
		kinds = append(kinds, kind)
	}
	require.ElementsMatch(t, observability.AllowedStorageBytesKinds, kinds)
	require.Zero(t, got["wal"], "an idle journal has no pending bytes")
	mfs, err := reg.Gather()
	require.NoError(t, err)
	walLag := findMF(t, mfs, "nornicdb_storage_wal_lag_bytes")
	require.NotNil(t, walLag)
	require.Zero(t, walLag.GetMetric()[0].GetGauge().GetValue())
}

func TestBytesMetricsUseActualJournalBacklog(t *testing.T) {
	wal, err := NewWAL(t.TempDir(), &WALConfig{SyncMode: "none"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = wal.Close() })
	_, reg, metrics, _ := setupSweeperEnv(t, time.Second)
	sweeper := NewBytesMetricsSweeper(metrics, reportIdleSizeSource{}, nil, time.Second, wal.PendingBytes)
	sweeper.sweep()
	require.Zero(t, gatherBytesByKind(t, reg)["wal"])
	require.NoError(t, wal.Append(OpCreateNode, WALNodeData{Node: &Node{ID: "nornic:wal-metrics"}}))
	sweeper.sweep()
	require.Positive(t, gatherBytesByKind(t, reg)["wal"])
}

func TestWALPendingBytesSurvivesReopenAndRetirement(t *testing.T) {
	dir := t.TempDir()
	wal, err := NewWAL(dir, &WALConfig{SyncMode: "none"})
	require.NoError(t, err)
	require.NoError(t, wal.Append(OpCreateNode, WALNodeData{Node: &Node{ID: "nornic:wal-reopen"}}))
	before, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Positive(t, before)
	require.NoError(t, wal.Close())
	wal, err = NewWAL(dir, &WALConfig{SyncMode: "none"})
	require.NoError(t, err)
	t.Cleanup(func() { _ = wal.Close() })
	after, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.NoError(t, wal.ManageSnapshot(context.Background(), wal.Sequence(), WALSnapshotTruncate))
	retired, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Zero(t, retired)
}

func TestWALPendingBytesExcludesSnapshotCoveredRetainedSegments(t *testing.T) {
	dir := t.TempDir()
	cfg := &WALConfig{SyncMode: "none", MaxEntries: 1, RetentionMaxAge: time.Hour}
	wal, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	require.NoError(t, wal.Append(OpCreateNode, WALNodeData{Node: &Node{ID: "nornic:retained-metrics"}}))
	seq := wal.Sequence()
	before, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Positive(t, before)
	// Retention alone is not proof that a recovery snapshot covers the data.
	require.NoError(t, wal.ManageSnapshot(context.Background(), seq, WALSnapshotRetention))
	retained, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Equal(t, before, retained)
	require.NoError(t, wal.ManageSnapshot(context.Background(), seq, WALSnapshotTruncate))
	covered, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Zero(t, covered)
	manifest, err := accessWALManifest(dir, walReadManifest, nil)
	require.NoError(t, err)
	require.NotEmpty(t, manifest.Segments, "retained files remain available")
	require.Equal(t, seq, manifest.SnapshotCoveredThrough)
	require.NoError(t, wal.Close())
	wal, err = NewWAL(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = wal.Close() })
	afterReopen, err := wal.PendingBytes()
	require.NoError(t, err)
	require.Zero(t, afterReopen)
}

func TestBytesMetricsDoNotAddCompressedAndUncompressedTableSizes(t *testing.T) {
	_, reg, metrics, _ := setupSweeperEnv(t, time.Second)
	sweeper := NewBytesMetricsSweeper(metrics, reportIdleSizeSource{}, nil, time.Second)
	sweeper.sweep()
	require.Equal(t, float64(100), gatherBytesByKind(t, reg)["nodes"])
}

func TestBytesMetricsIncludeUnflushedNodeData(t *testing.T) {
	be, reg, _, sweeper := setupSweeperEnv(t, time.Second)
	_, err := be.CreateNode(context.Background(), &Node{ID: "nornic:metrics-node", Labels: []string{"Metrics"}})
	require.NoError(t, err)
	sweeper.sweep()
	require.Positive(t, gatherBytesByKind(t, reg)["nodes"], "an accepted node must not disappear from storage-size metrics before SST flush")
}

func TestBytesMetricsIncludeMixedTableAfterReopen(t *testing.T) {
	dir := t.TempDir()
	be, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	_, err = be.CreateNode(context.Background(), &Node{ID: "nornic:persisted-metrics-node", Labels: []string{"Metrics"}})
	require.NoError(t, err)
	require.NoError(t, be.Close())
	be, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	reg := prometheus.NewRegistry()
	metrics := observability.NewStorageMetrics(reg, false, storageProbeAdapter{be: be})
	NewBytesMetricsSweeper(metrics, be, nil, time.Second).sweep()
	got := gatherBytesByKind(t, reg)
	require.Positive(t, got["nodes"], "the reopened mixed-prefix table must include its node")
	require.Positive(t, got["metadata"], "the reopened mixed-prefix table must include metadata")
	require.NoError(t, be.Close())
}
