package storage

import (
	"errors"
	"fmt"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

func TestBadgerCompactionPublishesStorageMetrics(t *testing.T) {
	dir := t.TempDir()
	for i := 0; i < 7; i++ {
		engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
		require.NoError(t, err)
		t.Cleanup(func() { _ = engine.Close() })
		_, err = engine.CreateNode(t.Context(), &Node{ID: NodeID(fmt.Sprintf("nornic:node-%d", i))})
		require.NoError(t, err)
		require.NoError(t, engine.Close())
	}
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close() })
	registry := prometheus.NewRegistry()
	bag := observability.NewStorageMetrics(registry, false, storageProbeAdapter{be: engine})
	engine.AttachMetrics(bag, nil)
	before, err := testutil.GatherAndCount(registry, "nornicdb_storage_compactions_total")
	require.NoError(t, err)
	require.Zero(t, before)
	require.NoError(t, engine.DB().Flatten(1))
	count, err := testutil.GatherAndCount(registry, "nornicdb_storage_compactions_total")
	require.NoError(t, err)
	require.Positive(t, count)
	require.Positive(t, testutil.ToFloat64(bag.CompactionsTotal.WithLabelValues("0", "success")))
	count, err = testutil.GatherAndCount(registry, "nornicdb_storage_compaction_duration_seconds")
	require.NoError(t, err)
	require.Positive(t, count)
}

func TestCompactionMetricSinkRecordsFailureAndDetach(t *testing.T) {
	registry := prometheus.NewRegistry()
	bag := observability.NewStorageMetrics(registry, false, nil)
	sink := new(compactionMetricSink)
	sink.observe(2, time.Second, errors.New("before attach"))
	sink.metrics.Store(bag)
	sink.observe(2, time.Second, errors.New("compaction failed"))
	require.Equal(t, float64(1), testutil.ToFloat64(bag.CompactionsTotal.WithLabelValues("2", "failure")))
	count, err := testutil.GatherAndCount(registry, "nornicdb_storage_compaction_duration_seconds")
	require.NoError(t, err)
	require.Positive(t, count)
	sink.metrics.Store(nil)
	sink.observe(2, time.Second, nil)
	require.Zero(t, testutil.ToFloat64(bag.CompactionsTotal.WithLabelValues("2", "success")))
}
