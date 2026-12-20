// Plan 04-04-04: D-07 30s sweep lifecycle.Component populating
// nornicdb_storage_bytes{kind} gauges from Badger's physical size estimate
// and the NornicDB journal's pending bytes.
//
// Lifecycle semantics (RESEARCH §Architecture Pattern 2):
//   - Start spawns a goroutine that ticks every interval (default 30s).
//   - Each tick wraps `defer recover()` so a transient Badger panic during
//     compaction does not crash the supervisor errgroup (RISK-8).
//   - Shutdown closes the ticker and waits for the goroutine to exit
//     within the supervisor's drain budget (5s typical).
//
// Seven `kind` buckets (closed enum AllowedStorageBytesKinds):
//   - nodes  — prefixNode
//   - edges  — prefixEdge
//   - index  — prefixLabelIndex + prefixEdgeBetweenIndex + prefixTemporalIndex
//     (sum across the three index prefixes; user-created indexes
//     are not separately accounted by D-13c)
//   - mvcc   — MVCC version and floor keys
//   - metadata — remaining storage metadata families
//   - wal    — pending NornicDB journal bytes, not Badger value-log capacity
//   - search — sum of IndexSizeBytes() across all per-database search
//     services (Plan 04-05 owns the IndexSizeBytes accessor;
//     this sweeper consumes via the SearchSizeFn callback so the
//     storage layer never imports pkg/search)
//
// The sweeper is registered in cmd/nornicdb between pprof and workers
// components per RESEARCH §Q4 — i.e. it Drains AFTER the workers and
// BEFORE the telemetry listener, so the final scrape during drain still
// reflects the last known sizes.
package storage

import (
	"context"
	"time"

	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/observability"
)

// DefaultBytesMetricsInterval is the D-07 default sweep cadence.
const DefaultBytesMetricsInterval = 30 * time.Second

// SearchSizeFn returns the cumulative search-index byte size across all
// per-database search services. Plan 04-05 wires this via search.SearchService
// IndexSizeBytes(); for Plan 04-04 it can be nil (returns 0).
type SearchSizeFn func() int64

// BytesMetricsSource is what the sweeper reads from storage.
type BytesMetricsSource interface {
	EstimateSize(prefix []byte) (onDisk, uncompressed uint64)
}

// familyBytesSource is provided by the Nornic Badger fork. It includes
// unflushed memtables and mixed-prefix SSTs without rescanning every SST on
// each sweep. The older EstimateSize remains for test and plugin sources.
type familyBytesSource interface {
	ApproximateSizeByFirstByte() ([256]uint64, error)
}

// WALBacklogFn reports bytes in NornicDB journal records not retired by a
// snapshot. An error leaves the previous metric sample intact.
type WALBacklogFn func() (int64, error)

// BytesMetricsSweeper is the lifecycle.Component that populates the
// nornicdb_storage_bytes{kind} gauges every interval via
// the engine's EstimateSize(prefix), which Close joins or refuses.
type BytesMetricsSweeper struct {
	metrics    *observability.StorageMetrics
	db         BytesMetricsSource
	searchSize SearchSizeFn
	walBacklog WALBacklogFn
	interval   time.Duration

	// work admits the running Start loop; Shutdown is its one stop.
	work lifecycle.WorkLifetime
}

// NewBytesMetricsSweeper constructs the sweeper. interval ≤ 0 falls back to
// DefaultBytesMetricsInterval. metrics or db nil disables the sweep
// (Start returns nil immediately) — defensive for partial-init.
func NewBytesMetricsSweeper(metrics *observability.StorageMetrics, db BytesMetricsSource, searchSize SearchSizeFn, interval time.Duration, walBacklog ...WALBacklogFn) *BytesMetricsSweeper {
	if interval <= 0 {
		interval = DefaultBytesMetricsInterval
	}
	sweeper := &BytesMetricsSweeper{
		metrics:    metrics,
		db:         db,
		searchSize: searchSize,
		interval:   interval,
	}
	if len(walBacklog) != 0 {
		sweeper.walBacklog = walBacklog[0]
	}
	return sweeper
}

// Name implements lifecycle.Component.
func (s *BytesMetricsSweeper) Name() string { return "storage_bytes_metrics" }

// Start implements lifecycle.Component. Blocks until ctx is cancelled or
// Shutdown is called. Performs an initial sweep immediately so the gauges
// have non-zero values by the first scrape.
func (s *BytesMetricsSweeper) Start(ctx context.Context) error {
	if !s.work.Enter() {
		return nil // already stopped
	}
	defer s.work.Leave()
	stop := s.work.Context().Done()
	if s.metrics == nil || s.db == nil {
		// Wait for cancellation but emit nothing.
		select {
		case <-ctx.Done():
		case <-stop:
		}
		return nil
	}
	// Initial sweep — don't wait for the first tick.
	s.sweep()
	t := time.NewTicker(s.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-stop:
			return nil
		case <-t.C:
			s.sweep()
		}
	}
}

// Shutdown implements lifecycle.Component. It is the owner's one stop: every
// caller joins the running loop's actual return; ctx bounds only the wait.
func (s *BytesMetricsSweeper) Shutdown(ctx context.Context) error {
	return s.work.Shutdown(ctx, nil)
}

// sweep updates the seven kind-gauges. Wrapped in defer-recover per
// RESEARCH RISK-8 so a Badger panic during concurrent compaction cannot
// poison the supervisor errgroup. Each kind is computed independently;
// failure of one accessor does not block the others.
func (s *BytesMetricsSweeper) sweep() {
	defer func() {
		if r := recover(); r != nil {
			// Swallow panic — better to publish stale gauges than crash
			// the supervisor. The /metrics scrape will still surface the
			// last known values.
			_ = r
		}
	}()

	bytesByKind := map[string]uint64{"nodes": 0, "edges": 0, "index": 0, "mvcc": 0, "metadata": 0}
	validBytes := true
	if source, ok := s.db.(familyBytesSource); ok {
		byFamily, err := source.ApproximateSizeByFirstByte()
		if err != nil {
			validBytes = false
		} else {
			for _, family := range badgerKeyFamilies {
				bytesByKind[family.kind] += byFamily[family.prefix]
			}
		}
	} else {
		for _, family := range badgerKeyFamilies {
			physical, _ := s.db.EstimateSize([]byte{family.prefix})
			bytesByKind[family.kind] += physical
		}
	}
	if validBytes {
		for kind, size := range bytesByKind {
			s.metrics.Bytes.WithLabelValues(kind).Set(float64(size))
		}
	}

	// Badger's value log preallocates space, so its file size cannot measure
	// NornicDB's independent journal backlog. Keep the previous sample when
	// the journal's manifest cannot be read.
	wal := int64(0)
	var walErr error
	if s.walBacklog != nil {
		wal, walErr = s.walBacklog()
	}
	if walErr == nil {
		if wal < 0 {
			wal = 0
		}
		s.metrics.Bytes.WithLabelValues("wal").Set(float64(wal))
		// wal_lag_bytes carries the same value for the shipped alert.
		s.metrics.WALLagBytes.Set(float64(wal))
	}

	// search: callback is owned by Plan 04-05; nil tolerated.
	if s.searchSize != nil {
		s.metrics.Bytes.WithLabelValues("search").Set(float64(s.searchSize()))
	} else {
		s.metrics.Bytes.WithLabelValues("search").Set(0)
	}
}
