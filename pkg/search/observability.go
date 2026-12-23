// Package search — Plan 04-05-05 observability wiring.
//
// AttachMetrics injects an *observability.SearchMetrics bag into the
// Service. observeSearch is the single chokepoint helper called from
// Search() / rrfHybridSearch() at the per-stage boundaries to record
// requests_total + duration_seconds{stage} + candidates_rows
// observations.
//
// The chokepoint design preserves AGENTS.md §7 DRY — every search code
// path (vector-only, BM25-only, hybrid, fallbacks) flows through Search()
// and the per-stage timings are picked off the same SearchMetrics bag. No
// per-mode-method duplication.
//
// Database label: today the Service does not carry a database name; the
// observation helper flows database="" and the bag's
// tenantLabelsEnabled-aware Bind helpers drop the empty arg when the bag
// was constructed with tenantLabelsEnabled=false (Plan 04-05-06 wires
// tenantLabelsEnabled from cfg.Observability.Metrics.TenantLabelsEnabled).
// Multi-database observation is a future enhancement; M1 ships single-DB
// observation per CONTEXT MET-21 omission discussion.
//
// Stage mapping per CONTEXT D-15b / MET-13 closed enum
// AllowedSearchStages = {embed, index, fuse}:
//   - index: vector + BM25 lookup (launch-to-join wall time while the two
//     indexes execute concurrently; capacity planning wants the joint stage
//     budget, while response metrics retain each branch's duration)
//   - fuse:  RRF + MMR + rerank
//   - embed: NOT observed here (the embedder call lives in pkg/embed and
//     is already covered by nornicdb_embed_duration_seconds — Plan
//     04-05-02). The search stage enum reserves "embed" for completeness;
//     a future refactor that pushes the embed call into Search would
//     observe it under search_duration_seconds{stage="embed"} too.
//
// MET-25 hot path discipline: per-stage observation pays one
// WithLabelValues lookup per Search call (NOT per request — Search is
// called once per logical user request). The bag's BindDuration is the
// pre-bound entry point; for tenant-OFF (single global database) the
// BoundLatencyObserver is cached at AttachMetrics time so the per-stage
// observation pays zero per-call lookup.
package search

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/prometheus/client_golang/prometheus"
)

// AttachMetrics injects the observability.SearchMetrics bag into the
// Service for per-stage observation (Plan 04-05-05). Pre-binds the
// stage-specific observers under tenant-OFF so the request hot path
// pays zero WithLabelValues overhead per stage.
//
// nil is tolerated: the observation helpers no-op when metrics is nil
// (defensive for embedded-library callers + tests that don't wire
// observability).
//
// Idempotent: subsequent calls overwrite the previous bag and re-bind
// observers.
func (s *Service) AttachMetrics(metrics *observability.SearchMetrics) {
	s.mu.Lock()
	s.metrics = metrics
	if metrics == nil {
		s.boundDurationIndex = observability.BoundLatencyObserver{}
		s.boundDurationFuse = observability.BoundLatencyObserver{}
	} else {
		// Pre-bind under tenant-OFF for the (mode="hybrid", stage=*) tuples
		// most commonly observed. Other (mode, stage) tuples lazy-bind via
		// metrics.BindDuration at the call site — still cheap (one
		// WithLabelValues per Search call, NOT per inner candidate).
		s.boundDurationIndex = metrics.BindDuration("", "hybrid", "index")
		s.boundDurationFuse = metrics.BindDuration("", "hybrid", "fuse")
	}
	s.mu.Unlock()

	s.continuationMu.Lock()
	if registry, ok := s.continuationRegistry.(interface{ SetObserver(resultstream.Observer) }); ok {
		registry.SetObserver(newCursorObserver(metrics, s.scopedLoggerLocked()))
	}
	s.continuationMu.Unlock()
}

type cursorObserver struct {
	metrics  *observability.SearchMetrics
	counters map[string]prometheus.Counter
	logger   *atomic.Pointer[slog.Logger]
}

// scopedLoggerLocked returns a small logger slot shared with the registry
// observer. The caller holds continuationMu; SetLogger updates this slot.
func (s *Service) scopedLoggerLocked() *atomic.Pointer[slog.Logger] {
	if s.scopedLogSlot == nil {
		s.scopedLogSlot = new(atomic.Pointer[slog.Logger])
		s.scopedLogSlot.Store(s.logger.Load())
	}
	return s.scopedLogSlot
}

func newCursorObserver(metrics *observability.SearchMetrics, logger *atomic.Pointer[slog.Logger]) resultstream.Observer {
	if metrics == nil {
		return nil
	}
	counters := make(map[string]prometheus.Counter, len(observability.AllowedSearchCursorOutcomes))
	for _, outcome := range observability.AllowedSearchCursorOutcomes {
		counters[outcome] = metrics.CursorEvents.WithLabelValues(outcome)
	}
	return &cursorObserver{metrics: metrics, counters: counters, logger: logger}
}

func (o *cursorObserver) CursorEvent(outcome string) {
	if counter := o.counters[outcome]; counter != nil {
		counter.Inc()
	}
	if outcome != "pull" {
		loggerFromSlot(o.logger).Info("search cursor lifecycle", "event_id", "search.cursor.lifecycle", "component", "search", "outcome", outcome)
	}
}

func (o *cursorObserver) CursorUsage(active, retainedBytes int64) {
	o.metrics.CursorsActive.Set(float64(active))
	o.metrics.CursorRetainedBytes.Set(float64(retainedBytes))
}

// observeSearchStage records a per-stage duration observation. mode is
// passed unconditionally (the helper picks the pre-bound observer for
// hybrid / falls back to BindDuration for other modes). database is
// flowed through but dropped when tenantLabelsEnabled=false.
//
// Returns a no-op closure when metrics is nil so the call site reads
// uniformly across observability-attached and embedded-library use.
func (s *Service) observeSearchStage(ctx context.Context, mode, stage string, dur time.Duration) {
	if s.metrics == nil {
		return
	}
	// Fast path for the hybrid hot-path — pre-bound observers cached at
	// AttachMetrics time. Non-hybrid modes pay one BindDuration per
	// observation but are far less frequent.
	if mode == "hybrid" {
		switch stage {
		case "index":
			s.boundDurationIndex.Observe(ctx, dur.Seconds())
			return
		case "fuse":
			s.boundDurationFuse.Observe(ctx, dur.Seconds())
			return
		}
	}
	s.metrics.BindDuration("", mode, stage).Observe(ctx, dur.Seconds())
}

// observeSearchRequest records the requests_total + candidates_rows
// observations at the end of a Search call. mode is the path taken
// (vector / bm25 / hybrid); result is the closed enum
// {success, no_results, error}. candidates is the count BEFORE the fuse
// stage trims to SearchOptions.Limit (so dashboards see the natural
// distribution, not the user-facing limit).
func (s *Service) observeSearchRequest(mode, result string, candidates int) {
	if s.metrics == nil {
		return
	}
	s.metrics.IncRequest("", mode, result)
	if candidates >= 0 {
		s.metrics.Candidates.Vec().WithLabelValues().Observe(float64(candidates))
	}
}

// classifySearchResult maps a (response, error) pair to the closed
// AllowedSearchResults enum {success, no_results, error}. error wins; an
// empty result set is "no_results" (success with zero hits).
func classifySearchResult(resp *SearchResponse, err error) string {
	if err != nil {
		return "error"
	}
	if resp == nil || len(resp.Results) == 0 {
		return "no_results"
	}
	return "success"
}

// IndexSizeBytes satisfies observability.SearchProbe (Plan 04-05-04). It
// returns a best-effort byte estimate of the named index kind:
//   - hnsw: live vector count × the serving graph's dimensions × 4 bytes.
//     This is the equivalent float32 payload, not resident memory. It
//     excludes graph metadata, tombstones and compressed representations.
//   - bm25: the optional maintained procedure corpora's estimated retained
//     bytes. A native BM25 size accessor is still unavailable; this component
//     drops to zero when pressure releases the reconstructible copies.
//
// kind values outside AllowedSearchIndexKinds return 0 — defense in
// depth even though the closed enum at the call site means this branch
// is unreachable from the GaugeFunc collector.
func (s *Service) IndexSizeBytes(kind string) uint64 {
	if s == nil {
		return 0
	}
	switch kind {
	case "hnsw":
		s.hnswMu.RLock()
		defer s.hnswMu.RUnlock()
		idx := s.servingHNSW()
		if idx == nil {
			return 0
		}
		return uint64(idx.Size()) * uint64(idx.GetDimensions()) * 4
	case "bm25":
		var bytes uint64
		for _, state := range s.FulltextRetention() {
			if state.Retained {
				bytes += uint64(state.Bytes)
			}
		}
		return bytes
	default:
		return 0
	}
}
