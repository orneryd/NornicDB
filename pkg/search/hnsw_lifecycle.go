package search

import (
	"context"
	"os"
	"time"

	"github.com/orneryd/nornicdb/pkg/envutil"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// hnswBuildJob belongs to the service, never the requesting search. Its result
// is immutable after done closes. hnswMu protects the job pointer and pauses.
type hnswBuildJob struct {
	ctx    context.Context
	cancel context.CancelFunc
	// built is the job's one completion; its result is the build outcome.
	// index is written inside it, so it is visible once built is done.
	built lifecycle.OnceCompletion
	index *HNSWIndex
}

// startHNSWBuild is the single-flight owner for initial construction and runtime
// transitions. Searches use the exact pipeline while done is still open.
func (s *Service) startHNSWBuild(dimensions int) (*HNSWIndex, *hnswBuildJob, error) {
	// Validate before launching a worker: an absent source cannot serve the
	// exact fallback either. Snapshot without reversing mu -> hnswMu ordering.
	s.mu.RLock()
	sourceErr := validateHNSWVectorSource(s.vectorIndex, s.vectorFileStore)
	s.mu.RUnlock()
	s.hnswMu.Lock()
	defer s.hnswMu.Unlock()
	ctx := s.lifecycleCtx
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	if s.hnswBuildPaused > 0 || s.hnswVectorsChanging.Load() {
		return nil, nil, nil
	}
	if s.servingHNSW() != nil {
		return s.servingHNSW(), nil, nil
	}
	if job := s.hnswBuild; job != nil {
		select {
		case <-job.built.Done():
			// A drop cancelled this generation. A later generation can build.
			job.cancel() // Release a completed failed job before replacing it.
			s.hnswBuild = nil
		default:
			return nil, job, nil
		}
	}
	if sourceErr != nil {
		return nil, nil, sourceErr
	}
	ctx, cancel := context.WithCancel(ctx)
	job := &hnswBuildJob{ctx: ctx, cancel: cancel}
	s.hnswBuild = job
	if !s.RunBackgroundTask(func() {
		job.built.Do(func() error {
			index, err := s.buildInitialHNSWIndex(ctx, dimensions)
			job.index = index
			s.recordLifetimeOutcome("HNSW build", err)
			if err != nil && ctx.Err() == nil {
				s.logPrintf("[HNSW] background build failed: %v", err)
			}
			return err
		})
	}) {
		cancel()
		job.built.Do(func() error { return context.Canceled })
	}
	return nil, job, nil
}

// validateHNSWVectorSource is shared by scheduling and snapshot construction so
// invalid sources preserve the synchronous, localized initialization error.
func validateHNSWVectorSource(vi *VectorIndex, vfs *VectorFileStore) error {
	if vi != nil || (vfs != nil && vfs.Count() > 0) {
		return nil
	}
	return localizedError(localization.SearchVectorIndexNil(), nil)
}

// invalidateHNSWLocked prevents an obsolete generation from publishing after a
// dimension change, strategy switch or index drop. Caller holds hnswMu.
func (s *Service) invalidateHNSWLocked() {
	s.retireVectorSnapshotLocked()
	s.hnswIndex = nil
}

// retireVectorSnapshotLocked retires captured sources without discarding a
// ready graph whose vectors have only moved between equivalent stores.
// Caller holds hnswMu. A caller already holding indexMu must never join here.
func (s *Service) retireVectorSnapshotLocked() {
	s.hnswGeneration.Add(1)
	if s.hnswBuild != nil {
		s.hnswBuild.cancel()
	}
}

// getOrCreateHNSWIndex waits only for internal callers that need a ready graph.
// Cancelling the wait cannot cancel construction. Request strategy resolution
// calls startHNSWBuild directly and answers with exact search in the meantime.
func (s *Service) getOrCreateHNSWIndex(ctx context.Context, dimensions int) (*HNSWIndex, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	idx, job, err := s.startHNSWBuild(dimensions)
	if err != nil || idx != nil {
		return idx, err
	}
	if job == nil {
		return nil, ErrSearchIndexBuilding
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-job.built.Done():
		return job.index, job.built.Err()
	}
}

// pauseHNSWBuild cancels and joins construction before vector storage is reset
// or closed. Call before taking indexMu: installation and mutation replay use it.
// The returned function permits construction from the replacement vector store.
func (s *Service) pauseHNSWBuild() func() {
	s.hnswMu.Lock()
	s.hnswBuildPaused++
	s.retireVectorSnapshotLocked()
	job := s.hnswBuild
	s.hnswMu.Unlock()
	if job != nil {
		<-job.built.Done()
	}
	return func() {
		s.hnswMu.Lock()
		if s.hnswBuild == job {
			s.hnswBuild = nil
		}
		s.hnswBuildPaused--
		s.hnswMu.Unlock()
	}
}

// vectorSnapshotToken records admission before reading any source pointers.
// A snapshot begun while sources are changing stays unavailable even when the
// same generation becomes ready: warmup cannot make its old pointers current.
type vectorSnapshotToken struct {
	generation uint64
	available  bool
}

func (s *Service) captureVectorSnapshot() vectorSnapshotToken {
	return vectorSnapshotToken{
		generation: s.hnswGeneration.Load(),
		available:  !s.hnswVectorsChanging.Load(),
	}
}

// vectorSnapshotCurrent is the shared admission check for pipeline factories,
// asynchronous transitions and direct brute switches. Retirement advances the
// generation before clearing the cache under pipelineMu; transitions serialize
// their final swap with retirement under indexMu. Callers retain their own
// publication boundary rather than reversing pipelineMu -> indexMu ordering.
func (s *Service) vectorSnapshotCurrent(snapshot vectorSnapshotToken) bool {
	return snapshot.available && s.lifecycleCtx.Err() == nil && s.hnswGeneration.Load() == snapshot.generation && !s.hnswVectorsChanging.Load()
}

// reserveHNSWRebuild gives maintenance the same cancellation/join ownership as
// initial construction. The caller runs the job and closes it on every exit.
func (s *Service) reserveHNSWRebuild(ctx context.Context, old *HNSWIndex) (context.Context, func(), bool) {
	s.hnswMu.Lock()
	defer s.hnswMu.Unlock()
	if s.hnswBuildPaused > 0 || s.hnswVectorsChanging.Load() || s.servingHNSW() != old || ctx.Err() != nil {
		return ctx, nil, false
	}
	if job := s.hnswBuild; job != nil {
		select {
		case <-job.built.Done():
		default:
			return ctx, nil, false
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	job := &hnswBuildJob{ctx: ctx, cancel: cancel}
	s.hnswBuild = job
	return ctx, func() { cancel(); job.built.Do(func() error { return nil }) }, true
}

// buildHNSWSnapshot is the sole snapshot/lease owner for initial builds,
// maintenance rebuilds and strategy transitions. File views never outlive their
// read lease; the published graph always returns to the owning runtime lookup.
func (s *Service) buildHNSWSnapshot(ctx context.Context, dimensions int, config HNSWConfig, vi *VectorIndex, vfs *VectorFileStore, hints nodeLexicalHints) (*HNSWIndex, hnswBuildStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, hnswBuildStats{}, err
	}
	if err := validateHNSWVectorSource(vi, vfs); err != nil {
		return nil, hnswBuildStats{}, err
	}
	coordinates := &hnswConstructionCoordinates{}
	var iterator hnswBuildIterator
	var total int
	if vfs != nil && (vi == nil || vfs.Count() > 0) {
		total = vfs.Count()
		s.logPrintf("[HNSW] Building from file store: %d vectors", total)
		lease, err := vfs.beginReadLease()
		if err != nil {
			return nil, hnswBuildStats{}, err
		}
		coordinates.baseline, coordinates.release = lease.Lookup, lease.Close
		iterator = hnswVectorReadLeaseIterator(lease, hints)
	} else {
		pairs := hnswOrderedVectorIndexPairs(vi, hints, s)
		// Keep lookup and iteration on the same immutable source. A live
		// deletion must not remove coordinates before construction/encoding
		// finishes; its tombstone is replayed before publication instead.
		vectors := make(map[string][]float32, len(pairs))
		for _, pair := range pairs {
			vectors[pair.id] = pair.vec
		}
		coordinates.baseline = func(id string) ([]float32, bool) {
			vec, ok := vectors[id]
			return vec, ok
		}
		total, iterator = len(pairs), hnswPairSliceIterator(pairs)
		s.logPrintf("[HNSW] Building from in-memory index: %d vectors", total)
	}
	built, stats, err := buildHNSWWithOptionalGPU(ctx, dimensions, config, coordinates.lookup, total, iterator, nil, s.loggerOrDefault())
	if err == nil {
		// Encode while file coordinates are still protected by the construction lease.
		err = built.SetQuantization(ctx, config.Quantization)
	}
	if built != nil {
		built.mu.Lock()
		built.construction, coordinates.graph = coordinates, built
		built.mu.Unlock()
	}
	if err != nil {
		s.recordLifetimeOutcome("HNSW construction coordinates", coordinates.Close())
	}
	return built, stats, err
}

// hnswBeforeInstallHook, set by tests only, runs after an initial HNSW build
// and before the graph is installed: where a vector stored during the build
// used to be lost.
var hnswBeforeInstallHook func(context.Context)

// buildInitialHNSWIndex constructs and publishes one service-owned generation.
func (s *Service) buildInitialHNSWIndex(ctx context.Context, dimensions int) (*HNSWIndex, error) {
	s.hnswMu.RLock()
	if idx := s.servingHNSW(); idx != nil {
		s.hnswMu.RUnlock()
		return idx, nil
	}
	s.hnswMu.RUnlock()

	config := s.hnswConfig()

	s.mu.RLock()
	vfs := s.vectorFileStore
	vi := s.vectorIndex
	ft := s.fulltext()
	s.mu.RUnlock()
	seedHints := s.hnswBuildLexicalSeedHints(ft, config.M)
	if len(seedHints) > 0 {
		s.logPrintf("[HNSW] 🧭 Lexical build metadata: %d ranked node IDs", len(seedHints))
	}

	var built *HNSWIndex
	var buildStats hnswBuildStats

	// Record mutations before taking the vector snapshot. No request owns this
	// build; the job serializes all initial construction for this generation.
	s.indexMu.Lock()
	if err := ctx.Err(); err != nil {
		s.indexMu.Unlock()
		return nil, err
	}
	s.hnswRebuildOverlay.Reset()
	s.hnswRebuildInFlight.Store(true)
	s.indexMu.Unlock()
	defer func() {
		s.indexMu.Lock()
		s.hnswCatchUp.end()
		s.hnswRebuildOverlay.Reset()
		s.hnswRebuildInFlight.Store(false)
		s.indexMu.Unlock()
	}()
	var err error
	built, buildStats, err = s.buildHNSWSnapshot(ctx, dimensions, config, vi, vfs, seedHints)
	if err != nil {
		return nil, err
	}
	coordinates := built.construction
	defer func() { s.recordLifetimeOutcome("HNSW construction coordinates", coordinates.Close()) }()
	if hnswBeforeInstallHook != nil {
		hnswBeforeInstallHook(ctx)
	}
	// Catch up before publication, so the first ANN reader sees every
	// mutation, but outside the locks: writes only record their change meanwhile
	// (hnsw_catch_up.go). This returns holding pipelineMu and indexMu with the
	// catch-up finished; from here on changes reach the published graph.
	s.beginHNSWCatchUp(built)
	if err := s.lockForHNSWPublication(ctx); err != nil {
		return nil, err
	}
	defer s.pipelineMu.Unlock()
	defer s.indexMu.Unlock()
	// No catch-up insert remains, and canonical writes are excluded by indexMu.
	coordinates.publish(s.getVectorLookup())
	// Install unless a persisted index was installed while construction ran.
	s.hnswMu.Lock()
	if err := ctx.Err(); err != nil {
		s.hnswMu.Unlock()
		return nil, err
	}
	if s.servingHNSW() != nil {
		existing := s.servingHNSW()
		s.hnswMu.Unlock()
		return existing, nil
	}

	// Log configuration and stats for observability
	quality := os.Getenv("NORNICDB_VECTOR_ANN_QUALITY")
	if quality == "" {
		quality = "fast"
	}
	s.logPrintf("🔍 HNSW index created: quality=%s M=%d efConstruction=%d efSearch=%d vectors=%d tombstone_ratio=%.2f build_strategy=%s build_backend=%s build_batches=%d build_kernel_errors=%d build_fallback=%t build_duration=%s",
		quality, config.M, config.EfConstruction, config.EfSearch, built.Size(), built.TombstoneRatio(),
		buildStats.Strategy, buildStats.Backend, buildStats.Batches, buildStats.KernelErrors, buildStats.Fallback, buildStats.Duration)

	s.publishVectorServing(func() {
		// hnswMu is held from the install check above; it is released before
		// the owner retires the pipeline, which is never taken under hnswMu.
		s.hnswIndex = built
		s.hnswMu.Unlock()
		s.cacheDerivedVectorPipelineLocked(nil)
	}, false)

	s.ensureHNSWMaintenance()
	s.schedulePersist()
	return built, nil
}

func (s *Service) ensureHNSWMaintenance() {
	s.hnswMaintOnce.Do(func() {
		release, accepted := s.retainBackground()
		if !accepted {
			return
		}
		// The service owner's cancellation is the loop's only exit; its
		// enrolled ticket is what Close's quiescence waits for.
		ctx := s.lifecycleCtx

		interval := envDurationMs("NORNICDB_HNSW_MAINT_INTERVAL_MS", 30_000)
		minRebuildInterval := envDurationSec("NORNICDB_HNSW_MIN_REBUILD_INTERVAL_SEC", 60)
		rebuildRatio := envFloat("NORNICDB_HNSW_TOMBSTONE_REBUILD_RATIO", 0.50)
		maxOverhead := envFloat("NORNICDB_HNSW_MAX_TOMBSTONE_OVERHEAD_FACTOR", 2.0)
		enabled := envutil.GetBoolStrict("NORNICDB_HNSW_REBUILD_ENABLED", true)

		ticker := time.NewTicker(interval)
		go func() {
			defer release()
			defer ticker.Stop()
			for {
				select {
				case <-ticker.C:
					if !enabled {
						continue
					}
					if s.buildInProgress.Load() {
						continue
					}
					s.recordLifetimeOutcome("HNSW maintenance", s.maybeRebuildHNSW(ctx, rebuildRatio, maxOverhead, minRebuildInterval))
				case <-ctx.Done():
					return
				}
			}
		}()
	})
}

func (s *Service) maybeRebuildHNSW(ctx context.Context, tombstoneRatioThreshold, maxOverheadFactor float64, minInterval time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if minInterval <= 0 {
		minInterval = 60 * time.Second
	}

	last := time.Unix(s.hnswLastRebuildUnix.Load(), 0)
	if !last.IsZero() && time.Since(last) < minInterval {
		return nil
	}
	s.hnswMu.RLock()
	old := s.servingHNSW()
	s.hnswMu.RUnlock()
	if old == nil {
		return nil
	}

	// Derive rebuild condition from a single read lock on the index.
	old.mu.RLock()
	total := len(old.nodeLevel)
	live := old.liveCount
	old.mu.RUnlock()
	if total == 0 || live <= 0 {
		return nil
	}

	deleted := total - live
	ratio := float64(deleted) / float64(total)
	overhead := float64(total) / float64(live)
	if ratio <= tombstoneRatioThreshold && overhead <= maxOverheadFactor {
		return nil
	}

	jobCtx, finish, ok := s.reserveHNSWRebuild(ctx, old)
	if !ok {
		return nil
	}
	defer finish()
	ctx = jobCtx
	if !s.hnswRebuildInFlight.CompareAndSwap(false, true) {
		return nil
	}
	s.indexMu.Lock()
	s.hnswRebuildOverlay.Reset()
	s.indexMu.Unlock()
	defer func() {
		s.indexMu.Lock()
		s.hnswCatchUp.end()
		s.hnswRebuildInFlight.Store(false)
		s.hnswRebuildOverlay.Reset()
		s.indexMu.Unlock()
	}()

	s.mu.RLock()
	vfs := s.vectorFileStore
	vi := s.vectorIndex
	fulltext := s.fulltext()
	s.mu.RUnlock()

	rebuilt, _, err := s.buildHNSWSnapshot(ctx, old.dimensions, old.config, vi, vfs, s.hnswBuildLexicalSeedHints(fulltext, old.config.M))
	if err != nil {
		return err
	}
	coordinates := rebuilt.construction
	defer func() { s.recordLifetimeOutcome("HNSW construction coordinates", coordinates.Close()) }()
	if err := ctx.Err(); err != nil {
		return err
	}

	// Catch up with the mutations that arrived while the graph was rebuilt,
	// as for the initial build; the old graph keeps serving meanwhile. Applying
	// a recorded vector the store snapshot already held is idempotent. This
	// returns holding pipelineMu and indexMu with the catch-up finished.
	s.beginHNSWCatchUp(rebuilt)
	if err := s.lockForHNSWPublication(ctx); err != nil {
		return err
	}
	defer s.pipelineMu.Unlock()
	s.hnswMu.RLock()
	currentIsOld := s.servingHNSW() == old && ctx.Err() == nil
	s.hnswMu.RUnlock()
	if !currentIsOld {
		s.indexMu.Unlock()
		return nil
	}

	coordinates.publish(s.getVectorLookup())
	// Publication owns pipelineMu before indexMu and hnswMu, matching
	// retirement and strategy changes. The shared cache owner needs no relock.
	s.hnswMu.Lock()
	published := s.servingHNSW() == old && ctx.Err() == nil
	if published {
		s.publishVectorServing(func() {
			s.hnswIndex = rebuilt
			s.hnswLastRebuildUnix.Store(time.Now().Unix())
			s.hnswMu.Unlock()
			s.cacheDerivedVectorPipelineLocked(nil)
		}, false)
	} else {
		s.hnswMu.Unlock()
	}
	s.indexMu.Unlock()
	if published {
		s.logPrintf("🔍 HNSW index rebuilt: vectors=%d tombstone_ratio=%.2f", rebuilt.Size(), rebuilt.TombstoneRatio())
	}

	return nil
}
