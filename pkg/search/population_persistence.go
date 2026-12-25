package search

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/security"
)

const (
	populationUnopened uint32 = iota // retain the existing pre-build live-ingestion contract
	populationIncomplete
	populationComplete
	populationFailed
)

// populationPersistence owns source completeness and checkpoint publication.
// A positive count, readiness, or a successful individual replay is not proof
// that a population may replace the saved sources. BuildMu owns work; the
// persistence mutex serializes path changes, checkpoint I/O and Close.
type populationPersistence struct {
	// closing is set while the service, all its work done, saves for the last time
	// (closeResources).
	closing bool
	state   atomic.Uint32
	active  atomic.Bool
	paths   [3]string // private writer destinations, guarded by Service.mu
	work    *populationArtifacts
	retired []string
}

// Reads retain the configured paths, including relationship and ANN restores.
// Only population writers and a new vector store use private destinations.
// Caller holds Service.mu.
func (s *Service) persistencePathsLocked() (string, string, string) {
	if p := s.population.paths; p != [3]string{} {
		return p[0], p[1], p[2]
	}
	return s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath
}

// populationRecord is the saved population's source certificate. Complete
// says the artifact set was published; VectorSettings says under which policy.
// SourceStamp and VectorDigest, when set, say which database source and which
// vector tuple it equals: then a start takes the files as they are. Without them
// it compares the files with the stored nodes (saved_population.go).
// Payload integrity belongs to each existing loader, not this certificate.
type populationRecord struct {
	Complete       bool
	SourceStamp    string
	VectorSettings string
	VectorDigest   string
}

// admits is the sole database-source equality decision for saved populations.
func (record populationRecord) admits(stamp string) bool {
	return record.Complete && stamp != "" && record.SourceStamp == stamp
}

type populationArtifacts struct {
	canonical, working [3]string // BM25, vectors, HNSW
	dirs               []string
	record             string
	restart            bool
	prepared           bool
	previous           populationRecord
	baseline           populationRecord
	certificate        populationRecord
}

// readPopulationRecord is shared by first live admission, build admission and
// background persistence. A missing record supplies no source authority.
func readPopulationRecord(path string, files *savedFiles) (populationRecord, bool, error) {
	var record populationRecord
	if path == "" {
		return record, false, nil
	}
	f, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if os.IsNotExist(err) {
		return record, false, nil
	}
	if err != nil {
		return record, false, err
	}
	err = files.decode(f.File, path, &record)
	closeErr := f.Close()
	if err != nil {
		var pathErr *os.PathError
		if errors.As(err, &pathErr) {
			return record, true, errors.Join(err, closeErr)
		}
		return record, true, rejectVectorCheckpoint(err)
	}
	return record, true, closeErr
}

func (s *Service) savedPopulationSource() (populationRecord, error) {
	if work := s.population.work; work != nil {
		return work.previous, nil
	}
	s.mu.RLock()
	path := populationRecordPath([3]string{s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath})
	s.mu.RUnlock()
	record, _, err := readPopulationRecord(path, s.savedFiles)
	if isRejectedCheckpoint(err) {
		return populationRecord{}, nil
	}
	return record, err
}

// withdrawSourceStamp runs before changed text is saved outside a build. That text
// is newer than the population the certificate names. Should the machine lose the
// writes behind it, the database would equal the certificate again, and the text
// would be taken for the database's own. (The vectors are named by their digest,
// which a save of other vectors no longer matches.)
func (s *Service) withdrawSourceStamp() error {
	if s.population.work != nil {
		return nil
	}
	s.mu.RLock()
	path := populationRecordPath([3]string{s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath})
	s.mu.RUnlock()
	record, exists, err := readPopulationRecord(path, s.savedFiles)
	if err != nil || !exists || record.SourceStamp == "" {
		return err
	}
	record.SourceStamp, record.VectorDigest = "", ""
	return s.savedFiles.save(path, &record)
}

func vectorCheckpointMatches(store *VectorFileStore, digest string) bool {
	if store == nil || digest == "" {
		return false
	}
	store.mu.RLock()
	defer store.mu.RUnlock()
	return store.checkpointDigest == digest
}

// vectorStoreSourceAdmitted is the one admission decision for a loaded vector
// tuple: its own integrity is established by the loader; this decides whether
// it is this database's projection under this producer policy.
func (s *Service) vectorStoreSourceAdmitted(store *VectorFileStore, stamp string) (bool, error) {
	record, err := s.savedPopulationSource()
	if err != nil {
		return false, err
	}
	if !record.admits(stamp) || record.VectorSettings != s.vectorSourcePolicy() || !vectorCheckpointMatches(store, record.VectorDigest) {
		return false, nil
	}
	return store.hasNodeMetadata(), nil
}

// hasNodeMetadata reports whether the store holds the associations of its
// vectors, all kinds of them.
func (v *VectorFileStore) hasNodeMetadata() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	return v.nodeMetadataPersisted && v.nodeTypesPersisted
}

// recordsOwnKeys reports whether every vector recorded for a node is one of the
// store's and that node's own. Indexing a node again removes the vectors recorded
// for it, so a file that records a vector under another node would take that
// node's vector away.
func (v *VectorFileStore) recordsOwnKeys() bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	recorded := 0
	for _, keys := range v.nodeNamedVectors {
		recorded += len(keys)
	}
	for _, keys := range v.nodePropertyVectors {
		recorded += len(keys)
	}
	for _, keys := range v.nodeChunkVectors {
		recorded += len(keys)
	}
	for key := range v.idToOrdinal {
		if vectorRecordedForItsNode(key, v.nodeNamedVectors, v.nodePropertyVectors, v.nodeChunkVectors) {
			recorded--
		}
	}
	return recorded == 0
}

// bindPopulationSource binds a completed baseline and replay only when its
// source and producer policies still equal the captured admission. Changed or
// unsupported sources finish without a restart certificate; there is no scan
// retry and no partial prefix is called complete.
func (s *Service) bindPopulationSource(ctx context.Context) error {
	w := s.population.work
	if w == nil || w.baseline.SourceStamp == "" {
		return nil
	}
	current, err := s.vectorSourceStamp(ctx, nil)
	if err != nil {
		return err
	}
	if current != w.baseline.SourceStamp || s.vectorSourcePolicy() != w.baseline.VectorSettings {
		return nil
	}
	w.certificate = w.baseline
	return nil
}

func (s *Service) populationCanPersist() bool {
	if s.lifecycleCtx.Err() != nil && !s.population.closing {
		return false
	}
	state := s.population.state.Load()
	return state == populationUnopened || state == populationComplete
}

func (s *Service) populationContextError(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.lifecycleCtx.Err()
}

// populationMaySave runs with persistRunMu held. A new service may receive
// live writes before BuildIndexes; those writes cannot make an interrupted
// on-disk population complete or replace its last committed checkpoint, nor
// replace a complete one, which the build still has to open.
func (s *Service) populationMaySave() bool {
	if s.population.state.Load() == populationUnopened {
		s.mu.RLock()
		path := populationRecordPath([3]string{s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath})
		s.mu.RUnlock()
		if path != "" {
			record, exists, err := readPopulationRecord(path, s.savedFiles)
			if err != nil || (exists && !record.Complete) {
				s.population.state.Store(populationFailed)
			} else if exists {
				return false
			}
		}
	}
	return s.populationCanPersist()
}

func populationRecordPath(paths [3]string) string {
	p := searchBuildSettingsPath(paths[0], paths[1], paths[2])
	if p == "" {
		return ""
	}
	return p + ".population"
}

func (s *Service) beginPopulationPersistence() error {
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	s.mu.RLock()
	paths := [3]string{s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath}
	s.mu.RUnlock()
	w := &populationArtifacts{canonical: paths, restart: s.population.state.Load() == populationFailed}
	s.population.state.Store(populationIncomplete)
	s.population.active.Store(true)
	s.population.work = w
	if !s.persistEnabled.Load() {
		return nil
	}
	w.record = populationRecordPath(paths)
	if w.record == "" {
		return nil
	}
	record, exists, err := readPopulationRecord(w.record, s.savedFiles)
	if err != nil {
		if !isRejectedCheckpoint(err) {
			return s.populationDestinationError(w, w.record, err)
		}
		w.restart = true
	} else {
		w.restart = w.restart || (exists && !record.Complete)
		w.previous = record
	}
	// The previous files remain untouched. This completion record makes an
	// interrupted replacement inadmissible even when its files are nonempty.
	return s.populationDestinationError(w, w.record, s.savedFiles.save(w.record, &populationRecord{}))
}

// populationDestinationError records a failed explicit-disk admission when the
// build cannot prepare the vector destination and has no open store to report.
// A separate fulltext or HNSW destination still reports through build status.
// Callers hold buildMu so live writes cannot replace the store during this check.
func (s *Service) populationDestinationError(w *populationArtifacts, path string, err error) error {
	vectorPath := w.canonical[1]
	if err == nil || s.vectorStorageMode != "disk" || !s.vectorEnabled.Load() ||
		vectorPath == "" || filepath.Dir(path) != filepath.Dir(vectorPath) {
		return err
	}
	s.mu.RLock()
	hasVectorStore := s.vectorFileStore != nil
	s.mu.RUnlock()
	if !hasVectorStore {
		s.vectorStorageTransition("error", err.Error())
	}
	return err
}

func (s *Service) resetIncompletePopulation() {
	w := s.population.work
	if w == nil || !w.restart {
		return
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	s.mu.Lock()
	s.closeVectorFileStoreLocked()
	if s.vectorIndex != nil {
		s.vectorIndex.Clear()
	}
	clear(s.nodeLabels)
	clear(s.nodeTypes)
	s.documentKinds.reset()
	clear(s.nodeNamedVector)
	clear(s.nodePropVector)
	clear(s.nodeChunkVectors)
	clear(s.nodeChunkSpans)
	s.mu.Unlock()
	s.fulltext().Clear()
}

// preparePopulationArtifacts runs after saved-source admission and before any
// replacement scan/save. The tuple owner copies vectors and metadata into a
// private destination; scans and intermediate saves do not replace the saved
// population. Final publication binds the resulting tuple to its certificate.
func (s *Service) preparePopulationArtifacts() error {
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	w := s.population.work
	if w == nil || w.record == "" || !s.persistEnabled.Load() {
		return nil
	}
	parents := map[string]string{}
	for i, p := range w.canonical {
		if p == "" {
			continue
		}
		parent := filepath.Dir(p)
		dir := parents[parent]
		if dir == "" {
			if err := security.EnsureRootedParent(p, 0o755); err != nil {
				return s.populationDestinationError(w, p, err)
			}
			var err error
			dir, err = os.MkdirTemp(parent, ".search-population-")
			if err != nil {
				return s.populationDestinationError(w, p, err)
			}
			parents[parent] = dir
			w.dirs = append(w.dirs, dir)
		}
		w.working[i] = filepath.Join(dir, filepath.Base(p))
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	s.mu.RLock()
	vfs := s.vectorFileStore
	s.mu.RUnlock()
	// The vector owner relocates its complete tuple, instead of redirecting
	// metadata while continuing to write the committed payload elsewhere.
	if vfs != nil && w.working[1] != "" {
		if err := vfs.relocateCheckpoint(w.working[1]); err != nil {
			return err
		}
	}
	s.mu.Lock()
	s.population.paths = w.working
	s.mu.Unlock()
	w.prepared = true
	return nil
}

// finishPopulationPersistence publishes the files the build saved, with their
// certificate, to the paths the next start reads. It saves nothing itself: the
// build saved its population before (finishBuildWithFinalPersist). pending marks
// a build that leaves its sequence, and so the population, to the build waiting
// behind it. Caller owns buildMu.
func (s *Service) finishPopulationPersistence(ctx context.Context, buildErr error, pending bool) error {
	buildErr = errors.Join(buildErr, s.populationContextError(ctx))
	w := s.population.work
	if w == nil {
		return buildErr
	}
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	buildErr = errors.Join(buildErr, s.populationContextError(ctx))
	defer func() {
		s.mu.Lock()
		s.population.paths = [3]string{}
		s.mu.Unlock()
		s.population.retired = append(s.population.retired, w.dirs...)
		s.population.work = nil
		s.population.active.Store(false)
	}()
	if buildErr == nil && !pending && s.persistEnabled.Load() && w.prepared {
		// The completion record rolls back with the non-vector artifacts. The
		// vector tuple publishes atomically through its own recovery owner; if
		// later publication fails, its digest mismatch forces a complete rebuild.
		stagedRecord := populationRecordPath(w.working)
		// Source equality was checked while the population snapshot was pinned,
		// before persistence. No replay can silently extend that authority:
		// applyBuildWrite clears the certificate, and what is still queued is
		// installed only after this publication. Bind the tuple actually saved
		// by the completed build only after all successful saves.
		if w.certificate.SourceStamp != "" {
			s.indexMu.RLock()
			s.mu.RLock()
			if vfs := s.vectorFileStore; vfs != nil {
				vfs.mu.RLock()
				w.certificate.VectorDigest = vfs.checkpointDigest
				vfs.mu.RUnlock()
			}
			s.mu.RUnlock()
			s.indexMu.RUnlock()
		}
		w.certificate.Complete = true
		w.certificate.VectorSettings = s.vectorSourcePolicy()
		buildErr = s.savedFiles.save(stagedRecord, &w.certificate)
		if buildErr == nil {
			buildErr = s.publishPopulationArtifacts(ctx, w)
		}
	}
	if buildErr != nil || pending {
		s.population.state.Store(populationFailed)
	} else {
		s.population.state.Store(populationComplete)
	}
	return buildErr
}

type populationFileMove struct {
	root                   *os.Root
	staged, target, backup string
	hadPrevious            bool
}

func (s *Service) publishPopulationArtifacts(ctx context.Context, w *populationArtifacts) (resultErr error) {
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	s.mu.RLock()
	vfs := s.vectorFileStore
	s.mu.RUnlock()
	if vfs != nil && w.working[1] != "" {
		if err := vfs.relocateCheckpoint(w.canonical[1]); err != nil {
			return err
		}
	}
	// The list names the moved files before they are moved; see savedFiles.
	undoList, err := s.adoptSavedFiles(w)
	if err != nil {
		return err
	}
	moves := []populationFileMove{}
	defer func() {
		if resultErr != nil {
			defer func() { resultErr = errors.Join(resultErr, undoList()) }()
			for i := len(moves) - 1; i >= 0; i-- {
				m := moves[i]
				resultErr = errors.Join(resultErr, m.root.Rename(m.target, m.staged))
				if m.hadPrevious {
					resultErr = errors.Join(resultErr, m.root.Rename(m.backup, m.target))
				}
			}
		}
		for _, m := range moves {
			if resultErr == nil && m.hadPrevious {
				_ = m.root.RemoveAll(m.backup)
			}
			_ = m.root.Close()
		}
	}()
	move := func(staged, target string) error {
		if staged == "" || target == "" {
			return nil
		}
		if _, err := security.RootedStat(staged); err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		parent := filepath.Dir(target)
		root, err := os.OpenRoot(parent)
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(parent, staged)
		if err != nil {
			_ = root.Close()
			return err
		}
		m := populationFileMove{root: root, staged: rel, target: filepath.Base(target), backup: rel + ".previous"}
		if _, err := root.Stat(m.target); err == nil {
			if err = root.Rename(m.target, m.backup); err != nil {
				_ = root.Close()
				return err
			}
			m.hadPrevious = true
		} else if !os.IsNotExist(err) {
			_ = root.Close()
			return err
		}
		if err := root.Rename(m.staged, m.target); err != nil {
			if m.hadPrevious {
				_ = root.Rename(m.backup, m.target)
			}
			_ = root.Close()
			return err
		}
		moves = append(moves, m)
		return nil
	}
	for i, p := range w.working {
		if p == "" {
			continue
		}
		if i == 1 {
			continue // The tuple owner published vectors and metadata together above.
		}
		if err := move(p, w.canonical[i]); err != nil {
			return err
		}
	}
	for _, bundle := range []string{"hnsw_ivf", "ivfpq"} {
		base := s.ivfpqPersistenceBasePath(w.working[1], w.working[2])
		target := s.ivfpqPersistenceBasePath(w.canonical[1], w.canonical[2])
		if base != "" {
			if err := move(filepath.Join(filepath.Dir(base), bundle), filepath.Join(filepath.Dir(target), bundle)); err != nil {
				return err
			}
		}
	}
	if err := move(searchBuildSettingsPath(w.working[0], w.working[1], w.working[2]), searchBuildSettingsPath(w.canonical[0], w.canonical[1], w.canonical[2])); err != nil {
		return err
	}
	if err := s.populationContextError(ctx); err != nil {
		return err
	}
	if err := move(populationRecordPath(w.working), w.record); err != nil {
		return err
	}
	return s.populationContextError(ctx)
}

// adoptSavedFiles makes the staged files the listed ones of the directories
// they are moved to.
func (s *Service) adoptSavedFiles(w *populationArtifacts) (undo func() error, err error) {
	undos := []func() error{}
	undo = func() error {
		var err error
		for i := len(undos) - 1; i >= 0; i-- {
			err = errors.Join(err, undos[i]())
		}
		return err
	}
	seen := map[string]bool{}
	for i, staged := range w.working {
		if staged == "" || seen[filepath.Dir(staged)] {
			continue
		}
		seen[filepath.Dir(staged)] = true
		undoOne, err := s.savedFiles.adopt(filepath.Dir(staged), filepath.Dir(w.canonical[i]))
		if err != nil {
			return nil, errors.Join(err, undo())
		}
		undos = append(undos, undoOne)
	}
	return undo, nil
}

func (s *Service) cleanupPopulationArtifacts() {
	for _, dir := range s.population.retired {
		s.savedFiles.forget(dir)
		if err := security.RemoveAllRootedPath(dir); err != nil {
			s.logPrintf("Search: remove unpublished population %s: %v", dir, err)
		}
	}
	s.population.retired = nil
}
