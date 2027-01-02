package search

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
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
	live    *livePopulationProof // mutations share indexMu; lifecycle also holds persistRunMu
	// textSettings are those the last build began with.
	textSettings string
	// saveFailed says that a file of the build's saves, or of a later save, could not
	// be written. Guarded by persistRunMu.
	saveFailed bool
	retired    []string
	// savesAfterwards is set, under buildMu, by a build that becomes ready before it
	// saves (savesAfterReady).
	savesAfterwards bool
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
// SourceStamp, VectorDigest and TextDigest, when set, say which database source,
// which vector tuple and which text file it equals: then a start takes the files as
// they are. Without them it compares the files with the stored nodes
// (saved_population.go). TextSettings and GraphSettings are the settings of the build
// that made the text and what is over the vectors, whatever the settings file beside
// them says.
// Payload integrity belongs to each existing loader, not this certificate.
type populationRecord struct {
	Complete       bool
	SourceStamp    string
	VectorSettings string
	VectorDigest   string
	// An empty population may have no vector tuple at all. Recording that
	// state avoids constructing one with an arbitrary dimension just to save it.
	NodeVectorsAbsent bool
	TextDigest        string
	TextSettings      string
	GraphSettings     string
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
	compared           bool // the files were compared: they stay fit for the next start
	previous           populationRecord
	baseline           populationRecord
	schemaRevision     uint64
	certificate        populationRecord
	durableNodes       *storage.PublishedEntityChanges
	sourceCut          storage.PublishedEntityCut
	sourcePolicy       string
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
	record, _, err := readPopulationRecord(s.savedRecordPath(), s.savedFiles)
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
	path := s.savedRecordPath()
	record, exists, err := readPopulationRecord(path, s.savedFiles)
	if err != nil || !exists || record.SourceStamp == "" {
		return err
	}
	record.SourceStamp, record.VectorDigest, record.TextDigest = "", "", ""
	record.NodeVectorsAbsent = false
	return s.savedFiles.save(path, &record)
}

// savedTextDigest names the file that holds the text index as it is. It is empty
// when there is none.
func (s *Service) savedTextDigest() string {
	if index, ok := s.fulltext().(*FulltextIndexV2); ok {
		return index.savedDigest()
	}
	return ""
}

// savesAfterReady reports whether a build becomes ready before it saves. A store
// without vectors does: its text is all there is to save, and a start with saved
// indexes must not make it wait longer for that than one without.
func (s *Service) savesAfterReady() bool {
	return s.persistEnabled.Load() && s.EmbeddingCount() == 0 && s.fulltext().Count() > 0 && s.savedTextDigest() == ""
}

// recordSaveOutcome records the outcome of writing one file of a save. After a
// failure the record of the files is not completed: the file of an earlier save may
// lie beside those of this one. Caller holds persistRunMu.
func (s *Service) recordSaveOutcome(operation string, err error) {
	s.population.saveFailed = s.population.saveFailed || err != nil
	s.recordLifetimeOutcome(operation, err)
}

// completeSavedRecord completes the record that a build left incomplete, because it
// saves only now or could not write a file. Caller holds persistRunMu and has saved
// the files.
func (s *Service) completeSavedRecord() {
	if s.population.saveFailed || s.population.work != nil || s.population.state.Load() != populationComplete {
		return
	}
	path := s.savedRecordPath()
	record, exists, err := readPopulationRecord(path, s.savedFiles)
	if err != nil || !exists || record.Complete {
		return
	}
	err = s.savedFiles.save(path, &populationRecord{Complete: true, VectorSettings: s.vectorSourcePolicy(), TextSettings: s.population.textSettings, GraphSettings: ivfHNSWGenerationSettings()})
	s.recordLifetimeOutcome("search population record save", err)
	savedFileStep("record completed")
}

// certifySavedPopulation names the saved files after proving equality with
// one pinned source. A regular save only checks a complete bounded delta.
// At shutdown the stopped service can verify its full projection if needed.
func (s *Service) certifySavedPopulation(ctx context.Context, fence populationSaveFence) error {
	if s.population.saveFailed || s.population.work != nil || s.population.state.Load() != populationComplete ||
		s.IndexRevision() != fence.revision || s.indexMemoryBudgetConfigured() {
		return nil
	}
	closing := s.population.closing
	if !closing {
		// Persist already holds persistRunMu. A build acquires buildMu first,
		// so certification must decline an overlapping build without waiting.
		if fence.proof == nil || !s.buildMu.TryRLock() {
			return nil
		}
		defer s.buildMu.RUnlock()
	}
	path := s.savedRecordPath()
	record, exists, err := readPopulationRecord(path, s.savedFiles)
	if isRejectedCheckpoint(err) || (!exists && err == nil) {
		return nil
	}
	if err != nil || !record.Complete {
		return err
	}
	textDigest := s.savedTextDigest()
	if s.bm25Enabled.Load() && textDigest == "" {
		return nil
	}
	s.mu.RLock()
	vectors := s.vectorFileStore
	_, vectorPath, _ := s.persistencePathsLocked()
	noVectors := s.embeddingCountLocked() == 0
	s.mu.RUnlock()
	if vectors == nil && s.fulltext().Count() > 0 {
		return nil // The standalone BM25 checkpoint has no hit labels or types.
	}
	vectorDigest := ""
	if vectors != nil {
		vectors.mu.RLock()
		vectorDigest = vectors.checkpointDigest
		vectors.mu.RUnlock()
		if vectorDigest == "" {
			return nil
		}
	}
	vectorsAbsent := s.vectorEnabled.Load() && vectors == nil && noVectors && vectorPath != "" && s.vectorStorageMode != "memory"
	if s.vectorEnabled.Load() && vectorDigest == "" && !vectorsAbsent {
		return nil
	}
	schemaRevision, err := storage.ReadSchemaRevision(s.engine)
	if err != nil {
		return err
	}
	var view storage.ReadSnapshotView
	if closing {
		view, err = storage.OpenReadSnapshot(ctx, s.engine)
	} else {
		view, err = storage.OpenPublishedEntitySnapshot(ctx, s.engine, false)
	}
	if errors.Is(err, storage.ErrReadSnapshotUnsupported) {
		return nil
	}
	if err != nil {
		return err
	}
	defer view.Close()
	settings := s.currentSearchBuildSettings()
	policy := s.vectorSourcePolicy()
	publishedView, native := view.(storage.PublishedEntitySnapshot)
	proof := fence.proof
	verifiedDelta := false
	if proof != nil && native && proof.settings.TextSettings == settings.BM25 && proof.settings.VectorSettings == policy {
		sourcePolicy, err := storage.ReadNodeIndexPolicyStamp(ctx, view, s.vectorEnabled.Load())
		if err != nil && !errors.Is(err, storage.ErrReadSnapshotUnsupported) {
			return err
		}
		if sourcePolicy != "" && sourcePolicy == proof.sourcePolicy {
			verifiedDelta, err = s.verifyPopulationChanges(ctx, publishedView, fence)
			if err != nil && !errors.Is(err, storage.ErrReadSnapshotUnsupported) {
				return err
			}
		}
	}
	if !closing && !verifiedDelta {
		return nil
	}
	stamp, err := s.vectorSourceStamp(ctx, view)
	if err != nil || stamp == "" {
		return err
	}
	recordMatches := record.admits(stamp) && record.TextDigest == textDigest && record.VectorDigest == vectorDigest &&
		record.NodeVectorsAbsent == vectorsAbsent && record.TextSettings == settings.BM25 && record.VectorSettings == policy
	if !verifiedDelta {
		// A stopped service may have lost its incremental proof. Confirm
		// both directions of equality against the settled population.
		if !recordMatches {
			if vectors != nil {
				s.indexMu.RLock()
				tables := s.vectorNodeTablesLocked()
				valid := vectors.recordsItsVectors(&tables)
				s.indexMu.RUnlock()
				if !valid {
					return nil
				}
			}
			equal, err := s.savedProjectionEqualsSource(ctx, view)
			if err != nil || !equal {
				return err
			}
		}
		current, err := s.vectorSourceStamp(ctx, nil)
		if err != nil || current != stamp {
			return err
		}
	}
	schemaNow, err := storage.ReadSchemaRevision(s.engine)
	if err != nil {
		return err
	}
	if s.IndexRevision() != fence.revision || schemaNow != schemaRevision || s.vectorSourcePolicy() != policy {
		return nil
	}
	if verifiedDelta {
		s.indexMu.RLock()
		stable := s.populationFenceHoldsLocked(fence) && s.requireNoPendingPopulationWrites()
		s.indexMu.RUnlock()
		if !stable {
			return nil
		}
	}
	if !recordMatches {
		record.SourceStamp = stamp
		record.VectorSettings = policy
		record.VectorDigest = vectorDigest
		record.NodeVectorsAbsent = vectorsAbsent
		record.TextSettings = settings.BM25
		record.TextDigest = textDigest
		if err := s.savedFiles.save(path, &record); err != nil {
			return err
		}
		savedFileStep("population certified")
	}
	if verifiedDelta {
		s.advancePopulationProof(fence, publishedView.PublishedCut())
	}
	return nil
}

// savedProjectionEqualsSource validates both directions of equality without
// retaining another collection of node bodies. Each matching stored hit must
// account for one of the indexed IDs, including deletions or missed delivery.
func (s *Service) savedProjectionEqualsSource(ctx context.Context, view storage.ReadSnapshotView) (bool, error) {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	equal := true
	matched := 0
	skipped, err := iterateBuildNodes(ctx, view, func(node *storage.Node) bool {
		equal = s.nodeIndexedAsStoredLocked(node)
		if equal && s.nodeIndexedLocked(string(node.ID)) {
			matched++
		}
		return equal
	}, func(storage.NodeID) {})
	return err == nil && skipped == 0 && equal && matched == len(s.nodeLabels), err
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
	return v.hasNodeMetadataLocked()
}

func (v *VectorFileStore) hasNodeMetadataLocked() bool {
	return v.nodeMetadataPersisted && v.nodeTypesPersisted
}

// recordsItsVectors reports whether the store and its associations name the same
// vectors: each is recorded for the node its key names, that node is known, and
// nothing else is recorded. Only then can the store be compared node by node.
// Indexing a node again, or removing it, takes away the vectors recorded for it:
// one recorded under another node would be lost to its own, and one recorded
// nowhere would stay for good. A loaded store owns the tables until the service
// takes them. The live service can then supply them while holding indexMu.
func (v *VectorFileStore) recordsItsVectors(tables *vectorNodeTables) bool {
	v.mu.RLock()
	defer v.mu.RUnlock()
	if tables == nil {
		tables = v.tables
	}
	if tables == nil {
		return false
	}
	nodeLabels, nodeNamedVectors, nodePropertyVectors, nodeChunkVectors := tables.Labels, tables.Named, tables.Properties, tables.Chunks
	recorded := 0
	for _, keys := range nodeNamedVectors {
		recorded += len(keys)
	}
	for _, keys := range nodePropertyVectors {
		recorded += len(keys)
	}
	for _, keys := range nodeChunkVectors {
		recorded += len(keys)
	}
	if !v.hasNodeMetadataLocked() || recorded != len(v.idToOrdinal) {
		return false
	}
	for key := range v.idToOrdinal {
		entry, ok := decodeVectorEntryKey(key)
		if _, known := nodeLabels[entry.NodeID]; !ok || !known {
			return false
		}
		switch entry.Kind {
		case vectorEntryNamed:
			ok = nodeNamedVectors[entry.NodeID][entry.Name] == key
		case vectorEntryProperty:
			ok = nodePropertyVectors[entry.NodeID][entry.Name] == key
		default:
			keys := nodeChunkVectors[entry.NodeID]
			ok = entry.Chunk < len(keys) && keys[entry.Chunk] == key || slices.Contains(keys, key)
		}
		if !ok {
			return false
		}
	}
	return true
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
	schemaRevision, err := storage.ReadSchemaRevision(s.engine)
	if err != nil {
		return err
	}
	if current != w.baseline.SourceStamp || schemaRevision != w.schemaRevision || s.vectorSourcePolicy() != w.baseline.VectorSettings {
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
		if path := s.savedRecordPath(); path != "" {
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

// savedRecordPath is where the record of the saved population is: the one the
// next start reads, also while a build writes to private destinations.
func (s *Service) savedRecordPath() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return populationRecordPath([3]string{s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath})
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
	s.retirePopulationProof()
	s.mu.RLock()
	paths := [3]string{s.fulltextIndexPath, s.vectorIndexPath, s.hnswIndexPath}
	s.mu.RUnlock()
	w := &populationArtifacts{canonical: paths, restart: s.population.state.Load() == populationFailed}
	s.population.state.Store(populationIncomplete)
	s.population.active.Store(true)
	s.population.work = w
	s.population.savesAfterwards = false
	s.population.saveFailed = false
	if !s.persistEnabled.Load() {
		return nil
	}
	w.record = populationRecordPath(paths)
	if w.record == "" {
		return nil
	}
	s.removeLeftPopulations(paths)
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

const privatePopulationPrefix = ".search-population-"

// privatePopulations are the private destinations that services of this process hold.
var privatePopulations sync.Map

// removeLeftPopulations removes the private destinations beside paths that no service
// holds. A process that was killed left them: one process at a time has the store.
func (s *Service) removeLeftPopulations(paths [3]string) {
	for i, path := range paths {
		parent := filepath.Dir(path)
		if path == "" || slices.ContainsFunc(paths[:i], func(p string) bool { return p != "" && filepath.Dir(p) == parent }) {
			continue
		}
		entries, err := security.ReadRootedDir(parent)
		if err != nil {
			continue // there is nothing yet, or the build reports it when it saves
		}
		for _, entry := range entries {
			dir := filepath.Join(parent, entry.Name())
			if _, held := privatePopulations.Load(dir); held || !entry.IsDir() || !strings.HasPrefix(entry.Name(), privatePopulationPrefix) {
				continue
			}
			if err := security.RemoveAllRootedPath(dir); err != nil {
				s.logPrintf("Search: remove the files %s of a build that was cut off: %v", dir, err)
			}
		}
	}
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
	defer s.mu.Unlock()
	s.emptyIndexesLocked(true)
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
			dir, err = os.MkdirTemp(parent, privatePopulationPrefix)
			if err != nil {
				return s.populationDestinationError(w, p, err)
			}
			privatePopulations.Store(dir, true)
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
// build saved its population before (finishBuildWithFinalPersist), or saves it
// afterwards. pending marks
// a build that leaves its sequence, and so the population, to the build waiting
// behind it. Caller owns buildMu.
func (s *Service) finishPopulationPersistence(ctx context.Context, buildErr error, pending, savesAfterwards bool) error {
	buildErr = errors.Join(buildErr, s.populationContextError(ctx))
	w := s.population.work
	if w == nil {
		return buildErr
	}
	s.persistRunMu.Lock()
	defer s.persistRunMu.Unlock()
	buildErr = errors.Join(buildErr, s.populationContextError(ctx))
	published := false
	defer func() {
		s.mu.Lock()
		s.population.paths = [3]string{}
		s.mu.Unlock()
		s.population.retired = append(s.population.retired, w.dirs...)
		if published {
			s.cleanupPopulationArtifacts(false)
		}
		if w.durableNodes != nil {
			w.durableNodes.Close()
		}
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
				w.certificate.NodeVectorsAbsent = false
			} else {
				w.certificate.NodeVectorsAbsent = s.vectorEnabled.Load() && w.canonical[1] != "" &&
					s.vectorStorageMode != "memory" && s.embeddingCountLocked() == 0
			}
			s.mu.RUnlock()
			s.indexMu.RUnlock()
			w.certificate.TextDigest = s.savedTextDigest()
		}
		// A build that saves later leaves the files of an earlier save, if it has
		// compared them. Else, and if a file could not be written, a later save
		// completes the record.
		w.certificate.Complete = (!savesAfterwards || w.compared) && !s.population.saveFailed
		w.certificate.VectorSettings = s.vectorSourcePolicy()
		w.certificate.TextSettings = s.population.textSettings
		w.certificate.GraphSettings = ivfHNSWGenerationSettings()
		buildErr = s.savedFiles.save(stagedRecord, &w.certificate)
		if buildErr == nil {
			buildErr = s.publishPopulationArtifacts(ctx, w)
			published = buildErr == nil
		}
		if published && w.certificate.Complete && w.certificate.SourceStamp != "" &&
			w.durableNodes != nil && w.sourceCut.Valid() && w.sourcePolicy != "" {
			w.durableNodes.Advance(w.sourceCut)
			s.indexMu.Lock()
			s.population.live = &livePopulationProof{
				source: w.durableNodes, cut: w.sourceCut, sourcePolicy: w.sourcePolicy, settings: w.certificate,
			}
			s.indexMu.Unlock()
			w.durableNodes = nil
		}
	}
	if buildErr != nil || pending {
		s.population.state.Store(populationFailed)
	} else {
		s.population.state.Store(populationComplete)
	}
	return buildErr
}

// savedFileHook, set by tests only, runs after each step of a save.
var savedFileHook func(step string)

func savedFileStep(step string) {
	if savedFileHook != nil {
		savedFileHook(step)
	}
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
		savedFileStep("published " + m.target)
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

// cleanupPopulationArtifacts removes the private destinations of ended builds, once
// the service works on published files or has released them (closing). Where an open
// file cannot be removed, a search that still reads one keeps its folder until then.
// Caller holds persistRunMu.
func (s *Service) cleanupPopulationArtifacts(closing bool) {
	s.population.retired = slices.DeleteFunc(s.population.retired, func(dir string) bool {
		err := security.RemoveAllRootedPath(dir)
		if err != nil && !closing {
			return false
		}
		if err != nil {
			s.logPrintf("Search: remove unpublished population %s: %v", dir, err)
		}
		s.savedFiles.forget(dir)
		privatePopulations.Delete(dir)
		return true
	})
}
