package search

import (
	"context"
	"errors"
	"hash/fnv"
	"maps"
	"math"
	"os"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/orneryd/nornicdb/internal/providerbatch"
	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"github.com/orneryd/nornicdb/pkg/lifecycle"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/security"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Relationship search (#1065): optional keyword (BM25) and vector search
// over relationship properties, such as the text explaining why two things
// are linked. It keeps indexes of its own, so node search is unchanged, and
// is off unless enabled (NORNICDB_SEARCH_RELATIONSHIPS_ENABLED). A search
// with SearchOptions.Relationships returns relationships, each with its type
// and both endpoints.
//
// The keyword text of a relationship is taken as a node's is, with its type
// in place of labels: the NORNICDB_SEARCH_BM25_PROPERTIES values when set,
// otherwise its type and every property. Its vectors come from the embed
// function the database supplies, which builds the text as for nodes
// (NORNICDB_EMBEDDING_PROPERTIES_INCLUDE / EXCLUDE). The keyword index is
// built from storage when the service starts; the vectors are kept in a file
// beside the BM25 index, when search indexes are persisted, so a restart
// embeds only relationships that changed.

// relationshipVectorsFileSuffix names the relationship vector file, beside
// the BM25 index file.
const relationshipVectorsFileSuffix = ".relationships"

// relationshipEmbedRetryDelay is how long the embed worker waits after the
// embed function fails (no embedder loaded yet) before trying again.
var relationshipEmbedRetryDelay = 30 * time.Second

// relationshipVectorsFormat versions the relationship vector file.
// Format 2 added each entry's chunk spans: a format 1 file is dropped, so
// its relationships are embedded again and gain them.
const relationshipVectorsFormat = 2

// RelationshipEmbedFunc embeds a relationship's text, one vector per chunk.
// It returns no vectors for a relationship with no text to embed, and an
// error when it can't embed now; the relationship is then tried again later.
type RelationshipEmbedFunc func(ctx context.Context, edge *storage.Edge) (RelationshipEmbedding, error)

// RelationshipEmbedding is a relationship's chunk vectors and where each
// chunk lies in its string properties, as a node's embedding records them.
type RelationshipEmbedding struct {
	Vectors [][]float32
	Spans   []embeddingutil.ChunkSpan
	// Model names what made the vectors (SetRelationshipModel). It is compared only if
	// both sides give a name.
	Model string
}

// ErrRelationshipSearchDisabled is returned for a relationship search on a
// database whose relationship indexing is off.
var ErrRelationshipSearchDisabled = errors.New("relationship search is not enabled")

type relationshipEntry struct {
	// Source is a hash of the type and properties the entry was indexed
	// from; vectors are embedded again when it changes.
	Source uint64
	// Vectors are the relationship's chunk embeddings, normalized; nil until
	// embedded or when it has no text to embed. They count only with their model:
	// read them through relationshipSearch.vectorsOf.
	Vectors [][]float32
	// Spans are where each chunk lies in the relationship's string
	// properties, for its chunk matches; nil when not known.
	Spans []embeddingutil.ChunkSpan
	// model hashes what made the vectors, 0 without a name. The file holds it combined
	// with Source.
	model uint64
	// embedded says that a model was asked for this text. It can have none to embed.
	embedded bool
}

type relationshipSearch struct {
	// The lifecycle lock pairs worker startup with Close's join. These
	// fields are separate from the loader's live-write ordering state.
	workerMu      sync.Mutex
	workerStarted bool
	worker        lifecycle.OnceCompletion // the worker's one completion (embedding and its saves)
	embedMu       sync.Mutex
	saveErr       error
	// staged belongs to the embedding worker. Failed saves keep the batch
	// here so retrying persistence never buys the same embeddings again.
	staged map[string]relationshipEntry

	// beforeSave is a per-service persistence barrier used by tests.
	beforeSave func()

	// Directory durability follows storage's platform-specific contract.
	// Tests can hold or fail this boundary without replacing file writes.
	syncDirectory func(string) error

	// changed advances the service's IndexRevision. It is called under mu by whoever
	// changes what a search finds: a search that sees the new revision waits for mu.
	changed func()

	mu       sync.RWMutex
	fulltext bm25Index
	entries  map[string]*relationshipEntry
	loadErr  error
	embed    RelationshipEmbedFunc
	// pending holds every relationship that lacks what completeLocked asks for, and no
	// other: setLocked, the only place that writes entries, keeps it so. Each has the
	// copy its write reported, read in place of the stored one when that isn't
	// readable yet (a buffered commit can report a write before it reads), or nil.
	pending map[string]*storage.Edge
	// policy hashes the embedding policy (SetRelationshipEmbedPolicy) into
	// every source; zero when none was set.
	policy    uint64
	selection storage.EmbeddingTextPolicy
	// workingModel names the model that works now (SetRelationshipModel), and model
	// hashes the one whose vectors count; only useWorkingModel sets it. unconfirmed
	// holds the saved vectors until a model has been asked; nothing is embedded or
	// saved before.
	workingModel func(load bool) (string, error)
	model        uint64
	unconfirmed  map[string]*relationshipEntry
	admits       func() bool // SetRelationshipEmbeddingAdmission
	wake         chan struct{}
	loaded       lifecycle.OnceCompletion // the startup load has completed
	start        sync.Once

	// While the loader (runRelationshipIndex) applies the stored
	// relationships, live writes record their IDs in live and the loader
	// leaves those IDs to them: its stored copy may be older. Guarded by mu.
	loading bool
	live    map[string]struct{}
}

type relationshipVectorsFile struct {
	Format  int
	Entries map[string]*relationshipEntry
}

// EnableRelationshipSearch turns relationship indexing on for this service,
// with embed (nil: keyword search only) for its vectors. Call it once, after
// SetFulltextProperties and SetFulltextIndexPath, then
// StartRelationshipIndex.
func (s *Service) EnableRelationshipSearch(embed RelationshipEmbedFunc) {
	if s == nil || s.relationships.Load() != nil {
		return
	}
	fulltext := NewFulltextIndexV2WithAnalyzer(s.bm25Analyzer)
	s.relationships.Store(&relationshipSearch{
		changed:  s.indexChanged,
		fulltext: fulltext,
		entries:  make(map[string]*relationshipEntry),
		embed:    embed,
		pending:  make(map[string]*storage.Edge),
		wake:     make(chan struct{}, 1),
		staged:   make(map[string]relationshipEntry),

		syncDirectory: storage.SyncDir,
	})
}

// RelationshipSearchEnabled reports whether this service indexes
// relationships.
func (s *Service) RelationshipSearchEnabled() bool {
	return s != nil && s.relationships.Load() != nil
}

// RelationshipEmbeddingCount reports how many relationships have vectors.
func (s *Service) RelationshipEmbeddingCount() int {
	rs := s.relationshipSearch()
	if rs == nil {
		return 0
	}
	rs.mu.RLock()
	defer rs.mu.RUnlock()
	count := 0
	for _, entry := range rs.entries {
		if len(rs.vectorsOf(entry)) > 0 {
			count++
		}
	}
	return count
}

func (s *Service) relationshipSearch() *relationshipSearch {
	if s == nil {
		return nil
	}
	return s.relationships.Load()
}

// StartRelationshipIndex builds the relationship keyword index from storage,
// keeping the persisted vectors of relationships that haven't changed, then
// embeds the others in the background until the service closes. It returns
// at once; searches wait for the build. A snapshot that cannot be read is
// given up; one that waits for its conversion is left untouched and reported by
// SearchRelationships and Close.
func (s *Service) StartRelationshipIndex() {
	rs := s.relationshipSearch()
	if rs == nil {
		return
	}
	rs.workerMu.Lock()
	defer rs.workerMu.Unlock()
	if s.lifecycleCtx.Err() != nil {
		return
	}
	rs.workerStarted = true
	rs.start.Do(func() {
		rs.mu.Lock()
		rs.loading, rs.live = true, make(map[string]struct{})
		rs.mu.Unlock()
		if !s.RunBackgroundTask(func() {
			rs.worker.Do(func() error { s.runRelationshipIndex(rs); return rs.saveErr })
		}) {
			rs.loaded.Do(func() error { return nil })
			rs.worker.Do(func() error { return nil })
		}
	})
}

func (s *Service) runRelationshipIndex(rs *relationshipSearch) {
	ctx := s.lifecycleCtx
	persisted, err := s.loadRelationshipVectors()
	if err != nil {
		rs.mu.Lock()
		rs.loading, rs.live = false, nil
		rs.loadErr = err
		rs.mu.Unlock()
		rs.saveErr = err
		rs.loaded.Do(func() error { return nil })
		return
	}
	seen := make(map[string]bool)
	err = storage.StreamEdgesWithFallback(ctx, s.engine, 0, func(edge *storage.Edge) error {
		seen[string(edge.ID)] = true
		s.indexRelationship(rs, edge, persisted[string(edge.ID)], true)
		return nil
	})
	if err != nil && ctx.Err() == nil {
		s.logPrintf("⚠️ Relationship search: building the index from storage failed: %v", err)
	}
	// A relationship indexed by a write during the build is kept; one only
	// in the file is gone.
	rs.mu.Lock()
	rs.loading, rs.live = false, nil
	rs.mu.Unlock()
	rs.loaded.Do(func() error { return nil })
	s.embedRelationships(ctx, rs)
}

// IndexRelationship indexes or re-indexes a relationship for relationship
// search; a no-op when it is off. During a build it is ordered with the build
// sequence (queueBuildWrite).
func (s *Service) IndexRelationship(edge *storage.Edge) {
	if rs := s.relationshipSearch(); rs != nil && edge != nil && edge.ID != "" {
		s.orderRelationshipUpdate(deferredIndexWrite{edge: edge, relationship: true}, func() {
			s.indexRelationship(rs, edge, nil, false)
		})
	}
}

// updateRelationshipNow applies a relationship-search update the build
// sequence ordered.
func (s *Service) updateRelationshipNow(write deferredIndexWrite) {
	rs := s.relationshipSearch()
	switch {
	case rs == nil:
	case write.edge != nil:
		s.indexRelationship(rs, write.edge, nil, false)
	default:
		s.removeRelationship(rs, storage.EdgeID(write.edgeID))
	}
}

func (s *Service) indexRelationship(rs *relationshipSearch, edge *storage.Edge, persisted *relationshipEntry, fromLoader bool) {
	id := string(edge.ID)
	text := s.relationshipSearchableText(edge)
	source := rs.source(edge)
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if fromLoader {
		if _, live := rs.live[id]; live {
			return
		}
	} else if rs.loading {
		rs.live[id] = struct{}{}
	}
	rs.changed()
	if text == "" {
		rs.fulltext.Remove(id)
	} else {
		rs.fulltext.IndexFields(id, text, s.relationshipSearchableFieldTexts(edge))
	}
	entry := rs.entries[id]
	if entry == nil && persisted != nil {
		if rs.workingModel == nil {
			if persisted.Source == source {
				entry = &relationshipEntry{Source: source, Vectors: persisted.Vectors, Spans: persisted.Spans, embedded: true}
				rs.setLocked(id, entry, nil)
			}
		} else if rs.embed != nil {
			if rs.unconfirmed == nil {
				rs.unconfirmed = make(map[string]*relationshipEntry)
			}
			rs.unconfirmed[id] = persisted
		}
	}
	if entry != nil && entry.Source == source && rs.completeLocked(entry) {
		return
	}
	var reported *storage.Edge
	if rs.embed != nil {
		reported = storage.CopyEdgeForEmbedding(edge, rs.selection)
	}
	rs.setLocked(id, &relationshipEntry{Source: source}, reported)
}

// WakeRelationshipEmbedding has relationship search embed its pending
// relationships now, as when an embedder has just been loaded, instead of
// after a failed attempt's retry delay; a no-op when it is off.
func (s *Service) WakeRelationshipEmbedding() {
	if rs := s.relationshipSearch(); rs != nil {
		select {
		case rs.wake <- struct{}{}:
		default:
		}
	}
}

// RemoveRelationship drops a relationship from relationship search; a no-op
// when it is off. During a build it is ordered with the build
// sequence (queueBuildWrite).
func (s *Service) RemoveRelationship(id storage.EdgeID) {
	rs := s.relationshipSearch()
	if rs == nil {
		return
	}
	s.orderRelationshipUpdate(deferredIndexWrite{edgeID: string(id), relationship: true}, func() {
		s.removeRelationship(rs, id)
	})
}

func (s *Service) removeRelationship(rs *relationshipSearch, id storage.EdgeID) {
	rs.mu.Lock()
	rs.changed()
	if rs.loading {
		rs.live[string(id)] = struct{}{}
	}
	rs.fulltext.Remove(string(id))
	delete(rs.entries, string(id))
	delete(rs.pending, string(id))
	delete(rs.unconfirmed, string(id))
	rs.mu.Unlock()
}

// SetRelationshipModel sets working, which names what makes the vectors of
// relationships and questions now; it fails while no model is loaded. Only with load may
// it load one, or wait for that: a search asks without. The vectors of a
// relationship count only if that made them. Any other relationship is embedded again.
// Set it before the relationship index starts.
func (s *Service) SetRelationshipModel(working func(load bool) (string, error)) {
	rs := s.relationshipSearch()
	if rs == nil {
		return
	}
	s.orderWithBuild(func() {
		rs.mu.Lock()
		rs.workingModel = working
		rs.mu.Unlock()
	})
}

// SetRelationshipEmbeddingAdmission sets admits, which reports whether the relationships
// of this database are embedded now. While they are not, they stay pending; what was
// embedded before is saved and found. Whoever turns the answer to yes calls
// WakeRelationshipEmbedding. Set it before the relationship index starts.
func (s *Service) SetRelationshipEmbeddingAdmission(admits func() bool) {
	rs := s.relationshipSearch()
	if rs == nil {
		return
	}
	s.orderWithBuild(func() {
		rs.mu.Lock()
		rs.admits = admits
		rs.mu.Unlock()
	})
}

func (rs *relationshipSearch) admitsEmbedding() bool {
	rs.mu.RLock()
	admits := rs.admits
	rs.mu.RUnlock()
	return admits == nil || admits()
}

func relationshipModelHash(name string) uint64 {
	if name == "" {
		return 0
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte("model\x00" + name))
	return hash.Sum64()
}

// relationshipSource hashes a relationship's type and properties, in key
// order, to tell when its embedding text may have changed.
// SetRelationshipEmbedPolicy records what selects a relationship's
// embedding text (its property lists, whether its type is included), as
// policy; a change of policy changes every relationship's source, so vectors
// saved under the earlier one are embedded again. Set it before the
// relationship index starts.
func (s *Service) SetRelationshipEmbedPolicy(policy string) {
	s.ConfigureRelationshipEmbedding(policy, storage.EmbeddingTextPolicy{})
}

// ConfigureRelationshipEmbedding selects the relationship properties retained
// in queued embedding jobs and hashed for vector reuse. Full-text indexing
// continues to use its own property policy.
func (s *Service) ConfigureRelationshipEmbedding(policy string, selection storage.EmbeddingTextPolicy) {
	selection.Include = slices.Clone(selection.Include)
	selection.Exclude = slices.Clone(selection.Exclude)
	rs := s.relationshipSearch()
	if rs == nil {
		return
	}
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(policy))
	s.orderWithBuild(func() {
		rs.mu.Lock()
		rs.policy = hash.Sum64()
		rs.selection = selection
		rs.mu.Unlock()
	})
}

// source is edge's source under the embedding policy.
func (rs *relationshipSearch) source(edge *storage.Edge) uint64 {
	rs.mu.RLock()
	policy, selection := rs.policy, rs.selection
	rs.mu.RUnlock()
	return relationshipSourceSelected(edge, selection) ^ policy
}

func relationshipSource(edge *storage.Edge) uint64 {
	return relationshipSourceSelected(edge, storage.EmbeddingTextPolicy{})
}

func relationshipSourceSelected(edge *storage.Edge, selection storage.EmbeddingTextPolicy) uint64 {
	hash := fnv.New64a()
	_, _ = hash.Write([]byte(edge.Type))
	count := len(edge.Properties)
	if len(selection.Include) != 0 {
		count = min(count, len(selection.Include))
	}
	keys := make([]string, 0, count)
	for key := range edge.Properties {
		if selection.SelectsProperty(key) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	for _, key := range keys {
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(key))
		_, _ = hash.Write([]byte{0})
		_, _ = hash.Write([]byte(propertyToString(edge.Properties[key])))
	}
	return hash.Sum64()
}

// embedRelationships embeds pending relationships until ctx ends, saving the
// vectors after each batch.
func (s *Service) embedRelationships(ctx context.Context, rs *relationshipSearch) {
	if rs.embed == nil {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-rs.wake:
		}
		_, failed := s.embedPendingRelationships(ctx, rs)
		if failed {
			// Retried after the delay, or sooner when woken: an embedder
			// was loaded (WakeRelationshipEmbedding) or there is new work.
			select {
			case <-ctx.Done():
				return
			case <-time.After(relationshipEmbedRetryDelay):
			case <-rs.wake:
			}
			select {
			case rs.wake <- struct{}{}:
			default:
			}
		}
	}
}

func (s *Service) embedPendingRelationships(ctx context.Context, rs *relationshipSearch) (changed, failed bool) {
	rs.embedMu.Lock()
	defer rs.embedMu.Unlock()
	// Persist a completed batch even when cancellation or a provider failure
	// ends its drain. No vector/count/search reader sees it before the save.
	defer func() {
		// The model can have changed since the vectors were made, also while a save
		// failed: they were kept for the next one.
		_ = rs.useWorkingModel(true)
		if rs.dropStagedOfOthers(); len(rs.staged) == 0 {
			return
		}
		rs.saveErr = s.saveRelationshipVectors(rs)
		if rs.saveErr != nil {
			failed = true
			return
		}
		changed = rs.installStaged() || changed
	}()
	if err := rs.useWorkingModel(true); err != nil {
		return false, true
	}
	rs.dropStagedOfOthers()
	if !rs.admitsEmbedding() {
		return false, false // every write wakes the worker: collect no batch for each
	}
	// A batch must finish even while writes keep arriving, otherwise its
	// staged results would never reach persistence or become searchable.
	// New writes leave a wake queued for the next batch.
	rs.mu.RLock()
	batch := slices.Collect(maps.Keys(rs.pending))
	rs.mu.RUnlock()
	again := false
	for _, id := range batch {
		if ctx.Err() != nil || !rs.admitsEmbedding() {
			break
		}
		rs.mu.Lock()
		reported, waits := rs.pending[id]
		entry, selection := rs.entries[id], rs.selection
		if entry == nil {
			delete(rs.pending, id)
		}
		rs.mu.Unlock()
		if !waits || entry == nil {
			continue
		}
		if staged, ok := rs.staged[id]; ok && staged.Source == entry.Source {
			continue // it waits for a save only
		}
		// The copy the index took is the version its entry stands for: it
		// is taken even when a read of storage would still give an older
		// version (the write not visible yet, or a stale cached copy), whose
		// vectors the entry would refuse. Storage is read only without a
		// copy that matches; a delete removed the entry and its copy, so a
		// relationship that is gone isn't embedded.
		edge := reported
		if reported == nil || rs.source(reported) != entry.Source {
			stored, err := storage.ReadEdgeForEmbedding(ctx, s.engine, storage.EdgeID(id), selection)
			if err != nil {
				// One that was reported can be there before storage shows it.
				again = again || entry.Source != 0 || !errors.Is(err, storage.ErrNotFound)
				continue
			}
			if edge = stored; rs.source(edge) != entry.Source {
				again = true // the entry or the read is behind the other
				continue
			}
		}
		// Before each request it is compared with what is stored: it can be deleted or written
		// meanwhile. Its source can't tell: it leaves out dates, for example, and how a list is split.
		superseded := false
		asking := providerbatch.WithQuestion(ctx, func() error {
			if err := storage.EmbeddingEdgeNow(ctx, s.engine, edge, selection); err != nil {
				superseded = true
				return errors.Join(providerbatch.ErrNotSent, err)
			}
			return nil
		})
		embedding, err := rs.embed(asking, edge)
		vectors := embedding.Vectors
		if superseded {
			rs.dropReported(id, reported)
			again = true // the entry or the read is behind the other
			continue
		}
		if err != nil {
			return changed, true
		}
		normalized := make([][]float32, 0, len(vectors))
		for _, vector := range vectors {
			if len(vector) > 0 {
				normalized = append(normalized, normalizeVectorCopy(vector))
			}
		}
		// Spans name chunks by index: they hold only while every chunk kept
		// its vector.
		var spans []embeddingutil.ChunkSpan
		if len(normalized) == len(vectors) {
			spans = embedding.Spans
		}
		rs.mu.Lock()
		current := rs.entries[id]
		if current != nil && current.Source == entry.Source {
			rs.staged[id] = relationshipEntry{Source: entry.Source, Vectors: normalized, Spans: spans, model: rs.nameLocked(embedding.Model), embedded: true}
		}
		rs.mu.Unlock()
		if current != nil && current.Source != entry.Source {
			// A later write re-indexed it; its own pending copy is embedded.
			s.logPrintf("Relationship search: embedding of %s superseded by a later write", id)
		}
	}
	return changed, again
}

// useWorkingModel is the one place that decides which vectors of relationships count:
// those of the model that works now, which embeds the questions too. The search, the
// worker and the save ask it when they use vectors, so it does not matter what has
// changed the model. Saved vectors that the model made for a relationship as it is now
// are taken. The vectors of any other model are given up, and their relationships are
// pending again. While no model works, the last one that did decides. With load a model
// can be loaded for the answer; a search asks without, and never waits for one.
func (rs *relationshipSearch) useWorkingModel(load bool) error {
	rs.mu.RLock()
	working := rs.workingModel
	rs.mu.RUnlock()
	if working == nil {
		return nil
	}
	name, err := working(load)
	if err != nil {
		return err
	}
	model := relationshipModelHash(name)
	rs.mu.RLock()
	same := model == rs.model && rs.unconfirmed == nil
	rs.mu.RUnlock()
	if same {
		return nil
	}
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.changed()
	rs.model = model
	for id, saved := range rs.unconfirmed {
		if entry := rs.entries[id]; entry != nil && !entry.embedded {
			for _, name := range []uint64{model, 0} {
				if saved.Source == entry.Source^name {
					rs.setLocked(id, &relationshipEntry{Source: entry.Source, Vectors: saved.Vectors, Spans: saved.Spans, model: name, embedded: true}, nil)
				}
			}
		}
	}
	rs.unconfirmed = nil
	for id, entry := range rs.entries {
		if entry.embedded && !rs.completeLocked(entry) {
			rs.setLocked(id, &relationshipEntry{Source: entry.Source}, nil)
		}
	}
	return nil
}

// nameLocked is the model that vectors are kept under. Names are compared only if both
// sides give one: without SetRelationshipModel, or from an embed function that names
// nothing, vectors have no name (0) and count with any model.
func (rs *relationshipSearch) nameLocked(name string) uint64 {
	if rs.model == 0 {
		return 0
	}
	return relationshipModelHash(name)
}

// vectorsOf returns the vectors of entry if the model in use made them, as far as both
// have a name (nameLocked). Caller holds mu.
func (rs *relationshipSearch) vectorsOf(entry *relationshipEntry) [][]float32 {
	if entry.model != 0 && rs.model != 0 && entry.model != rs.model {
		return nil
	}
	return entry.Vectors
}

// completeLocked reports whether nothing is left to do for entry: a model was asked for
// its text, and what it gave is of the model in use.
func (rs *relationshipSearch) completeLocked(entry *relationshipEntry) bool {
	return entry.embedded && len(rs.vectorsOf(entry)) == len(entry.Vectors)
}

// setLocked is the only place that writes an entry. The relationship is pending from then
// on exactly if the entry is not complete, whatever happened before, so none can be lost
// between two steps. reported is the copy to embed, nil to read it from storage. Caller
// holds mu for writing.
func (rs *relationshipSearch) setLocked(id string, entry *relationshipEntry, reported *storage.Edge) {
	if rs.embed == nil {
		// Nobody will ask what its vectors were made from: only vectors are worth keeping.
		if delete(rs.entries, id); len(rs.vectorsOf(entry)) != 0 {
			rs.entries[id] = entry
		}
		return
	}
	rs.entries[id] = entry
	if rs.completeLocked(entry) {
		delete(rs.pending, id)
		return
	}
	rs.pending[id] = reported
	rs.wakeWorker()
}

// dropReported gives up the copy that a write has reported, unless a later write has brought
// another one: the relationship is read from storage at the next attempt.
func (rs *relationshipSearch) dropReported(id string, reported *storage.Edge) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	if now, waits := rs.pending[id]; waits && now == reported {
		rs.pending[id] = nil
	}
}

func (rs *relationshipSearch) wakeWorker() {
	select {
	case rs.wake <- struct{}{}:
	default:
	}
}

// populationLocked is at least the number of relationships that a search can find.
// Caller holds mu.
func (rs *relationshipSearch) populationLocked() int {
	if rs.embed != nil {
		return len(rs.entries) // one for each
	}
	return rs.fulltext.Count() + len(rs.entries)
}

// installStaged publishes embedded vectors that are saved. Whether they are of the model
// in use is asked under the lock that installs them: it can have changed during the save.
// Those that are not are given up; their relationships are still pending. Caller holds
// embedMu.
func (rs *relationshipSearch) installStaged() (changed bool) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for id, embedded := range rs.staged {
		if current := rs.entries[id]; current != nil && current.Source == embedded.Source {
			if rs.completeLocked(&embedded) {
				if !changed {
					rs.changed()
				}
				rs.setLocked(id, &embedded, nil)
				changed = true
			} else {
				rs.wakeWorker()
			}
		}
		delete(rs.staged, id)
	}
	return changed
}

// dropStagedOfOthers gives up embedded vectors, not saved yet, of a model that is not
// in use any more. Their relationships are still pending. Caller holds embedMu.
func (rs *relationshipSearch) dropStagedOfOthers() {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	for id, embedded := range rs.staged {
		if !rs.completeLocked(&embedded) {
			delete(rs.staged, id)
			rs.wakeWorker()
		}
	}
}

func normalizeVectorCopy(vector []float32) []float32 {
	var sum float64
	for _, value := range vector {
		sum += float64(value) * float64(value)
	}
	out := make([]float32, len(vector))
	if sum == 0 {
		return out
	}
	norm := math.Sqrt(sum)
	for index, value := range vector {
		out[index] = float32(float64(value) / norm)
	}
	return out
}

func (s *Service) relationshipVectorsPath() (string, error) {
	if s == nil || !s.persistEnabled.Load() || s.fulltextIndexPath == "" {
		return "", nil
	}
	return security.AbsCanonicalFilePath(s.fulltextIndexPath + relationshipVectorsFileSuffix)
}

func (s *Service) loadRelationshipVectors() (map[string]*relationshipEntry, error) {
	path, err := s.relationshipVectorsPath()
	if err != nil {
		return nil, err
	}
	if path == "" {
		return nil, nil
	}
	file, err := security.OpenRootedFile(path, os.O_RDONLY, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	stored, err := readRelationshipFile(file.File, path, s.relationshipCipher)
	if errors.Is(err, ErrSavedFileRejected) {
		s.logPrintf("⚠️ Relationship search: %v; the relationships are embedded again", err)
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return stored.Entries, nil
}

func (s *Service) saveRelationshipVectors(rs *relationshipSearch) error {
	path, err := s.relationshipVectorsPath()
	if err != nil {
		return err
	}
	if path == "" {
		return nil
	}
	rs.mu.RLock()
	entries := make(map[string]*relationshipEntry, len(rs.entries))
	for id, entry := range rs.entries {
		if staged, ok := rs.staged[id]; ok && staged.Source == entry.Source {
			entry = &staged
		}
		if len(rs.vectorsOf(entry)) > 0 {
			// Live writes replace entries rather than mutate their vectors;
			// the embedding owner cannot publish again until this save ends.
			// Reuse these stable records instead of copying each one twice.
			entries[id] = entry
		}
	}
	rs.mu.RUnlock()
	if rs.beforeSave != nil {
		rs.beforeSave()
	}
	snapshot := relationshipVectorsFile{Format: relationshipVectorsFormat, Entries: entries}
	err = writeRelationshipSnapshot(path, &snapshot, 0o600, rs.syncDirectory, s.relationshipCipher)
	if err != nil {
		s.logPrintf("⚠️ Relationship search: saving vectors to %s failed: %v", path, err)
	}
	return err
}

// joinRelationshipIndex pairs startup with Close, including a startup racing
// cancellation. The worker owns both embedding and its synchronous saves.
func (s *Service) joinRelationshipIndex() error {
	if rs := s.relationshipSearch(); rs != nil {
		rs.workerMu.Lock()
		started := rs.workerStarted
		rs.workerMu.Unlock()
		if started {
			// Join the dispatched worker; never race it for its completion.
			<-rs.worker.Done()
			return rs.worker.Err()
		}
	}
	return nil
}

type relationshipCandidate struct {
	id         string
	rrf        float64
	similarity float64
	vectorRank int
	bm25Rank   int
}

type authorizedRelationshipHit struct {
	edge   *storage.Edge
	vector bool
}

// SearchRelationships ranks relationships by keyword and, with an
// embedding, vector similarity, fused by reciprocal rank as node search is.
// Each result names the relationship, its type and both endpoints, with its
// properties. Types filters by relationship type.
func (s *Service) SearchRelationships(requestCtx context.Context, query string, embedding []float32, opts *SearchOptions) (response *SearchResponse, err error) {
	scopedCtx, scope, err := s.withIndexedSearchScope(requestCtx)
	if err != nil {
		return nil, err
	}
	ctx, finishRead, err := s.beginRead(scopedCtx)
	if err != nil {
		return nil, err
	}
	defer finishRead()
	if scope != nil {
		defer func(checkCtx context.Context) {
			if err == nil {
				if invalid := scope.check(checkCtx); invalid != nil {
					response, err = nil, invalid
				}
			}
		}(ctx)
	}
	readEngine := s.searchReadEngine(ctx)
	rs := s.relationshipSearch()
	if rs == nil {
		return nil, localizedError(localization.SearchRelationshipsDisabled(), ErrRelationshipSearchDisabled)
	}
	if opts == nil {
		opts = DefaultSearchOptions()
	}
	select {
	case <-rs.loaded.Done():
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	rs.mu.RLock()
	loadErr := rs.loadErr
	rs.mu.RUnlock()
	if loadErr != nil {
		return nil, loadErr
	}
	limit := opts.Limit
	if limit <= 0 {
		limit = 10
	}
	depth := max(scaledCandidateLimit(limit, 5, math.MaxInt), 50)
	if opts.hasRelationshipWhere() {
		// A filter can reject any number of the best candidates: rank every
		// relationship, so the admitted ones aren't cut behind them.
		rs.mu.RLock()
		depth = max(depth, rs.populationLocked())
		rs.mu.RUnlock()
	}
	rrfK := opts.RRFK
	if rrfK <= 0 {
		rrfK = 60
	}
	vectorWeight, bm25Weight := opts.VectorWeight, opts.BM25Weight
	if vectorWeight <= 0 {
		vectorWeight = 1
	}
	if bm25Weight <= 0 {
		bm25Weight = 1
	}
	candidates := make(map[string]*relationshipCandidate)
	candidate := func(id string) *relationshipCandidate {
		if existing := candidates[id]; existing != nil {
			return existing
		}
		created := &relationshipCandidate{id: id}
		candidates[id] = created
		return created
	}

	var fulltext bm25Ranker = rs.fulltext
	scopedScoring := scope != nil && scope.keywordRestricted(true)
	if scopedScoring && query != "" {
		fulltext, err = scope.relationshipBM25(ctx, rs.fulltext, func(readCtx context.Context, ids []string) ([]FulltextBatchEntry, error) {
			entries := make([]FulltextBatchEntry, 0, len(ids))
			for _, id := range ids {
				if id == "" {
					continue
				}
				edge, readErr := ReadHit(readCtx, storage.EdgeID(id), readEngine.GetEdge)
				if readErr != nil {
					return nil, readErr
				}
				if edge == nil {
					continue
				}
				entries = append(entries, FulltextBatchEntry{ID: id, Text: s.relationshipSearchableText(edge)})
			}
			return entries, nil
		})
		if err != nil {
			return nil, err
		}
	}
	if len(embedding) > 0 {
		// The vectors compared below must be those of the model that made the
		// question's. Without a model the caller made it.
		_ = rs.useWorkingModel(false)
	}
	rs.mu.RLock()
	bm25 := fulltext.Search(query, depth)
	var indexedDocuments map[string]bm25Document
	if scope != nil && !scopedScoring {
		indexedDocuments = make(map[string]bm25Document, len(bm25))
		for _, hit := range bm25 {
			if document, ok := rs.fulltext.document(hit.ID); ok {
				indexedDocuments[hit.ID] = document
			}
		}
	}
	type scored struct {
		id    string
		score float64
	}
	var vectorHits []scored
	// chunkScores are each vector hit's chunk similarities, for its matches.
	var chunkScores map[string][]float64
	var chunkSpans map[string][]embeddingutil.ChunkSpan
	if len(embedding) > 0 {
		normalizedQuery := normalizeVectorCopy(embedding)
		for id, entry := range rs.entries {
			best, found := -2.0, false
			var scores []float64
			for _, vector := range rs.vectorsOf(entry) {
				if len(vector) != len(normalizedQuery) {
					scores = append(scores, -2)
					continue
				}
				var dot float64
				for index, value := range vector {
					dot += float64(value) * float64(normalizedQuery[index])
				}
				scores = append(scores, dot)
				if dot > best {
					best, found = dot, true
				}
			}
			if found {
				vectorHits = append(vectorHits, scored{id: id, score: best})
				if !opts.SkipMatches {
					if chunkScores == nil {
						chunkScores = make(map[string][]float64)
						chunkSpans = make(map[string][]embeddingutil.ChunkSpan)
					}
					chunkScores[id] = scores
					chunkSpans[id] = entry.Spans
				}
			}
		}
	}
	var terms map[string]*queryTerm
	analyzer := normalizeAnalyzer(s.bm25Analyzer)
	if query != "" && !opts.SkipMatches {
		terms = matchQueryTerms(analyzer, query, fulltext)
	}
	rs.mu.RUnlock()

	var scopedEdges map[string]authorizedRelationshipHit
	if scope != nil {
		scopedEdges = make(map[string]authorizedRelationshipHit, len(bm25))
		readHit := func(ctx context.Context, id string) (authorizedRelationshipHit, error) {
			if cached, ok := scopedEdges[id]; ok {
				return cached, nil
			}
			vector := false
			edge, err := ReadHit(ctx, storage.EdgeID(id), func(ctx context.Context, id storage.EdgeID) (edge *storage.Edge, err error) {
				edge, vector, err = auth.ReadRelationshipSearchHit(ctx, readEngine, id)
				return edge, err
			})
			queryprofile.EntityReadResult(queryprofile.Access(ctx, queryprofile.KindRelationshipByIDSeek, ""), edge, err)
			if err != nil {
				return authorizedRelationshipHit{}, err
			}
			hit := authorizedRelationshipHit{edge: edge, vector: vector}
			scopedEdges[id] = hit
			return hit, nil
		}
		keywords := bm25[:0]
		for _, candidate := range bm25 {
			hit, err := readHit(ctx, candidate.ID)
			if err != nil {
				return nil, err
			}
			document, ok := indexedDocuments[candidate.ID]
			if hit.edge != nil && (scopedScoring || (ok && document.readsAs(s.relationshipSearchableFieldTexts(hit.edge)))) {
				keywords = append(keywords, candidate)
			}
		}
		bm25 = keywords
		vectors := vectorHits[:0]
		for _, candidate := range vectorHits {
			hit, err := readHit(ctx, candidate.id)
			if err != nil {
				return nil, err
			}
			if hit.vector {
				vectors = append(vectors, candidate)
			}
		}
		vectorHits = vectors
	}
	recordIndexCandidates(queryprofile.Access(ctx, profileKindRelationshipFulltextCandidates, ""), len(bm25), nil)

	for rank, hit := range bm25 {
		c := candidate(hit.ID)
		c.bm25Rank = rank + 1
		c.rrf += bm25Weight / (rrfK + float64(rank+1))
	}
	minSimilarity := -1.0
	if threshold := s.resolveMinSimilarity(opts); threshold != nil {
		minSimilarity = *threshold
	}
	sort.Slice(vectorHits, func(i, j int) bool {
		if vectorHits[i].score != vectorHits[j].score {
			return vectorHits[i].score > vectorHits[j].score
		}
		return vectorHits[i].id < vectorHits[j].id
	})
	rank := 0
	for _, hit := range vectorHits {
		if hit.score < minSimilarity || rank >= depth {
			continue
		}
		rank++
		c := candidate(hit.id)
		c.vectorRank = rank
		c.similarity = hit.score
		c.rrf += vectorWeight / (rrfK + float64(rank))
	}

	if len(embedding) > 0 {
		recordIndexCandidates(queryprofile.Access(ctx, profileKindRelationshipVectorCandidates, ""), rank, nil)
	}

	ordered := make([]*relationshipCandidate, 0, len(candidates))
	for _, c := range candidates {
		ordered = append(ordered, c)
	}
	sort.Slice(ordered, func(i, j int) bool {
		if ordered[i].rrf != ordered[j].rrf {
			return ordered[i].rrf > ordered[j].rrf
		}
		return ordered[i].id < ordered[j].id
	})
	types := make(map[string]bool, len(opts.Types))
	for _, relType := range opts.Types {
		types[relType] = true
	}
	projection := newResultPropertyProjection(opts.IncludeProperties, opts.ExcludeProperties)
	type admittedRelationship struct {
		edge      *storage.Edge
		candidate *relationshipCandidate
	}
	// The loop below makes this search's point reads: one relationship image
	// per candidate, and both endpoint images of every candidate a filter
	// examines. A PROFILE statement resolves one counter for each read before
	// the loop, so one record owns every attempt the loop performs; a
	// statement nobody profiles resolves none and adds nothing.
	var edgeCounter *queryprofile.ReadCounter
	if len(ordered) > 0 {
		edgeCounter = queryprofile.Access(ctx, queryprofile.KindRelationshipByIDSeek, "")
	}
	// The endpoint read stays the full point read: a filter is a native
	// predicate, which may read the vectors a node carries outside its
	// properties, so it is never narrowed to an embedding-metadata image.
	var endpointCounter *queryprofile.ReadCounter
	if opts.hasRelationshipWhere() && len(ordered) > 0 {
		endpointCounter = queryprofile.Access(ctx, queryprofile.KindNodeByIDSeek, "")
	}
	admitted := make([]admittedRelationship, 0, min(limit, len(ordered)))
	for _, c := range ordered {
		if len(admitted) >= limit {
			break
		}
		var edge *storage.Edge
		if scope != nil {
			edge = scopedEdges[c.id].edge
		} else {
			edge, err = ReadHit(ctx, storage.EdgeID(c.id), readEngine.GetEdge)
			queryprofile.EntityReadResult(edgeCounter, edge, err)
			if err != nil {
				return nil, err
			}
			if edge == nil {
				continue // deleted, or hidden from reads
			}
		}
		if len(types) > 0 && !types[edge.Type] {
			continue
		}
		if opts.hasRelationshipWhere() {
			start, end, err := ReadHitEndpoints(ctx, edge, readEngine, func(id storage.NodeID) (*storage.Node, error) {
				node, err := ReadHit(ctx, id, readEngine.GetNode)
				queryprofile.EntityReadResult(endpointCounter, node, err)
				return node, err
			})
			if err != nil {
				return nil, err
			}
			passes, err := opts.relationshipWhere(ctx, edge, start, end)
			if err != nil {
				return nil, err
			}
			if !passes {
				continue
			}
		}
		admitted = append(admitted, admittedRelationship{edge, c})
	}
	projectionCtx, visible, release := storage.BeginQueryResultProjectionContext(ctx, readEngine)
	defer release()
	results := make([]SearchResult, 0, len(admitted))
	for _, hit := range admitted {
		c, edge := hit.candidate, visible.Edge(hit.edge)
		properties := projection.apply(edge.Properties)
		result := SearchResult{
			ID:           string(edge.ID),
			Properties:   properties,
			Score:        c.rrf,
			Similarity:   c.similarity,
			RRFScore:     c.rrf,
			VectorRank:   c.vectorRank,
			BM25Rank:     c.bm25Rank,
			Relationship: projectedSearchEdge(edge, properties),
		}
		if title, ok := edge.Properties["title"].(string); ok {
			result.Title = title
		}
		if description, ok := edge.Properties["description"].(string); ok {
			result.Description = description
		}
		if content, ok := edge.Properties["content"].(string); ok {
			result.ContentPreview = truncate(content, 200)
		} else if text, ok := edge.Properties["text"].(string); ok {
			result.ContentPreview = truncate(text, 200)
		}
		// Matches, as a node hit's: the best chunks of a vector hit, then
		// the query terms in the properties the keyword index reads.
		if c.vectorRank > 0 {
			result.Matches = relationshipChunkMatches(chunkScores[c.id], chunkSpans[c.id], minSimilarity)
		}
		if c.bm25Rank > 0 && len(terms) > 0 {
			matches, err := termMatches(projectionCtx, &storage.Node{Properties: edge.Properties}, s.RelationshipFulltextProperties(), analyzer, terms)
			if err != nil {
				return nil, err
			}
			result.Matches = append(result.Matches, matches...)
		}
		if scope != nil || visible.Enabled() {
			result.Matches = visibleSearchMatches(result.Matches, edge.Properties)
		}
		results = append(results, result)
	}
	method := "relationship_bm25"
	switch {
	case len(embedding) > 0 && len(bm25) > 0:
		method = "relationship_rrf_hybrid"
	case len(embedding) > 0:
		method = "relationship_vector"
	}
	return &SearchResponse{
		Status:          "success",
		Query:           query,
		Results:         results,
		TotalCandidates: len(candidates),
		Returned:        len(results),
		SearchMethod:    method,
	}, nil
}

// projectedSearchEdge is the relationship of a hit with the properties that the result
// shows. As SearchResult.MaterializedNode, it is never a whole image.
func projectedSearchEdge(edge *storage.Edge, properties map[string]any) *storage.Edge {
	projected := *edge
	projected.Properties = properties
	projected.DeclareCut()
	return &projected
}
