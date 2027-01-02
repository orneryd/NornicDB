package search

import (
	"fmt"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// A start from saved indexes. The files hold some earlier state of the
// database, and nothing says which: writes were indexed after they were saved,
// or committed after the last save, or lost with the machine's power. Only a
// certificate equal to the database's own (populationRecord) proves that
// nothing differs. Without it the build reads every stored node, as it would to
// index them all, and compares it with what the files hold for it
// (savedPopulation). A node that is held as it is stored keeps its entries, any
// other is indexed again, and what belongs to no stored node is removed. The
// indexes then equal those of a build from nothing, whatever the files held.
// What is saved is the analysis of unchanged texts, the writing of unchanged
// vectors and the links of the graph, which take most of a build.

// savedPopulation compares the nodes a build reads with the saved indexes it
// has loaded. Only the build uses it, before any queued write is installed.
type savedPopulation struct {
	s *Service
	// unmet are the nodes the indexes have entries of and the build has not read
	// yet.
	unmet                    map[string]struct{}
	kept, again, removed     int
	vectors, slots, revision uint64 // of the saved vector file
	graph                    savedGraphUse
	// widthHolds is set once a stored node has a vector in the index, so that the
	// saved vectors have the width a build from nothing takes.
	widthHolds bool
}

// savedGraphUse says what became of the saved graph, as the log words it.
type savedGraphUse string

const (
	savedGraphNone    savedGraphUse = "not loaded"
	savedGraphKept    savedGraphUse = "kept"
	savedGraphGivenUp savedGraphUse = "given up after too many changes, to be built anew"
)

// compareWithSaved begins the comparison. The saved text, vectors and, if it
// fits them, the graph are loaded.
func (s *Service) compareWithSaved(vectors *VectorFileStore) *savedPopulation {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	p := &savedPopulation{s: s, unmet: make(map[string]struct{}, len(s.nodeLabels)), graph: savedGraphNone}
	s.hnswMu.RLock()
	if s.servingHNSW() != nil {
		p.graph = savedGraphKept
	}
	s.hnswMu.RUnlock()
	for id := range s.nodeLabels {
		p.unmet[id] = struct{}{}
	}
	if index, ok := s.fulltext().(*FulltextIndexV2); ok {
		for _, id := range index.documentIDs() {
			p.unmet[id] = struct{}{}
		}
	}
	count, slots, generation := vectors.stateVersion()
	p.vectors, p.slots, p.revision = uint64(count), uint64(slots), generation.Revision
	return p
}

// weighWidth gives the saved vectors up if the next vector of the stored nodes
// decides the width of the index and has another one than they do. No vector of a
// stored node is in the index then, as in a build from nothing, whose rule for the
// width applies next (adoptBuildBatchDimensions).
func (p *savedPopulation) weighWidth(batch []*storage.Node) {
	s := p.s
	if p.widthHolds || s.vectorDimensionsFixed.Load() {
		return
	}
	if dims := s.firstBatchDimensions(batch); dims == 0 || dims == s.VectorIndexDimensions() {
		return
	}
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	p.giveUpVectorsLocked()
}

// giveUpVectorsLocked discards the saved vectors with everything over them. What
// is indexed later begins a new vector file. Caller holds indexMu.
func (p *savedPopulation) giveUpVectorsLocked() {
	s := p.s
	s.mu.Lock()
	if s.embeddingCountLocked() == 0 && s.vectorFileStore == nil {
		s.mu.Unlock()
		return
	}
	_, path, _ := s.persistencePathsLocked()
	s.closeVectorFileStoreLocked()
	if s.vectorIndex != nil {
		s.vectorIndex.Clear()
	}
	clear(s.nodeNamedVector)
	clear(s.nodePropVector)
	clear(s.nodeChunkVectors)
	s.forgetNodeVectorCountsLocked()
	s.rebuildNodeMembersLocked()
	s.mu.Unlock()
	_ = removeVectorCheckpoint(path)
	p.giveUpDerived(true, true)
	s.logPrintf("📇 BuildIndexes: the saved vectors are not used: no stored vector confirms their dimensions")
}

// giveUpDerived discards the loaded graph, the loaded compressed index or both.
// The warmup builds what is used of them.
func (p *savedPopulation) giveUpDerived(graph, compressed bool) {
	s := p.s
	if graph && p.graph == savedGraphKept {
		p.graph = savedGraphGivenUp
	}
	s.publishVectorServing(func() {
		if graph {
			s.hnswMu.Lock()
			s.invalidateHNSWLocked()
			s.hnswMu.Unlock()
		}
		if compressed {
			s.ivfpqMu.Lock()
			s.ivfpqIndex = nil
			s.ivfpqOverlay.Reset()
			s.ivfpqMu.Unlock()
		}
	}, false)
	if compressed {
		// The warmup must not take it from its file again.
		s.mu.RLock()
		path := s.ivfpqPersistenceBasePath(s.vectorIndexPath, s.hnswIndexPath)
		s.mu.RUnlock()
		if err := s.savedFiles.removeIVFPQBundle(path); err != nil {
			s.recordLifetimeOutcome("IVFPQ removal", err)
		}
	}
}

// install indexes the nodes of one batch that the saved indexes do not hold as
// they are stored.
func (p *savedPopulation) install(batch []*storage.Node) error {
	s := p.s
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for _, node := range batch {
		id := string(node.ID)
		delete(p.unmet, id)
		if s.nodeIndexedAsStoredLocked(node) {
			s.countVectorsLocked(id, -1)
			s.keepHitValuesLocked(id, node) // they are saved with vectors only
			s.countVectorsLocked(id, 1)
			s.leftOut.forgetLocked(id)
			p.kept++
		} else {
			if err := s.indexNodeAsLocked(node, false, true, installBuild, nil, nil); err != nil {
				return err
			}
			p.again++
			p.weighGraphLocked()
		}
		p.widthHolds = p.widthHolds || s.holdsNodeVectorsLocked(id)
	}
	return nil
}

// weighGraphLocked gives the loaded graph up once bringing it up to date costs
// about as much as a new one, which the warmup then builds: more than a tenth of its
// vectors inserted, or more than half of them removed. The two cost the same, measured with vectors
// of 1,024 numbers, when 7 % (of 2,000), 12 % (of 10,000) or 8 % (of 30,000) are
// replaced with two processors, and 21 % or 16 % with one, since a new graph takes
// all processors and an insertion one. A removal only marks.
func (p *savedPopulation) weighGraphLocked() {
	s := p.s
	s.mu.RLock()
	vectors := s.vectorFileStore
	s.mu.RUnlock()
	s.hnswMu.RLock()
	graph := s.servingHNSW()
	s.hnswMu.RUnlock()
	if graph == nil || vectors == nil {
		return
	}
	_, slots, generation := vectors.stateVersion()
	inserted := uint64(slots) - p.slots
	removed := generation.Revision - p.revision - inserted
	if inserted*10 <= p.vectors && removed*2 <= p.vectors {
		return
	}
	p.giveUpDerived(true, false)
}

// weighCompressed gives the loaded compressed index up, so that the warmup trains
// a new one, once the changes it carries are more than an eighth of its vectors.
// Each search scores all of them exactly, and they stay in memory.
func (p *savedPopulation) weighCompressed() {
	s := p.s
	s.ivfpqMu.RLock()
	index := s.servingIVFPQ()
	outgrown := index != nil && s.ivfpqOverlay.changes()*8 > index.Count()
	s.ivfpqMu.RUnlock()
	if outgrown {
		p.giveUpDerived(false, true)
	}
}

// finish removes the entries of the nodes the build did not read: they are not
// stored any more.
func (p *savedPopulation) finish() error {
	s := p.s
	compacted, err := p.settle()
	if err != nil {
		return err
	}
	if p.again+p.removed > 0 {
		// The operator sees it where a rejected file is reported.
		s.mu.Lock()
		s.vectorStorage.LastRebuild = fmt.Sprintf("the saved search indexes differed from the stored nodes: %d indexed again, %d removed", p.again, p.removed)
		s.mu.Unlock()
		s.hnswMu.RLock()
		loaded := s.servingHNSW()
		s.hnswMu.RUnlock()
		if loaded != nil {
			s.takeLexicalHints(loaded)
		}
	}
	s.endSavedLoad()
	s.logPrintf("📇 BuildIndexes: compared the saved search indexes with the stored nodes: %d unchanged, %d indexed again, %d removed; graph %s; vector file compacted: %t",
		p.kept, p.again, p.removed, p.graph, compacted)
	return nil
}

// settle removes what is not stored any more and weighs what is over the vectors
// with all changes known.
func (p *savedPopulation) settle() (compacted bool, err error) {
	s := p.s
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	if !p.widthHolds && !s.vectorDimensionsFixed.Load() {
		// The vectors of relationships, which come next, decide the width.
		p.giveUpVectorsLocked()
	}
	for id := range p.unmet {
		s.removeNodeLocked(id)
		p.removed++
	}
	s.mu.RLock()
	vectors := s.vectorFileStore
	s.mu.RUnlock()
	if vectors == nil {
		return false, nil
	}
	p.weighGraphLocked()
	p.weighCompressed()
	// Replaced and removed vectors keep their place in the file, which no build
	// writes anew any more. Vector queries are still refused, so this is the time
	// to drop them.
	if compacted, err = vectors.CompactIfNeeded(); err != nil {
		return false, fmt.Errorf("compact the saved vectors: %w", err)
	}
	return compacted, nil
}

// savedPopulationComparable reports whether the saved files can be compared with
// the stored nodes, and otherwise why not. Settings that decide what a node's
// entries are must be those of the files.
func (s *Service) savedPopulationComparable(record populationRecord, settingsKnown, rebuild bool) (bool, string) {
	switch {
	case !record.Complete:
		return false, "no complete set of files was saved"
	case !settingsKnown:
		return false, "they were built with other text settings or it is not known with which"
	case rebuild:
		return false, "the settings of the indexes changed"
	case record.VectorSettings != s.vectorSourcePolicy():
		return false, "saved under other vector settings"
	case !s.bm25Enabled.Load() || !s.vectorEnabled.Load():
		return false, "one of the indexes is off"
	case s.indexMemoryBudgetConfigured():
		return false, "an index memory limit is set"
	}
	return true, ""
}

// nodeIndexedAsStoredLocked reports whether indexing node would change none of
// its entries. What the indexes keep of a node is decided in one place each,
// which indexNodeAsLocked uses too: nodeFilterValues, nodeVectorStateUnchangedLocked
// and nodeTextStateLocked. Caller holds indexMu.
func (s *Service) nodeIndexedAsStoredLocked(node *storage.Node) bool {
	id := string(node.ID)
	labels, nodeType, typed := nodeFilterValues(node)
	savedLabels, indexed := s.nodeLabels[id]
	savedType, savedTyped := s.nodeTypes[id]
	if indexed && (!slices.Equal(savedLabels, labels) || savedTyped != typed || savedType != nodeType) {
		return false
	}
	if s.vectorEnabled.Load() && !s.nodeVectorStateUnchangedLocked(node) {
		return false
	}
	if !s.bm25Enabled.Load() {
		return true
	}
	text, found := s.nodeTextStateLocked(node)
	if found || text.size == 0 {
		return text.unchanged || !found
	}
	// BM25 only stores a document if the analyzer emitted a token. A
	// punctuation-only value still has bytes, but its absence is exact.
	text.prepare(s, id)
	for _, part := range text.parts {
		if len(part.words) != 0 {
			return false
		}
	}
	return true
}

// loadSavedGraph reads the saved graph and completes it for the loaded vectors.
// It returns nil and the reason when the graph cannot be shown to be the one of
// these vectors. A graph names the state of the vectors it was saved with; one
// saved by an earlier version names none, and only equal certificates (certified)
// speak for it.
func (s *Service) loadSavedGraph(path string, vectors *VectorFileStore, certified bool) (*HNSWIndex, string, error) {
	lookup := s.getVectorLookup()
	graph, err := loadHNSWIndex(path, lookup, s.savedFiles, s.hnswConfig().rowsSealed)
	if err != nil || graph == nil {
		return nil, "", err
	}
	if graph.savedWith == (vectorCheckpointGeneration{}) {
		if !certified {
			return nil, "saved without the state of its vectors", nil
		}
		return graph, "", nil
	}
	if !vectorGenerationMatches(vectors, graph.savedWith) {
		return nil, "saved with another state of the vectors", nil
	}
	// A vector that had no links when both were saved is not in the graph's file.
	alignGraph(graph, vectors.IDs(), lookup)
	return graph, "", nil
}
