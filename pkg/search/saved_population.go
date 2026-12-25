package search

import (
	"fmt"
	"runtime"
	"slices"
	"strings"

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
	unmet                 map[string]struct{}
	kept, again, removed  int
	vectors, vectorsStart uint64
	graphGivenUp          bool
}

// compareWithSaved begins the comparison. The saved text, vectors and, if it
// fits them, the graph are loaded.
func (s *Service) compareWithSaved(vectors *VectorFileStore) *savedPopulation {
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()
	p := &savedPopulation{s: s, unmet: make(map[string]struct{}, len(s.nodeLabels))}
	for id := range s.nodeLabels {
		p.unmet[id] = struct{}{}
	}
	if index, ok := s.fulltext().(*FulltextIndexV2); ok {
		for _, id := range index.documentIDs() {
			p.unmet[id] = struct{}{}
		}
	}
	count, _, generation := vectors.stateVersion()
	p.vectors, p.vectorsStart = uint64(count), generation.Revision
	return p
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
			s.rememberChunkSpansLocked(id, node)
			p.kept++
			continue
		}
		if err := s.indexNodeAsLocked(node, false, true, installBuild, nil, nil); err != nil {
			return err
		}
		p.again++
	}
	p.weighGraphLocked()
	return nil
}

// weighGraphLocked gives the loaded graph up once bringing it up to date costs
// more than a new one, which the warmup then builds. A changed vector is
// inserted alone, on one processor; a new graph takes all of them. Each vector
// removed or added counts.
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
	_, _, generation := vectors.stateVersion()
	changes := generation.Revision - p.vectorsStart
	if changes*uint64(runtime.GOMAXPROCS(0)) <= p.vectors {
		return
	}
	p.graphGivenUp = true
	s.publishVectorServing(func() {
		s.hnswMu.Lock()
		s.hnswIndex = nil
		s.hnswMu.Unlock()
	}, false)
}

// weighCompressed gives the loaded compressed index up, so that the warmup trains
// a new one, once the changes it carries are more than an eighth of its vectors.
// Each search scores all of them exactly, and they stay in memory.
func (p *savedPopulation) weighCompressed() {
	s := p.s
	s.ivfpqMu.Lock()
	defer s.ivfpqMu.Unlock()
	index := s.servingIVFPQ()
	if index == nil || s.ivfpqOverlay.changes()*8 <= index.Count() {
		return
	}
	s.publishVectorServing(func() {
		s.ivfpqIndex = nil
		s.ivfpqOverlay.Reset()
	}, false)
}

// finish removes what no stored node has: the entries of nodes the build did not
// read, and vectors no node is recorded to own.
func (p *savedPopulation) finish() error {
	s := p.s
	s.indexMu.Lock()
	defer s.indexMu.Unlock()
	for id := range p.unmet {
		s.removeNodeLocked(id)
		p.removed++
	}
	s.mu.RLock()
	vectors := s.vectorFileStore
	s.mu.RUnlock()
	if vectors == nil {
		return nil
	}
	for _, key := range vectors.IDs() {
		if !vectorRecordedForItsNode(key, s.nodeNamedVector, s.nodePropVector, s.nodeChunkVectors) {
			s.removeVectorLocked(key)
			s.hnswRemoveLive(key)
		}
	}
	p.weighGraphLocked()
	p.weighCompressed()
	// Replaced and removed vectors keep their place in the file, which no build
	// writes anew any more. Vector queries are still refused, so this is the time
	// to drop them.
	compacted, err := vectors.CompactIfNeeded()
	if err != nil {
		return fmt.Errorf("compact the saved vectors: %w", err)
	}
	if p.again+p.removed > 0 {
		// The operator sees it where a rejected file is reported.
		s.mu.Lock()
		s.vectorStorage.LastRebuild = fmt.Sprintf("the saved search indexes differed from the stored nodes: %d indexed again, %d removed", p.again, p.removed)
		s.mu.Unlock()
	}
	graph := "kept"
	if p.graphGivenUp {
		graph = "built anew, since that is faster than its changes"
	}
	s.savedUncompared.Store(false)
	s.logPrintf("📇 BuildIndexes: compared the saved search indexes with the stored nodes: %d unchanged, %d indexed again, %d removed; graph %s; vector file compacted: %t",
		p.kept, p.again, p.removed, graph, compacted)
	return nil
}

// savedPopulationComparable reports whether the saved files can be compared with
// the stored nodes, and otherwise why not. Settings that decide what a node's
// entries are must be those of the files.
func (s *Service) savedPopulationComparable(record populationRecord, rebuild bool) (bool, string) {
	switch {
	case !record.Complete:
		return false, "no complete set of files was saved"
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

// vectorRecordedForItsNode reports whether the node a vector key names is recorded
// with this vector.
func vectorRecordedForItsNode(key string, named, properties map[string]map[string]string, chunks map[string][]string) bool {
	entry, ok := decodeVectorEntryKey(key)
	if !ok {
		return false
	}
	switch entry.Kind {
	case vectorEntryNamed:
		return named[entry.NodeID][entry.Name] == key
	case vectorEntryProperty:
		return properties[entry.NodeID][entry.Name] == key
	default:
		keys := chunks[entry.NodeID]
		return entry.Chunk < len(keys) && keys[entry.Chunk] == key || slices.Contains(keys, key)
	}
}

// nodeIndexedAsStoredLocked reports whether indexing node would change none of
// its entries. Caller holds indexMu.
func (s *Service) nodeIndexedAsStoredLocked(node *storage.Node) bool {
	id := string(node.ID)
	labels, indexed := s.nodeLabels[id]
	if !indexed || !slices.Equal(labels, node.Labels) {
		return false
	}
	nodeType, typed := node.Properties["type"].(string)
	savedType, savedTyped := s.nodeTypes[id]
	if typed != savedTyped || strings.ToLower(nodeType) != savedType {
		return false
	}
	return s.nodeVectorStateUnchangedLocked(node) && s.nodeTextIndexedAsStoredLocked(node)
}

// nodeTextIndexedAsStoredLocked is nodeIndexedAsStoredLocked for the node's
// text, by the rule of a live write (indexNodeAsLocked).
func (s *Service) nodeTextIndexedAsStoredLocked(node *storage.Node) bool {
	index, ok := s.fulltext().(*FulltextIndexV2)
	if !ok {
		return false
	}
	properties := s.FulltextProperties()
	parts := s.searchableParts(node, properties)
	index.mu.RLock()
	saved, found := index.documentViewLocked(string(node.ID))
	index.mu.RUnlock()
	text := composeBM25Text(saved.base, parts)
	if !found {
		return text.size() == 0
	}
	return saved.equal(text) && index.canKeepFieldProvenance(string(node.ID), s.searchableFieldTexts(node, properties))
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
