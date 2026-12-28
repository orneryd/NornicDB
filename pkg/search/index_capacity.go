package search

import (
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// ErrIndexMemoryBudgetExceeded identifies a per-database index capacity rejection.
var ErrIndexMemoryBudgetExceeded = errors.New("search: index memory budget exceeded")

type indexCapacityUsage struct {
	bm25Resident   int64
	vectorResident int64
	bm25Metadata   int64
	vectorMetadata int64
}

// nodeFulltext is the BM25 text one IndexNode call writes for a node,
// extracted once and shared by the capacity check and the index update.
type nodeFulltext struct {
	fieldTermCount int              // positive when counts are merged from field provenance
	index          bool             // the call updates BM25 for this node
	text           bm25TextView     // the searchable bytes admitted for this revision
	unchanged      bool             // the index already holds exactly this text for the node
	terms          []string         // analyzed once for both capacity and the index write
	frequency      map[string]int   // ordinary counts, or excess counts for saturated field postings
	sortedFor      *FulltextIndexV2 // owns prepared provenance and the sorted private tokens
	previousText   bm25TextView
	previous       bm25FieldDocument
	provenance     *bm25FieldDocument
}

// A budgeted write admits the complete document before constructing provenance.
func (s *Service) canPrepareFieldCounts(index *FulltextIndexV2) bool {
	return s.bm25MemoryMaxBytes <= 0 && s.vectorMemoryMaxBytes <= 0 && s.metadataMemoryMaxBytes <= 0 &&
		usesUnstemmedTokenizer(normalizeAnalyzer(s.bm25Analyzer)) && usesUnstemmedTokenizer(index.analyzer)
}

// prepare analyzes the searchable text once for capacity admission and installation.
func (f *nodeFulltext) prepare(s *Service, node *storage.Node) {
	analyzer := normalizeAnalyzer(s.bm25Analyzer)
	index, ok := s.fulltext().(*FulltextIndexV2)
	// A configured budget admits the document before field provenance is built.
	fieldCounts := ok && s.canPrepareFieldCounts(index)
	if ok && !f.unchanged {
		// Pair the text with the field counts from the same index revision.
		index.mu.RLock()
		f.previous = index.fieldDocuments[string(node.ID)]
		if fieldCounts && len(f.previous.Fields) != 0 && f.previous.Fields[0].fromDocumentAnalysis {
			f.previousText, _ = index.documentViewLocked(string(node.ID))
		}
		index.mu.RUnlock()
	}
	if fieldCounts && f.text.size() >= 1024 && f.prepareFieldCounts(s, node, index) {
		return
	}
	f.text = bm25TextView{base: f.text.flat()}
	f.terms = analyzer.Analyze(f.text.base)
	if len(f.terms) == 0 {
		return
	}
	if fieldCounts {
		// Field validation consumes token order before the final document sort.
		fields := s.searchableFieldTexts(node, s.FulltextProperties())
		f.provenance, _ = index.composeFieldProvenance(fields, f.terms, true, f.previous)
		slices.Sort(f.terms)
		f.sortedFor = index
		return
	}
	f.frequency = termFrequencies(f.terms)
}

// counts supplies admission and posting installation with the same counts.
func (f *nodeFulltext) counts(yield func(string, int) bool) {
	if f.fieldTermCount > 0 {
		f.mergeFieldCounts(yield)
		return
	}
	if f.sortedFor != nil {
		visitSortedTermCounts(f.terms, yield)
		return
	}
	maps.All(f.frequency)(yield)
}

// nodeIndexUsageLocked is the BM25 and vector memory indexing node takes:
// its text, and its vectors with their metadata (the node's identity and
// labels, and each entry's key).
func (s *Service) nodeIndexUsageLocked(node *storage.Node, fulltext nodeFulltext, vectorOn bool) indexCapacityUsage {
	// Text the index already holds keeps its recorded BM25 size instead of
	// being analyzed again.
	usage := indexCapacityUsage{}
	nodeID := string(node.ID)
	previous, recorded := s.indexCapacityByNode[nodeID]
	measured := fulltext.index && s.indexMemoryBudgetConfigured() // else nothing reads it (chargeIndexLocked)
	if measured && fulltext.unchanged && recorded {
		usage.bm25Resident = previous.bm25Resident
		usage.bm25Metadata = previous.bm25Metadata
	} else if measured {
		size := fulltext.text.size()
		usage.bm25Resident = int64(size)
		if size > 0 {
			usage.bm25Metadata = int64(len(nodeID) + 16)
			for term := range fulltext.counts {
				usage.bm25Metadata += int64(len(term) + 8)
			}
		}
	}
	if vectorOn {
		usage.vectorMetadata = int64(len(nodeID) + 16)
		for _, label := range node.Labels {
			usage.vectorMetadata += int64(len(label) + 8)
		}
		dimensions := 0
		s.mu.RLock()
		if s.vectorIndex != nil {
			dimensions = s.vectorIndex.GetDimensions()
		}
		diskPayload := s.vectorFileStore != nil || s.vectorStorageMode == "disk"
		s.mu.RUnlock()
		s.forEachNodeVectorEntry(node, dimensions, func(item nodeVectorEntry) bool {
			if dimensions > 0 && len(item.vector) != dimensions {
				return true
			}
			usage.vectorMetadata += int64(len(item.key) + 16)
			if diskPayload {
				usage.vectorMetadata += vectorFileRowBytes
			} else {
				usage.vectorResident += int64(len(item.vector) * 2 * 4)
			}
			return true
		})
	}
	return usage
}

// indexCapacityLocked is the one budget decision for the search entries of a
// node or a relationship: usage, the memory its entries take, replacing
// previous, is checked against the index memory budgets. text is the first
// BM25 budget it exceeds, vector the first vector budget, and first the first
// of all, in the order a caller's write reports it. A part the write leaves
// unchanged cannot exceed a budget.
func (s *Service) indexCapacityLocked(previous, usage indexCapacityUsage) (text, vector, first error) {
	checks := []struct {
		name     string
		text     bool
		current  int64
		previous int64
		next     int64
		limit    int64
	}{
		{name: "bm25", text: true, current: s.bm25ResidentBytes, previous: previous.bm25Resident, next: usage.bm25Resident, limit: s.bm25MemoryMaxBytes},
		{name: "vector", current: s.vectorResidentBytes, previous: previous.vectorResident, next: usage.vectorResident, limit: s.vectorMemoryMaxBytes},
		{name: "bm25 metadata", text: true, current: s.bm25MetadataBytes, previous: previous.bm25Metadata, next: usage.bm25Metadata, limit: s.metadataMemoryMaxBytes},
		{name: "vector metadata", current: s.vectorMetadataBytes, previous: previous.vectorMetadata, next: usage.vectorMetadata, limit: s.metadataMemoryMaxBytes},
	}
	for _, check := range checks {
		projected := check.current - check.previous + check.next
		if check.limit <= 0 || check.next == check.previous || projected <= check.limit {
			continue
		}
		err := fmt.Errorf("%w: %s requires %d bytes, limit is %d", ErrIndexMemoryBudgetExceeded, check.name, projected, check.limit)
		if first == nil {
			first = err
		}
		if check.text && text == nil {
			text = err
		} else if !check.text && vector == nil {
			vector = err
		}
	}
	return text, vector, first
}

// chargeIndexLocked charges usage for a node (records is indexCapacityByNode) or a
// relationship (indexCapacityByEdge) instead of what it was charged before; nothing
// is charged for one that goes. It alone writes the records and their sums. A record
// is kept only for what something reads: the index memory budgets, which a service
// has from its start or never, read all of it, and without one there is only the
// figure of the vectors in memory (VectorStorageStatus.ResidentBytes).
func (s *Service) chargeIndexLocked(records map[string]indexCapacityUsage, id string, usage indexCapacityUsage) {
	if !s.indexMemoryBudgetConfigured() {
		usage = indexCapacityUsage{vectorResident: usage.vectorResident}
	}
	previous := records[id]
	s.bm25ResidentBytes += usage.bm25Resident - previous.bm25Resident
	s.vectorResidentBytes += usage.vectorResident - previous.vectorResident
	s.bm25MetadataBytes += usage.bm25Metadata - previous.bm25Metadata
	s.vectorMetadataBytes += usage.vectorMetadata - previous.vectorMetadata
	if usage == (indexCapacityUsage{}) {
		delete(records, id)
	} else {
		records[id] = usage
	}
}

// chargeNothingLocked ends every charge for vectors, and with texts those for texts, as
// their indexes are emptied. Caller holds indexMu.
func (s *Service) chargeNothingLocked(texts bool) {
	for id, usage := range s.indexCapacityByNode {
		left := indexCapacityUsage{bm25Resident: usage.bm25Resident, bm25Metadata: usage.bm25Metadata}
		if texts {
			left = indexCapacityUsage{}
		}
		s.chargeIndexLocked(s.indexCapacityByNode, id, left)
	}
	for id := range s.indexCapacityByEdge {
		s.chargeIndexLocked(s.indexCapacityByEdge, id, indexCapacityUsage{})
	}
}

func (s *Service) checkEdgeIndexCapacityLocked(edge *storage.Edge, vectors map[string][]float32) (indexCapacityUsage, error) {
	usage := indexCapacityUsage{}
	if len(vectors) > 0 {
		usage.vectorMetadata = int64(len(edge.ID) + len(edge.Type) + 16)
		for property, vector := range vectors {
			usage.vectorResident += int64(len(vector) * 4)
			usage.vectorMetadata += int64(len(property) + 16)
		}
	}
	if _, _, first := s.indexCapacityLocked(s.indexCapacityByEdge[string(edge.ID)], usage); first != nil {
		return indexCapacityUsage{}, first
	}
	return usage, nil
}

// admittedUsage is the one decision for the stored state of a node or a
// relationship that an index memory budget refuses (indexCapacityLocked
// reports which kind): a refused kind, the BM25 text or the vectors with
// their metadata, is withdrawn whole. Nothing of it stays and nothing of it
// is installed, so the index serves storage's image of the kind or none of
// it, never part of one image or another representation in its place. It is
// the usage of what remains, which the install charges.
func admittedUsage(usage indexCapacityUsage, text, vector error) indexCapacityUsage {
	if text != nil {
		usage.bm25Resident, usage.bm25Metadata = 0, 0
	}
	if vector != nil {
		usage.vectorResident, usage.vectorMetadata = 0, 0
	}
	return usage
}
