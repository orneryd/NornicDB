package search

import (
	"cmp"
	"slices"
	"strings"
)

func hnswVectorFileStoreIterator(vfs *VectorFileStore, seedHints nodeLexicalHints) hnswBuildIterator {
	return hnswVectorChunkIterator(vfs.iterateChunked, seedHints)
}

func hnswVectorReadLeaseIterator(lease *vectorFileReadLease, seedHints nodeLexicalHints) hnswBuildIterator {
	return hnswVectorChunkIterator(lease.iterateChunked, seedHints)
}

// vectorIteration walks a vector source in chunks of size entries. want marks those
// of a chunk that it takes, all when it is nil. Only these are read and visited;
// the chunks stay the same whatever it takes.
type vectorIteration func(size int, want vectorSelection, visit func(ids []string, vecs [][]float32) error) error

type vectorSelection func(ids []string, take []bool)

// hnswVectorChunkIterator yields the vectors with lexical hints first. Each of its
// passes reads only the vectors it yields, so every vector is read once.
func hnswVectorChunkIterator(iterate vectorIteration, seedHints nodeLexicalHints) hnswBuildIterator {
	return func(batchSize int, fn func([]hnswBuildPair) error) error {
		if batchSize <= 0 {
			batchSize = 10000
		}
		// Main anchors have their own entry-keyed projection. Selecting them
		// requires no owner decoding; other entries are annotated when emitted.
		mains := mainEntryLexicalHintsForNodes(seedHints)
		seedPairs := make([]hnswBuildPair, 0, len(seedHints))
		if len(seedHints) > 0 {
			takeMains := func(ids []string, take []bool) {
				for i, id := range ids {
					_, take[i] = entryHintForVectorID(mains, id)
				}
			}
			if err := iterate(batchSize, takeMains, func(ids []string, vecs [][]float32) error {
				for i, id := range ids {
					hint, _ := entryHintForVectorID(mains, id)
					seedPairs = append(seedPairs, hnswBuildPair{
						id: id, vec: append([]float32(nil), vecs[i]...), hint: hint, hasHint: true,
					})
				}
				return nil
			}); err != nil {
				return err
			}
		}
		// Only a document without a main promotes its other embeddings. A
		// complete main population needs neither this map nor another scan.
		var anchored map[vectorNodeID]bool
		if len(seedPairs) != len(seedHints) {
			anchored = make(map[vectorNodeID]bool, len(seedPairs))
			for _, pair := range seedPairs {
				anchored[pair.hint.ID] = true
			}
			takeSeeds := func(ids []string, take []bool) {
				for i, id := range ids {
					hint, ok := lexicalHintForVectorID(id, seedHints)
					take[i] = ok && !anchored[hint.ID]
				}
			}
			if err := iterate(batchSize, takeSeeds, func(ids []string, vecs [][]float32) error {
				for i, id := range ids {
					hint, _ := lexicalHintForVectorID(id, seedHints)
					seedPairs = append(seedPairs, hnswBuildPair{
						id: id, vec: append([]float32(nil), vecs[i]...), hint: hint, hasHint: true,
					})
				}
				return nil
			}); err != nil {
				return err
			}
		}
		slices.SortFunc(seedPairs, compareLexicalBuildPairs)
		for start := 0; start < len(seedPairs); start += batchSize {
			if err := fn(seedPairs[start:min(start+batchSize, len(seedPairs))]); err != nil {
				return err
			}
		}
		var takeOthers vectorSelection
		if len(seedPairs) > 0 {
			takeOthers = func(ids []string, take []bool) {
				for i, id := range ids {
					_, main := entryHintForVectorID(mains, id)
					hint, hasHint := lexicalHintForVectorID(id, seedHints)
					take[i] = !main && (anchored == nil || !hasHint || anchored[hint.ID])
				}
			}
		}
		return iterate(batchSize, takeOthers, func(ids []string, vecs [][]float32) error {
			batch := make([]hnswBuildPair, 0, len(ids))
			for i, id := range ids {
				hint, hasHint := lexicalHintForVectorID(id, seedHints)
				batch = append(batch, hnswBuildPair{id: id, vec: vecs[i], hint: hint, hasHint: hasHint})
			}
			if len(batch) == 0 {
				return nil
			}
			return fn(batch)
		})
	}
}

func hnswOrderedVectorIndexPairs(vi *VectorIndex, seedHints nodeLexicalHints, owner *Service) []hnswBuildPair {
	vi.mu.RLock()
	pairs := make([]hnswBuildPair, 0, len(vi.vectors))
	for id, vec := range vi.vectors {
		pairs = append(pairs, hnswBuildPair{id: id, vec: vec})
	}
	vi.mu.RUnlock()
	if len(seedHints) == 0 || len(pairs) == 0 {
		return pairs
	}
	for i := range pairs {
		pairs[i].hint, pairs[i].hasHint = lexicalHintForVectorID(pairs[i].id, seedHints)
	}
	seedPairs := prioritizedLexicalBuildPairs(pairs)
	seededIDs := make(map[string]struct{}, len(seedPairs))
	for _, pair := range seedPairs {
		seededIDs[pair.id] = struct{}{}
	}
	otherPairs := make([]hnswBuildPair, 0, len(pairs)-len(seedPairs))
	for _, pair := range pairs {
		if _, seeded := seededIDs[pair.id]; !seeded {
			otherPairs = append(otherPairs, pair)
		}
	}

	pairs = append(seedPairs, otherPairs...)
	owner.logPrintf("[HNSW] 🧭 Lexical-seeded build order: %d seeded vectors prioritized", len(seedPairs))
	return pairs
}

// A directly indexed document remains its construction anchor. Otherwise
// named/property/chunk embeddings carry the document's ranked insertion slot.
// All other chunks retain annotations for graph linking without delaying the
// next document anchor. Memory and file-backed builders share this decision.
func prioritizedLexicalBuildPairs(pairs []hnswBuildPair) []hnswBuildPair {
	anchors := make(map[vectorNodeID]struct{})
	for _, pair := range pairs {
		if pair.hasHint && pair.id == mainKeyForLexicalHint(pair.hint) {
			anchors[pair.hint.ID] = struct{}{}
		}
	}
	out := make([]hnswBuildPair, 0)
	for _, pair := range pairs {
		if !pair.hasHint {
			continue
		}
		_, hasAnchor := anchors[pair.hint.ID]
		if !hasAnchor || pair.id == mainKeyForLexicalHint(pair.hint) {
			out = append(out, pair)
		}
	}
	slices.SortFunc(out, compareLexicalBuildPairs)
	return out
}

func compareLexicalBuildPairs(left, right hnswBuildPair) int {
	if order := cmp.Compare(left.hint.Rank, right.hint.Rank); order != 0 {
		return order
	}
	return strings.Compare(left.id, right.id)
}

func (s *Service) hnswLexicalSeedHints(ft bm25Index, graphM int) nodeLexicalHints {
	if ft == nil {
		return nil
	}
	if graphM < 2 {
		graphM = DefaultHNSWConfig().M
	}
	return nodeHintsFromValues(ft.LexicalSeedHints(graphM*graphM, max(1, graphM/2)))
}

// HNSW construction receives document-keyed hints only. Cache expansion is an
// explicit, separate entryLexicalHintsForNodes projection at the key owner.
func (s *Service) hnswBuildLexicalSeedHints(ft bm25Index, graphM int) nodeLexicalHints {
	return s.hnswLexicalSeedHints(ft, graphM)
}

// takeLexicalHints gives a graph loaded from its file the hints of the text as it
// is now, as a build of the graph would have them.
func (s *Service) takeLexicalHints(graph *HNSWIndex) {
	graph.setBuildLexicalHints(s.entryLexicalHintsForNodes(s.hnswBuildLexicalSeedHints(s.fulltext(), graph.Config().M)))
}
