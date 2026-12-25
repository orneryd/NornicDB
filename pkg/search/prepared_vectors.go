package search

import (
	"errors"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A refresh that finds changed vectors leaves indexMu before it changes
// anything, does what needs no lock, and starts again. Every search and every
// commit needs indexMu, and the vectors of a long text take a while to copy,
// normalize and compress.
var (
	errChunksNotCopied    = errors.New("search: chunk vectors are not copied yet")
	errVectorsNotPrepared = errors.New("search: vectors are not prepared yet")
)

// preparedVector is what storing a vector computes from its coordinates
// alone. The vector index takes over normalized and raw.
type preparedVector struct {
	normalized []float32
	raw        []float32 // set when the original magnitude is kept (ownedVector)
	filed      []float32 // set when vectors are stored in a file
	length     float32   // rowLength, set with filed
	code       hnswCode  // compressed for codeOf, the graph's store at the time
	codeOf     *hnswQuantizedVectors
}

// prepareNodeVectors prepares every vector entry of node by its key. It holds
// no lock while it computes. A store or a compression that was exchanged
// before the write installs its entries computes them again.
func (s *Service) prepareNodeVectors(node *storage.Node) map[string]*preparedVector {
	s.mu.RLock()
	filed := s.vectorFileStore != nil
	s.mu.RUnlock()
	s.hnswMu.RLock()
	graph := s.servingHNSW()
	s.hnswMu.RUnlock()
	var codes *hnswQuantizedVectors
	if graph != nil {
		graph.mu.RLock()
		codes = graph.quantized
		graph.mu.RUnlock()
	}
	dimensions := s.VectorIndexDimensions()
	entries := make(map[string]*preparedVector, len(node.ChunkEmbeddings)+len(node.NamedEmbeddings))
	s.forEachNodeVectorEntry(node, dimensions, func(item nodeVectorEntry) bool {
		if len(item.vector) != dimensions {
			return true // Its install reports it.
		}
		entry := &preparedVector{}
		if filed {
			entry.normalized = append([]float32(nil), item.vector...)
			vector.NormalizeInPlace(entry.normalized)
			entry.filed, entry.length = vector.Normalize(item.vector), rowLength(item.vector)
		} else {
			entry.normalized, entry.raw = ownedVector(item.vector)
		}
		if codes != nil {
			entry.code, entry.codeOf = codes.encode(entry.normalized), codes
		}
		entries[item.key] = entry
		return true
	})
	return entries
}
