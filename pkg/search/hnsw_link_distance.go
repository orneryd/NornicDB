package search

import (
	"bytes"
	"context"
	"slices"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/util"
)

// How a graph chooses its links. To link one vector, a graph compares it with a
// few thousand others, so what one comparison has to fetch decides how long a
// build takes. A graph with int8 codes, the default, can compare those: they are
// in memory, wherever the originals are, and typically wrong by less than a
// thousandth of the cosine. Links between nearly equal vectors can then differ
// from those the originals give; searches find the same share of the true best
// hits either way and rank them by the originals.

// linksByCodes says what a graph's links are chosen by: its int8 codes when
// reading an original means opening a sealed row, else the originals. For 1,024
// numbers, reading a row takes 0.25 microseconds and opening one 4 (AES-256) to
// 6 (XChaCha20). A graph without int8 codes always compares the originals.
func (c *HNSWConfig) linksByCodes() bool {
	return c.rowsSealed && c.Quantization.Mode == HNSWQuantizationScalar
}

// linkCodesLocked returns the codes the graph links by, or nil for the
// originals. Caller holds h.mu.
func (h *HNSWIndex) linkCodesLocked() *hnswQuantizedVectors {
	if h.config.linksByCodes() {
		return h.quantized
	}
	return nil
}

// linkScorerLocked returns the code of a vector that is to be linked, for the
// search of its candidates (graphDistanceLocked), or nil when the graph links by
// the originals. The caller releases it and holds h.mu.
func (h *HNSWIndex) linkScorerLocked(normalized []float32) *hnswQuantizedQuery {
	if codes := h.linkCodesLocked(); codes != nil {
		return codes.query(normalized)
	}
	return nil
}

// linkContextLocked gives ctx what a search on behalf of a link compares by: a
// build looks for a vector's candidates and entry points with the same searches
// as a query, which take their scorer from the context. The caller calls done
// after the search and holds h.mu.
func (h *HNSWIndex) linkContextLocked(ctx context.Context, normalized []float32) (_ context.Context, done func()) {
	scorer := h.linkScorerLocked(normalized)
	if scorer == nil {
		return ctx, func() {}
	}
	return context.WithValue(ctx, hnswQuantizedQueryKey{}, scorer), scorer.release
}

// linkNodeLocked returns the vector id for linkDistance, and whether it can be
// compared. It reads the original only when the graph links by the originals.
// Caller holds h.mu.
func (h *HNSWIndex) linkNodeLocked(id uint32) (hnswDistNode, bool) {
	if h.linkCodesLocked() != nil {
		return hnswDistNode{id: id}, true
	}
	vec := h.vectorAtLocked(id)
	return hnswDistNode{id: id, vec: vec}, len(vec) == h.dimensions
}

// linkDistance is the distance of two vectors of a graph when links are chosen;
// codes are the graph's linkCodesLocked. Caller holds the graph's lock.
func linkDistance(codes *hnswQuantizedVectors, a, b *hnswDistNode) float32 {
	if codes != nil {
		return 1 - codes.pairDot(a.id, b.id)
	}
	return 1 - vector.DotProductSIMD(a.vec, b.vec)
}

// hasEqualVector reports whether nodes has one with the vector of node. Equal
// vectors have equal distances to every other, so choosing links compares with one
// of them: stores with repeated texts have lists full of equal vectors. All dist
// are to the same vector, so only nodes at the same dist can be equal.
func hasEqualVector(codes *hnswQuantizedVectors, nodes []hnswDistNode, node *hnswDistNode) bool {
	for i := range nodes {
		if nodes[i].dist != node.dist {
			continue
		}
		if codes == nil && slices.Equal(nodes[i].vec, node.vec) || codes != nil && codes.equalRows(nodes[i].id, node.id) {
			return true
		}
	}
	return false
}

// equalRows reports whether two int8 rows give the same distances.
func (q *hnswQuantizedVectors) equalRows(a, b uint32) bool {
	rowA, rowB := int(a)*q.stride, int(b)*q.stride
	return q.scales[a] == q.scales[b] && bytes.Equal(q.codes[rowA:rowA+q.stride], q.codes[rowB:rowB+q.stride])
}

// pairDot is the similarity of two stored vectors by their int8 codes.
func (q *hnswQuantizedVectors) pairDot(a, b uint32) float32 {
	start := int(a) * q.stride
	return q.int8Dot(q.codes[start:start+q.stride], q.scales[a], b)
}

// reserve makes room for the codes of count vectors, so that a build does not
// leave a copy behind each time they outgrow their room. The nil store of a
// graph that does not link by codes needs none.
func (q *hnswQuantizedVectors) reserve(count int) {
	if q == nil {
		return
	}
	if room, ok := util.SafeIntProduct(count, q.stride); ok {
		q.codes, q.scales = slices.Grow(q.codes, room), slices.Grow(q.scales, count)
	}
}
