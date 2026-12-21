package search

import (
	"context"
	"errors"
	"sort"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
)

type guidedBridge struct {
	id    storage.NodeID
	score float64
}

// breadthFirst visits a prefix of BFS. Relevance only orders bridges at
// equal depth. Once the budget runs out no deeper layer may be opened.
func (g *GuidedTraversal) breadthFirst(ctx context.Context, store storage.Engine, hits []SearchResult, rank pathRanks, q []float32) ([]SearchResult, error) {
	frontier := []guidedBridge{{id: g.start}}
	seen := map[storage.NodeID]bool{g.start: true}
	found := make([]int, len(hits))
	out := make([]SearchResult, 0, min(g.limit, len(hits)))
	remaining := g.width
	semantic := vector.Neo4jCosineVectorValid(q)
	for hop := 1; hop <= g.depth && len(frontier) > 0 && len(out) < len(hits); hop++ {
		var next []guidedBridge
		for _, from := range frontier {
			if hop > 1 {
				if remaining == 0 {
					break
				}
				remaining--
			}
			err := g.visit(ctx, store, from.id, g.last, func(id storage.NodeID, e storage.EdgeID) {
				rank.each(id, e, func(i int) {
					if found[i] == 0 && !g.isStart(hits[i]) {
						found[i] = hop
					}
				})
				if !seen[id] && hop < g.depth && remaining > 0 {
					seen[id] = true
					next = append(next, guidedBridge{id: id, score: -2})
				}
			})
			if err != nil {
				return nil, err
			}
		}
		// Keep the original fused order among results reached at the same hop.
		for i, d := range found {
			if d == hop {
				out = append(out, hits[i])
				if len(out) == g.limit {
					return out, nil
				}
			}
		}
		if remaining == 0 || len(out) == len(hits) {
			break
		}
		// Only score where the order could change which paths are expanded.
		if len(next) > remaining {
			if semantic && g.index != nil {
				if err := g.index.scoreGuidedBridges(ctx, next, q); err != nil {
					return nil, err
				}
			} else if semantic {
				for i, bridge := range next {
					if err := ctx.Err(); err != nil {
						return nil, err
					}
					n, err := store.GetNode(ctx, bridge.id)
					if errors.Is(err, storage.ErrNotFound) {
						continue
					}
					if err != nil {
						return nil, err
					}
					if v := n.GetDefaultEmbedding(); len(v) == len(q) && vector.Neo4jCosineVectorValid(v) {
						next[i].score = vector.CosineSimilarity(q, v)
					}
				}
			}
			sort.Slice(next, func(i, j int) bool {
				if next[i].score != next[j].score {
					return next[i].score > next[j].score
				}
				return next[i].id < next[j].id
			})
			next = next[:remaining]
		}
		frontier = next
	}
	return out, nil
}

// scoreGuidedBridges borrows only the default vector, following the same
// precedence as Node.GetDefaultEmbedding. Missing index entries tie by ID.
func (s *Service) scoreGuidedBridges(ctx context.Context, bridges []guidedBridge, q []float32) error {
	if len(q) != s.VectorIndexDimensions() {
		return nil
	}
	normalized := vector.Normalize(q)
	s.indexMu.RLock()
	defer s.indexMu.RUnlock()

	for i, bridge := range bridges {
		if err := ctx.Err(); err != nil {
			return err
		}
		id := string(bridge.id)
		key := s.nodeNamedVector[id]["default"]
		if key == "" {
			chunks := s.nodeChunkVectors[id]
			if len(chunks) == 0 {
				continue
			}
			key = chunks[0]
		}
		if score, ok := s.scoreVectorIDDot(normalized, key); ok && score >= -1 && score <= 1 {
			bridges[i].score = score
		}
	}
	return nil
}
