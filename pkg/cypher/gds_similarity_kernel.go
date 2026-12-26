package cypher

import (
	"cmp"
	"context"
	"math"
)

// The node similarity that gds.nodeSimilarity computes over a projection and
// gds.nodeSimilarity.rows.stream over a statement's rows.

// similarityGraph is what one call compares: each node's neighbours, sorted by
// target, and for each neighbour the nodes that have it. It counts the call's
// work and what the call holds.
type similarityGraph struct {
	neighbors [][]gdsEdge
	incoming  [][]int
	work      algorithmWork
	memory    memoryAccount

	seen    []int // the search that last found a node, for candidates
	search  int
	scored  []similarityScore // what the search found
	shared  []sharedNeighbor  // what the pair compared last shares
	buffers int64             // counted size of scored and shared
}

// newSimilarityGraph is a graph of nodes that share things, still without
// neighbours. Its memory account is the caller's to close.
func newSimilarityGraph(ctx context.Context, nodes, things int) (*similarityGraph, error) {
	graph := &similarityGraph{work: algorithmWorkFor(ctx), memory: memoryAccount{scope: memoryScopeFromContext(ctx)}}
	if err := graph.memory.grow(int64(nodes)*(sliceHeaderBytes+8) + int64(things)*sliceHeaderBytes); err != nil {
		return nil, err
	}
	graph.neighbors, graph.incoming, graph.seen = make([][]gdsEdge, nodes), make([][]int, things), make([]int, nodes)
	return graph, nil
}

// setNeighbors gives a node its neighbours, in an order in which equal targets
// keep their place.
func (g *similarityGraph) setNeighbors(node int, neighbors []gdsEdge) error {
	if err := g.memory.grow(int64(len(neighbors)) * (gdsEdgeBytes + 8)); err != nil {
		return err
	}
	for _, neighbor := range neighbors {
		if err := g.work.charge(); err != nil {
			return err
		}
		g.incoming[neighbor.target] = append(g.incoming[neighbor.target], node)
	}
	g.neighbors[node] = neighbors
	return sortAlgorithmWork(&g.work, neighbors, func(a, b gdsEdge) int { return cmp.Compare(a.target, b.target) })
}

// similarityRanking is what a node's similar nodes are ranked by.
type similarityRanking struct {
	metric      string // JACCARD, OVERLAP, COSINE or RESOURCE_ALLOCATION
	cutoff      float64
	includeZero bool // an explicit cutoff of 0: also nodes that share nothing
	topK        int
}

// similarityScore is one node's similarity to the compared one.
type similarityScore struct {
	target     int
	similarity float64
}

// sharedNeighbor is a neighbour that both nodes have, with its weight in the
// score: the smaller of the two.
type sharedNeighbor struct {
	node   int
	weight float64
}

// score finds the nodes similar to one with the given neighbours, among those
// that admit takes, and leaves them in scored. Only nodes that share a neighbour
// are scored, so a node costs its neighbourhood, not the graph.
func (g *similarityGraph) score(vector []gdsEdge, ranking similarityRanking, admit func(node int) bool) error {
	g.scored = g.scored[:0]
	compare := func(target int) error {
		if err := g.work.charge(); err != nil || !admit(target) {
			return err
		}
		similarity, err := g.compare(vector, g.neighbors[target], ranking.metric)
		// An undefined score (0/0) is dropped, as GDS drops it.
		if err != nil || math.IsNaN(similarity) || similarity < ranking.cutoff || similarity == 0 && !ranking.includeZero {
			return err
		}
		g.scored = append(g.scored, similarityScore{target: target, similarity: similarity})
		return g.countBuffers()
	}
	if ranking.includeZero {
		for target := range g.neighbors {
			if err := compare(target); err != nil {
				return err
			}
		}
		return nil
	}
	g.search++
	for _, neighbor := range vector {
		for _, target := range g.incoming[neighbor.target] {
			if g.seen[target] == g.search {
				if err := g.work.charge(); err != nil {
					return err
				}
				continue
			}
			g.seen[target] = g.search
			if err := compare(target); err != nil {
				return err
			}
		}
	}
	return nil
}

const similarityScoreBytes, sharedNeighborBytes = 16, 16

// countBuffers counts what the buffers have grown by.
func (g *similarityGraph) countBuffers() error {
	held := int64(cap(g.scored)*similarityScoreBytes + cap(g.shared)*sharedNeighborBytes)
	grown := held - g.buffers
	g.buffers = held
	return g.memory.grow(grown)
}

// compare is the similarity of two neighbour vectors; shared is then what they
// share. Repeated targets that survived the reading of the graph count as
// entries of their own.
func (g *similarityGraph) compare(a, b []gdsEdge, metric string) (float64, error) {
	if err := g.work.chargeUnits(len(a) + len(b)); err != nil {
		return 0, err
	}
	var intersection, union, dot, normA, normB, sumA, sumB float64
	for _, edge := range a {
		normA += edge.weight * edge.weight
		sumA += edge.weight
	}
	for _, edge := range b {
		normB += edge.weight * edge.weight
		sumB += edge.weight
	}
	g.shared = g.shared[:0]
	for i, j := 0, 0; i < len(a) || j < len(b); {
		switch {
		case j == len(b) || i < len(a) && a[i].target < b[j].target:
			union += a[i].weight
			i++
		case i == len(a) || b[j].target < a[i].target:
			union += b[j].weight
			j++
		default:
			least := math.Min(a[i].weight, b[j].weight)
			intersection += least
			union += math.Max(a[i].weight, b[j].weight)
			dot += a[i].weight * b[j].weight
			g.shared = append(g.shared, sharedNeighbor{a[i].target, least})
			i++
			j++
		}
	}
	switch metric {
	case "OVERLAP":
		return intersection / math.Min(sumA, sumB), nil
	case "COSINE":
		return dot / (math.Sqrt(normA) * math.Sqrt(normB)), nil
	case "RESOURCE_ALLOCATION":
		// The shared weights added most first: the order, and so the exact
		// float, of a Cypher sum over the shared things rarest first.
		if err := sortAlgorithmWork(&g.work, g.shared, func(a, b sharedNeighbor) int { return cmp.Compare(b.weight, a.weight) }); err != nil {
			return 0, err
		}
		sum := 0.0
		for _, neighbor := range g.shared {
			sum += neighbor.weight
		}
		return sum, nil
	}
	return intersection / union, nil
}

// explain is the shared column of a pair: each neighbour that both nodes have,
// {nodeId, weight}, most weight first and then as order has them.
func (g *similarityGraph) explain(vector []gdsEdge, target int, metric string, order func(a, b int) int, id func(node int) interface{}) ([]interface{}, error) {
	if _, err := g.compare(vector, g.neighbors[target], metric); err != nil {
		return nil, err
	}
	if err := sortAlgorithmWork(&g.work, g.shared, func(a, b sharedNeighbor) int {
		if a.weight != b.weight {
			return cmp.Compare(b.weight, a.weight)
		}
		return order(a.node, b.node)
	}); err != nil {
		return nil, err
	}
	out := make([]interface{}, len(g.shared))
	for i, neighbor := range g.shared {
		if err := g.work.charge(); err != nil {
			return nil, err
		}
		out[i] = map[string]interface{}{"nodeId": id(neighbor.node), "weight": neighbor.weight}
		if err := g.memory.growValue(out[i]); err != nil {
			return nil, err
		}
	}
	return out, nil
}
