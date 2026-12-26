package search

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/convert"
	math "github.com/orneryd/nornicdb/pkg/math/libm"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Traversal can ask the serving index to score a frontier without holding
// its mutable fields or taking ownership of vector publication.
type guidedBridgeScorer interface {
	scoreGuidedBridges(context.Context, []guidedBridge, []float32) error
}

// GuidedTraversal selects paths over the existing caller-visible
// shortlist. Neither traversal nor a field vote may nominate an extra hit.
type GuidedTraversal struct {
	start              storage.NodeID
	database           string
	chunks             *guidedChunks
	index              guidedBridgeScorer
	direction          storage.AdjacentEdgeDirection
	depth              int
	policy             storage.EdgeMatchReadPolicy
	statement          storage.Engine
	authorizeNode      NodeAuthorizationFunc
	first, last        string
	at                 time.Time
	width, pool, limit int
	fields, joint      bool
}

// ParseGuidedTraversal validates the optional guided map shared by retrieval
// transports. Limit belongs to the enclosing search, not the traversal.
func ParseGuidedTraversal(m map[string]any, limit int) (*GuidedTraversal, error) {
	if m == nil {
		return nil, nil
	}
	if !config.IsGuidedTraversalEnabled() {
		return nil, fmt.Errorf("experimental guided traversal is disabled (%s)", config.EnvGuidedTraversalEnabled)
	}
	g := &GuidedTraversal{width: 8, pool: 100, limit: limit}
	var ok bool
	for k, v := range m {
		switch k {
		case "type", "firstType", "startId":
			text, _ := v.(string)
			text = strings.TrimSpace(text)
			if text == "" {
				return nil, fmt.Errorf("guided.%s requires nonempty text", k)
			}
			switch k {
			case "type":
				g.last = text
			case "firstType":
				g.first = text
			case "startId":
				if strings.ContainsRune(text, 0) {
					return nil, errors.New("guided.startId requires a local node ID or an element ID")
				}
				if kind, db, id, ok := storage.ParseElementID(text); ok {
					if db == "" || id == "" {
						return nil, errors.New("guided.startId requires a complete element identifier")
					}
					g.database, text = db, id
					if kind == "5" {
						text = string(storage.EdgeEndpointID(storage.EdgeID(id)))
					}
				}
				g.start = storage.NodeID(text)
			}
		case "asOf":
			g.at, ok = storage.CoerceTemporalTime(v)
			if !ok || g.at.IsZero() {
				return nil, errors.New("guided.asOf requires a valid instant")
			}
		case "direction":
			switch v {
			case "outgoing":
				g.direction = storage.AdjacentOutgoing
			case "incoming":
				g.direction = storage.AdjacentIncoming
			case "both":
				g.direction = storage.AdjacentBoth
			default:
				return nil, errors.New("guided.direction requires outgoing, incoming or both")
			}
		case "maxDepth":
			g.depth, ok = convert.ToInt(v, convert.IntegerFloat|convert.IntegerWholeFloat)
			if !ok || g.depth < 1 || g.depth > 16 {
				return nil, errors.New("guided.maxDepth must be between 1 and 16")
			}
		case "pool", "width":
			n, valid := convert.ToInt(v, convert.IntegerFloat|convert.IntegerWholeFloat)
			if !valid || n < 1 || n > 100 || k == "width" && n > 32 {
				return nil, fmt.Errorf("invalid guided.%s", k)
			}
			if k == "width" {
				g.width = n
			} else {
				g.pool = n
			}
		case "fields", "joint":
			flag, valid := v.(bool)
			if !valid {
				return nil, fmt.Errorf("guided.%s requires a boolean", k)
			}
			if k == "fields" {
				g.fields = flag
			} else {
				g.joint = flag
			}
		default:
			return nil, fmt.Errorf("unknown guided option %q", k)
		}
	}
	if limit < 0 || limit > g.pool || limit == 1 && g.depth == 0 {
		return nil, errors.New("guided limit must fit pool and allow both results for a pair")
	}
	if g.depth > 0 && (g.start == "" || g.joint || g.first != "") {
		return nil, errors.New("guided.maxDepth requires startId and a single repeated type, without joint or firstType")
	}
	if g.last == "" || g.depth == 0 && g.at.IsZero() {
		return nil, errors.New("guided requires type and pair selection also requires asOf")
	}
	if g.depth == 0 && (g.start == "") != (g.first == "") {
		return nil, errors.New("guided requires startId and firstType together")
	}
	return g, nil
}

func guidedID(hit SearchResult) storage.NodeID {
	if hit.NodeID != "" {
		return hit.NodeID
	}
	return storage.NodeID(hit.ID)
}

// Read named fields only through the projected graph. Never use a partial
// field vote, which would silently penalize a candidate missing one field.
func guidedFields(ctx context.Context, store storage.Engine, hits []SearchResult, q []float32, k float64, verified map[storage.NodeID]*storage.Node) error {
	type vote struct {
		index int
		score float64
	}
	scores := make([]vote, len(hits))
	for i, hit := range hits {
		if hit.Relationship != nil {
			return fmt.Errorf("%w: guided.fields requires node candidates", ErrInvalidGuidance)
		}
		n := verified[guidedID(hit)]
		if n == nil {
			var err error
			n, err = store.GetNode(ctx, guidedID(hit))
			if err != nil {
				return err
			}
		}
		a, b := n.NamedEmbeddings["title"], n.NamedEmbeddings["body"]
		if len(a) != len(q) || len(b) != len(q) || !vector.Neo4jCosineVectorValid(a) || !vector.Neo4jCosineVectorValid(b) {
			return fmt.Errorf("%w: guided.fields requires readable title and body embeddings matching the query dimensions on every candidate", ErrInvalidGuidance)
		}
		u, v := vector.CosineSimilarity(q, a), vector.CosineSimilarity(q, b)
		if math.IsNaN(u) || math.IsInf(u, 0) || math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("%w: guided.fields requires finite cosine scores", ErrInvalidGuidance)
		}
		scores[i] = vote{i, v + (u-v)/(1+math.Exp(10*(v-u)))}
	}
	sort.SliceStable(scores, func(i, j int) bool { return scores[i].score > scores[j].score })
	combined := make(map[storage.NodeID]float64, len(hits))
	for i, s := range scores {
		h := hits[s.index]
		combined[guidedID(h)] = h.RRFScore + 1/(k+float64(i+1))
	}
	sort.SliceStable(hits, func(i, j int) bool { return combined[guidedID(hits[i])] > combined[guidedID(hits[j])] })
	return nil
}

func (g *GuidedTraversal) authorizedNode(ctx context.Context, store storage.Engine, id storage.NodeID) (*storage.Node, error) {
	node, err := store.GetNode(ctx, id)
	if err != nil {
		return nil, err
	}
	allowed, err := authorizeContinuationNode(ctx, g.authorizeNode, node)
	if err != nil {
		return nil, err
	}
	if !allowed {
		return nil, resultstream.ErrInvalidated
	}
	return node, nil
}

// visit only active links. Both validity fields are mandatory:
// a masked upper bound must never turn an expired link into an open one.
func (g *GuidedTraversal) visit(ctx context.Context, store storage.Engine, from storage.NodeID, kind string, accept func(storage.NodeID, storage.EdgeID)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	edges, err := store.ReadAdjacentEdges(ctx, storage.AdjacentEdgeRead{Direction: g.direction, ReadPolicy: g.policy, Node: from, Types: []string{kind}})
	if err != nil {
		return err
	}
	for _, edge := range edges {
		if err := ctx.Err(); err != nil {
			return err
		}
		if edge == nil || edge.Type != kind || edge.StartNode == edge.EndNode {
			continue
		}
		to := edge.EndNode
		if edge.StartNode != from {
			if edge.EndNode != from || g.direction == storage.AdjacentOutgoing {
				continue
			}
			to = edge.StartNode
		} else if g.direction == storage.AdjacentIncoming {
			continue
		}
		if id, typed := storage.ParseEdgeEndpointID(to); typed {
			if _, err := store.GetEdge(ctx, id); errors.Is(err, storage.ErrNotFound) {
				continue
			} else if err != nil {
				return err
			}
		}
		if !g.active(edge) {
			continue
		}
		if g.authorizeNode != nil {
			if _, typed := storage.ParseEdgeEndpointID(to); !typed {
				if _, err := g.authorizedNode(ctx, store, to); err != nil {
					return err
				}
			}
		}
		accept(to, edge.ID)
	}
	return nil
}

func (g *GuidedTraversal) active(edge *storage.Edge) bool {
	if g.at.IsZero() {
		return true
	}
	lo, hi, hasEnd, ok := storage.ReadTemporalBounds(edge.Properties["validFrom"], edge.Properties["validTo"])
	return ok && !lo.IsZero() && hasEnd && !g.at.Before(lo) && g.at.Before(hi)
}

// The same local ID can denote a node and a relationship. A step can
// establish either hit, but only the exact traversed edge gets edge credit.
type pathRanks struct {
	nodes map[storage.NodeID]int
	edges map[storage.EdgeID]int
}

func (r pathRanks) each(id storage.NodeID, edge storage.EdgeID, accept func(int)) {
	if target, typed := storage.ParseEdgeEndpointID(id); typed {
		if i, ok := r.edges[target]; ok && target != edge {
			accept(i)
		}
	} else if i, ok := r.nodes[id]; ok {
		accept(i)
	}
	if i, ok := r.edges[edge]; ok {
		accept(i)
	}
}

func (g *GuidedTraversal) selectPath(ctx context.Context, store storage.Engine, input []SearchResult, q []float32, k float64) ([]SearchResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hits := append([]SearchResult(nil), input[:min(len(input), g.pool)]...)
	var verified map[storage.NodeID]*storage.Node
	if g.authorizeNode != nil {
		if g.fields {
			verified = make(map[storage.NodeID]*storage.Node, len(hits))
		}
		for _, hit := range hits {
			if hit.Relationship != nil {
				continue
			}
			id := guidedID(hit)
			node, err := g.authorizedNode(ctx, store, id)
			if err != nil {
				return nil, err
			}
			if verified != nil {
				verified[id] = node
			}
		}
	}
	if k <= 0 {
		k = 60
	}
	if g.fields {
		if err := guidedFields(ctx, store, hits, q, k, verified); err != nil {
			return nil, err
		}
	}
	rank := pathRanks{nodes: make(map[storage.NodeID]int, len(hits)), edges: make(map[storage.EdgeID]int)}
	for i, h := range hits {
		if h.Relationship != nil {
			rank.edges[h.Relationship.ID] = i
		} else {
			rank.nodes[guidedID(h)] = i
		}
	}
	if g.start != "" {
		var err error
		if id, typed := storage.ParseEdgeEndpointID(g.start); typed {
			_, err = store.GetEdge(ctx, id)
		} else {
			_, err = g.authorizedNode(ctx, store, g.start)
		}
		if errors.Is(err, storage.ErrNotFound) {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
	}
	if g.depth > 0 {
		return g.breadthFirst(ctx, store, hits, rank, q)
	}
	return g.pair(ctx, store, hits, rank, k)
}

func (g *GuidedTraversal) pair(ctx context.Context, store storage.Engine, hits []SearchResult, rank pathRanks, k float64) ([]SearchResult, error) {
	allowed := make([]storage.NodeID, len(hits))
	if g.start != "" {
		if err := g.visit(ctx, store, g.start, g.first, func(id storage.NodeID, e storage.EdgeID) {
			rank.each(id, e, func(i int) { allowed[i] = id })
		}); err != nil {
			return nil, err
		}
	}
	// Several ranked hits can lead through the same node, such as parallel
	// first relationships. Count the node once and keep the two best
	// destinations so a hit can be excluded from pairing with itself.
	bridges := make(map[storage.NodeID][2]int, g.width)
	best, a, b := -1.0, -1, -1
	for i, h := range hits {
		via := allowed[i]
		if g.start == "" {
			via = guidedID(h)
			if h.Relationship != nil {
				// Projected search properties can omit validity fields.
				edge, err := store.GetEdge(ctx, h.Relationship.ID)
				if errors.Is(err, storage.ErrNotFound) {
					continue
				}
				if err != nil {
					return nil, err
				}
				if !g.active(edge) {
					continue
				}
				via = edge.EndNode
				if g.direction == storage.AdjacentIncoming {
					via = edge.StartNode
				}
			}
		}
		if via == "" || via == g.start {
			continue
		}
		destinations, visited := bridges[via]
		if !visited {
			if len(bridges) == g.width {
				continue
			}
			destinations = [2]int{len(hits), len(hits)}
			err := g.visit(ctx, store, via, g.last, func(id storage.NodeID, e storage.EdgeID) {
				if id == g.start {
					return
				}
				rank.each(id, e, func(j int) {
					if j < destinations[0] {
						destinations[0], destinations[1] = j, destinations[0]
					} else if j > destinations[0] && j < destinations[1] {
						destinations[1] = j
					}
				})
			})
			if err != nil {
				return nil, err
			}
			bridges[via] = destinations
		}
		j := destinations[0]
		if j == i {
			j = destinations[1]
		}
		if j == len(hits) {
			continue
		}
		score := 1 / (k + float64(j+1))
		if g.joint {
			score += 1 / (k + float64(i+1))
		}
		if score > best {
			best, a, b = score, i, j
		}
	}
	if a < 0 {
		return nil, nil
	}
	out := make([]SearchResult, 0, min(len(hits), g.limit))
	out = append(out, hits[a], hits[b])
	for i, h := range hits {
		if len(out) == g.limit {
			break
		}
		if i != a && i != b && !g.isStart(h) {
			out = append(out, h)
		}
	}
	return out, nil
}

func (g *GuidedTraversal) isStart(h SearchResult) bool {
	if h.Relationship == nil {
		return guidedID(h) == g.start
	}
	id, ok := storage.ParseEdgeEndpointID(g.start)
	return ok && h.Relationship.ID == id
}
