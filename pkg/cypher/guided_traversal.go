package cypher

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
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// Guided retrieval is a one-shot selection over the existing caller-visible
// shortlist. Neither traversal nor a field vote may nominate an extra hit.
type guidedTraversal struct {
	start              storage.NodeID
	first, last        string
	at                 time.Time
	width, pool, limit int
	fields, joint      bool
}

func parseGuidedTraversal(req map[string]any, oneShotNodes bool) (*guidedTraversal, error) {
	raw, present := req["guided"]
	if !present {
		return nil, nil
	}
	if !config.IsGuidedTraversalEnabled() {
		return nil, fmt.Errorf("experimental guided traversal is disabled (%s)", config.EnvGuidedTraversalEnabled)
	}
	if !oneShotNodes {
		return nil, errors.New("guided requires a one-shot db.retrieve request")
	}
	m, ok := raw.(map[string]any)
	if !ok {
		return nil, errors.New("guided requires a map")
	}
	g := &guidedTraversal{width: 8, pool: 100, limit: 4}
	for k, v := range m {
		switch k {
		case "type", "firstType", "startId":
			text := strings.TrimSpace(stringOr(v, ""))
			if text == "" {
				return nil, fmt.Errorf("guided.%s requires nonempty text", k)
			}
			switch k {
			case "type":
				g.last = text
			case "firstType":
				g.first = text
			case "startId":
				g.start = storage.NodeID(text)
			}
		case "asOf":
			g.at, ok = storage.CoerceTemporalTime(v)
			if !ok || g.at.IsZero() {
				return nil, errors.New("guided.asOf requires a valid instant")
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
	if v, exists := req["limit"]; exists {
		g.limit, ok = convert.ToInt(v, convert.IntegerFloat|convert.IntegerWholeFloat)
		if !ok {
			return nil, errors.New("guided limit requires an integer")
		}
	}
	if g.limit < 2 || g.limit > g.pool {
		return nil, errors.New("guided requires 2 <= limit <= pool <= 100")
	}
	if g.last == "" || g.at.IsZero() {
		return nil, errors.New("guided requires type and asOf")
	}
	if (g.start == "") != (g.first == "") {
		return nil, errors.New("guided requires startId and firstType together")
	}
	return g, nil
}

func guidedID(hit search.SearchResult) storage.NodeID {
	if hit.NodeID != "" {
		return hit.NodeID
	}
	return storage.NodeID(hit.ID)
}

// Read named fields only through the projected graph. Never use a partial
// field vote, which would silently penalize a candidate missing one field.
func guidedFields(ctx context.Context, store storage.Engine, hits []search.SearchResult, q []float32, k float64) error {
	type vote struct {
		index int
		score float64
	}
	scores := make([]vote, len(hits))
	for i, hit := range hits {
		n, err := store.GetNode(ctx, guidedID(hit))
		if err != nil {
			return err
		}
		a, b := n.NamedEmbeddings["title"], n.NamedEmbeddings["body"]
		if len(a) != len(q) || len(b) != len(q) || !usableEmbedding(a) || !usableEmbedding(b) {
			return errors.New("guided.fields requires readable title and body embeddings matching the query dimensions on every candidate")
		}
		u, v := vector.CosineSimilarity(q, a), vector.CosineSimilarity(q, b)
		if !isFinite(u) || !isFinite(v) {
			return errors.New("guided.fields requires finite cosine scores")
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

// visit only active outgoing links. Both validity fields are mandatory:
// a masked upper bound must never turn an expired link into an open one.
func (g *guidedTraversal) visit(ctx context.Context, store storage.Engine, from storage.NodeID, kind string, accept func(storage.NodeID)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	edges, err := store.ReadAdjacentEdges(ctx, statementAdjacentRead(ctx, storage.AdjacentEdgeRead{Node: from, Types: []string{kind}}))
	if err != nil {
		return err
	}
	for _, edge := range edges {
		if err := ctx.Err(); err != nil {
			return err
		}
		if edge.StartNode != from || edge.EndNode == from || edge.Type != kind {
			continue
		}
		lo, hi, hasEnd, ok := storage.ReadTemporalBounds(edge.Properties["validFrom"], edge.Properties["validTo"])
		if ok && !lo.IsZero() && hasEnd && !g.at.Before(lo) && g.at.Before(hi) {
			accept(edge.EndNode)
		}
	}
	return nil
}

// selectPair returns bridge, destination and then filler in rank order. The
// response and its backing slice can belong to the shared search cache.
func (g *guidedTraversal) selectPair(ctx context.Context, store storage.Engine, input []search.SearchResult, q []float32, k float64) ([]search.SearchResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hits := append([]search.SearchResult(nil), input[:min(len(input), g.pool)]...)
	if k <= 0 {
		k = 60
	}
	if g.fields {
		if err := guidedFields(ctx, store, hits, q, k); err != nil {
			return nil, err
		}
	}
	rank := make(map[storage.NodeID]int, len(hits))
	for i, h := range hits {
		rank[guidedID(h)] = i
	}
	allowed := make(map[storage.NodeID]bool, len(hits))
	if g.start != "" {
		if _, err := store.GetNode(ctx, g.start); errors.Is(err, storage.ErrNotFound) {
			return nil, nil
		} else if err != nil {
			return nil, err
		}
		if err := g.visit(ctx, store, g.start, g.first, func(id storage.NodeID) {
			if _, ok := rank[id]; ok {
				allowed[id] = true
			}
		}); err != nil {
			return nil, err
		}
	}
	best, a, b, expanded := -1.0, -1, -1, 0
	for i, h := range hits {
		if expanded == g.width {
			break
		}
		via := guidedID(h)
		if via == g.start || g.start != "" && !allowed[via] {
			continue
		}
		expanded++
		err := g.visit(ctx, store, via, g.last, func(id storage.NodeID) {
			j, ok := rank[id]
			if !ok || id == g.start {
				return
			}
			score := 1 / (k + float64(j+1))
			if g.joint {
				score += 1 / (k + float64(i+1))
			}
			if score > best || score == best && i == a && j < b {
				best, a, b = score, i, j
			}
		})
		if err != nil {
			return nil, err
		}
	}
	if a < 0 {
		return nil, nil
	}
	out := make([]search.SearchResult, 0, min(len(hits), g.limit))
	out = append(out, hits[a], hits[b])
	for i, h := range hits {
		if len(out) == g.limit {
			break
		}
		if i != a && i != b && guidedID(h) != g.start {
			out = append(out, h)
		}
	}
	return out, nil
}
