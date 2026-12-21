package graphrows

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/orneryd/nornicdb/pkg/cypher"
)

// View is a single authorized, frozen graph. Both methods must use the same
// caller and snapshot. Search returns ordered EVENT record keys, never row data.
type View interface {
	Query(context.Context, string, map[string]any) ([]map[string]any, error)
	SearchEvents(context.Context, string) ([]string, error)
}

// Only this literal read runs. Check the full small view before truncating
// candidates, so hidden duplicates in the search tail cannot break ties.
const readEvents = `MATCH (a:Actor)-[e:EVENT]->(b:Item)
RETURN e.record AS record, a.name AS actor, e.action AS action, e.past AS past, b.name AS object,
 b.key AS entity, e.place AS place, e.day AS day, e.status AS status, e.source AS source LIMIT 129`

// Guidance is an opt-in score term from a trusted, scope-specific ingestion fit.
// Its inputs are action, object and actor matches. It cannot supply rows.
type Guidance struct {
	Retrieval bool
	Attention []float64
	// ReversePresentation tests position bias without changing retrieval scores.
	ReversePresentation bool
}

func (g Guidance) bias(features [3]float64, rank int) (float64, error) {
	v := 0.0
	if g.Retrieval {
		v = features[0] + features[1] + features[2] + 1/float64(rank+1)
	}
	w := g.Attention
	if len(w) == 0 {
		return v, nil
	}
	if len(w) != 19 {
		return 0, errors.New("expected 19 coefficients")
	}
	for _, x := range w {
		if math.IsNaN(x) || math.Abs(x) > 100 {
			return 0, errors.New("invalid attention fit")
		}
	}
	var mix, mass float64
	for i, x := range features {
		a := math.Exp(w[12+i] + w[15+i]*x)
		mix += a * x
		mass += a
	}
	return v + w[18]*mix/mass, nil
}

type event struct{ record, actor, action, past, object, entity, place, day, status, source string }

func read(row map[string]any) (event, error) {
	var e event
	e.past, _ = row["past"].(string)
	for k, v := range map[string]*string{"record": &e.record, "actor": &e.actor, "action": &e.action, "object": &e.object, "entity": &e.entity, "place": &e.place, "day": &e.day, "status": &e.status, "source": &e.source} {
		*v, _ = row[k].(string)
		if strings.TrimSpace(*v) == "" {
			return event{}, fmt.Errorf("missing %s in event view", k)
		}
	}
	if _, err := time.Parse(time.DateOnly, e.day); err != nil {
		return event{}, errors.New("invalid event day")
	}
	return e, nil
}

func clean(s string) string { return strings.ToLower(strings.Join(strings.Fields(s), " ")) }
func question(q string) (string, string) {
	q = strings.TrimSuffix(clean(q), "?")
	for start, col := range map[string]string{"where did ": "place", "when did ": "day", "who ": "actor", "what happened to ": "timeline"} {
		if strings.HasPrefix(q, start) {
			return col, strings.TrimSpace(strings.TrimPrefix(q, start))
		}
	}
	return "", ""
}
func (e event) match(col, phrase string) bool {
	key := e.object
	if col == "actor" && e.past != "" && phrase == clean(e.past+" "+key) {
		return true
	}
	if col != "timeline" {
		key = e.action + " " + key
	}
	if col == "place" || col == "day" {
		key = e.actor + " " + key
	}
	return phrase == clean(key)
}
func (e event) features(q string) [3]float64 {
	var f [3]float64
	for j, field := range []string{e.action, e.object, e.actor} {
		if strings.Contains(" "+q+" ", " "+clean(field)+" ") {
			f[j] = 1
		}
	}
	if e.past != "" && strings.Contains(" "+q+" ", " "+clean(e.past)+" ") {
		f[0] = 1
	}
	return f
}

// Ask recognizes bounded who, where, when and object-history questions.
// The result is a Cypher row projection. Zero rows carry an explicit reason.
// Inference can veto a result but can never approve an ambiguous or held claim.
func (r *Reader) Ask(ctx context.Context, view View, q string, g Guidance) (*cypher.ExecuteResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	res := &cypher.ExecuteResult{Columns: []string{"actor", "action", "object", "day", "place", "source"}, Rows: [][]any{}, Metadata: map[string]any{}}
	hold := func(reason string) (*cypher.ExecuteResult, error) { res.Metadata["decision"] = reason; return res, nil }
	col, phrase := question(q)
	if col == "" || phrase == "" || len(q) > 512 {
		return hold("unsupported")
	}
	res.Metadata["requested"] = col
	rows, err := view.Query(ctx, readEvents, nil)
	if err != nil {
		return nil, err
	}
	if len(rows) > 128 {
		return hold("scope too large")
	}
	index := map[string]event{}
	var matches []event
	for _, row := range rows {
		e, err := read(row)
		if err != nil {
			return nil, err
		}
		if _, ok := index[e.record]; ok {
			return nil, errors.New("duplicate record key")
		}
		index[e.record] = e
		if e.match(col, phrase) {
			matches = append(matches, e)
		}
	}
	if len(matches) == 0 {
		return hold("unresolved")
	}
	if len(matches) > 1 && col != "timeline" {
		return hold("ambiguous")
	}
	for _, e := range matches {
		if e.entity != matches[0].entity {
			return hold("ambiguous")
		}
		if e.status != "verified" {
			return hold("unconfirmed")
		}
	}
	ids, err := view.SearchEvents(ctx, phrase)
	if err != nil {
		return nil, err
	}
	var prompt strings.Builder
	prompt.WriteString(q)
	offsets := []float64{}
	choices := []event{}
	seen := map[string]bool{}
	for _, id := range ids {
		e, ok := index[id]
		if !ok || seen[id] || e.status != "verified" {
			continue
		}
		seen[id] = true
		bias, err := g.bias(e.features(phrase), len(choices))
		if err != nil {
			return nil, err
		}
		choices = append(choices, e)
		offsets = append(offsets, bias)
		if len(choices) == len(alphabet) {
			break
		}
	}
	if len(choices) == 0 {
		return hold("no candidates")
	}
	if g.ReversePresentation {
		slices.Reverse(choices)
		slices.Reverse(offsets)
	}
	for i, e := range choices {
		fmt.Fprintf(&prompt, " %c %s %s %s", alphabet[i], e.actor, e.action, e.object)
	}
	pick, _, err := r.Select(ctx, prompt.String()+" Answer:", offsets)
	if err != nil {
		return nil, err
	}
	res.Metadata["candidates"] = len(choices)
	res.Metadata["reference"] = "X"
	if pick >= 0 {
		res.Metadata["reference"] = alphabet[pick : pick+1]
	}
	if pick < 0 || !choices[pick].match(col, phrase) {
		return hold("model disagreement")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(matches, func(a, b event) int {
		if a.day != b.day {
			return strings.Compare(a.day, b.day)
		}
		return strings.Compare(a.record, b.record)
	})
	for _, e := range matches {
		res.Rows = append(res.Rows, []any{e.actor, e.action, e.object, e.day, e.place, e.source})
	}
	res.Metadata["decision"] = "returned"
	res.Metadata["selected"] = choices[pick].record
	return res, nil
}
