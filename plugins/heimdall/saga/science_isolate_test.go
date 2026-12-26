//go:build scifact

package saga

import (
	"encoding/json"
	"math/rand/v2"
	"os"
	"testing"
)

// TestIsolateScience replays only public, previously selected SciFact text.
// This is an offline original-backbone control; it has no database handle.
func TestIsolateScience(t *testing.T) {
	dir := os.Getenv("SCI_ISOLATE")
	if dir == "" {
		t.Skip()
	}
	output := "isolated.jsonl"
	shuffle := os.Getenv("SCI_SHUFFLE") == "1"
	if shuffle {
		output = "shuffled.jsonl"
	}
	file, e := os.Open(dir + "/replay.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	readWeights := func(name string, n int) []float64 {
		data, e := os.ReadFile(dir + "/" + name + ".json")
		if e != nil {
			t.Fatal(e)
		}
		var v []float64
		if json.Unmarshal(data, &v) != nil || len(v) != n {
			t.Fatal(name)
		}
		return v
	}
	var plan ScienceFocus
	for j, v := range readWeights("focus", len(plan)) {
		plan[j] = float32(v)
	}
	rank := ScienceFinding(readWeights("finding", 32))
	out, e := os.Create(dir + "/" + output)
	if e != nil {
		t.Fatal(e)
	}
	defer out.Close()
	enc := json.NewEncoder(out)
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	ctx, m := t.Context(), g.model
	count := 0
	for d.More() {
		var r struct {
			ID, Claim string
			Body      []string
		}
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		if len(r.Body) != 3 {
			t.Fatal(r.ID)
		}
		seq := sequence{m: m}
		prefix, e := m.tok.encode(focusPrompt(r.Claim))
		if e != nil {
			t.Fatal(e)
		}
		x, e := seq.prefillIDs(ctx, prefix, 2)
		if e != nil {
			t.Fatal(e)
		}
		margin, e := plan.margin(r.Claim, x)
		if e != nil {
			t.Fatal(e)
		}
		focus := "effect"
		if margin >= 0 {
			focus = "number"
		}
		id, ok := m.tok.vocab["▁"+focus]
		if !ok {
			t.Fatal(focus)
		}
		if _, e = seq.step(ctx, id); e != nil {
			t.Fatal(e)
		}
		var words [3]string
		var sizes [3]int
		blank, e := m.tok.encode("\nEvidence: \nClaim: " + r.Claim + "\nIs the claim true, false or unknown? Answer:")
		if e != nil {
			t.Fatal(e)
		}
		for j, body := range r.Body {
			s := seq
			tail, e := m.tok.encode("\nEvidence: " + body + "\nClaim: " + r.Claim + "\nIs the claim true, false or unknown? Answer:")
			if e != nil || len(prefix)+len(tail)+1 > contextSize {
				t.Fatal(r.ID, e)
			}
			sizes[j] = len(tail) - 1
			if shuffle {
				// Protect the fixed wrapper and claim by matching the empty
				// evidence prompt at both ends. Preserve token count and IDs.
				a, b := 0, 0
				for a < len(blank) && a < len(tail) && blank[a] == tail[a] {
					a++
				}
				for b < len(blank)-a && b < len(tail)-a && blank[len(blank)-1-b] == tail[len(tail)-1-b] {
					b++
				}
				if a < 2 || b < 10 || len(tail)-b-a < 2 {
					t.Fatal(r.ID, a, b)
				}
				span := tail[a : len(tail)-b]
				rng := rand.New(rand.NewPCG(20261225, uint64(count*3+j)))
				rng.Shuffle(len(span), func(i, j int) { span[i], span[j] = span[j], span[i] })
			}
			h, e := s.consume(ctx, tail[1:], false, nil)
			if e != nil {
				t.Fatal(e)
			}
			scores, e := m.project("lm_head", h)
			if e != nil {
				t.Fatal(e)
			}
			words[j], _, e = m.scienceChoice(scores, "true", "false", "unknown")
			if e != nil {
				t.Fatal(e)
			}
		}
		idx := rank.selectRow(findingFeatures(r.Claim, r.Body))
		if e = enc.Encode(map[string]any{"id": r.ID, "focus": focus, "index": idx, "answers": words, "lengths": sizes}); e != nil {
			t.Fatal(e)
		}
		count++
	}
	if count != 300 {
		t.Fatal(count)
	}
}
