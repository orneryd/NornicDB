//go:build scifact

package saga

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
)

func TestScienceGateRestore(t *testing.T) {
	dir := os.Getenv("SCI_GATE_CHECK")
	if dir == "" {
		t.Skip()
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), ScienceExperts: dir, Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	const claim = "Mortality increased in patients."
	w := ScienceGate{0: 10, 12: -3}
	check := func() string {
		s, e := g.CompleteProblem(t.Context(), "Differentiate: 6 x + 1\nAnswer:", 4)
		if e != nil {
			t.Fatal(e)
		}
		return s
	}
	original := check()
	for _, tc := range []struct{ sentence, reason string }{
		{"Mortality decreased in patients.", "conflict"},
		{"Mortality increased in patients.", "relevant"},
		{"Other outcomes decreased.", "weak"},
	} {
		count := 0
		trace, e := g.ConsultScienceWithGate(t.Context(), claim, func(ctx context.Context, event TokenEvent) ([]string, error) {
			count++
			return []string{tc.sentence, "Sample description.", "Study period."}, nil
		}, &w)
		if e != nil || count != 1 || trace.Route == nil || trace.Route.Reason != tc.reason || trace.Specialist == "" {
			t.Fatal(trace, e, count)
		}
		if check() != original {
			t.Fatal("original generation changed after consultation")
		}
	}
	denied := errors.New("denied")
	plan := ScienceFocus{0: -1, 1: 2}
	for _, tc := range []struct{ q, focus string }{{claim, "effect"}, {"Mortality increased by 5%.", "number"}} {
		calls := 0
		trace, e := g.ConsultScienceWithFocus(t.Context(), tc.q, func(context.Context, TokenEvent) ([]string, error) {
			calls++
			return []string{claim, "Sample description.", "Study period."}, nil
		}, &w, &plan)
		if e != nil || calls != 1 || trace.Focus != tc.focus || trace.OriginalFocus == "" || trace.FocusMargin == nil || check() != original {
			t.Fatal(trace, e, calls)
		}
	}
	rejected, e := g.ConsultScienceWithFocus(t.Context(), claim, func(context.Context, TokenEvent) ([]string, error) { return nil, denied }, &w, &plan)
	if !errors.Is(e, denied) || rejected != (ScienceConsult{}) {
		t.Fatal(rejected, e)
	}
	trace, e := g.ConsultScienceWithGate(t.Context(), claim, func(context.Context, TokenEvent) ([]string, error) { return nil, denied }, &w)
	if !errors.Is(e, denied) || trace != (ScienceConsult{}) {
		t.Fatal(trace, e)
	}
}

func TestGateReasons(t *testing.T) {
	w := ScienceGate{0: 10, 12: -3}
	for _, tc := range []struct{ body, want string }{
		{"Mortality decreased in patients.", "conflict"},
		{"Mortality increased in patients.", "relevant"},
		{"Mortality increased in patients; no other data.", "relevant"},
		{"Other outcomes decreased.", "weak"},
	} {
		r := w.Route("Mortality increased in patients.", []string{tc.body})
		if r.Reason != tc.want {
			t.Fatal(tc, r)
		}
	}
}

type gateRow struct {
	Features []ScienceGate
	Hits     []bool
	Fold     int
}

func fitGate(rows []gateRow, exclude int) ScienceGate {
	var w ScienceGate
	var counts [2]int
	for _, r := range rows {
		if r.Fold == exclude {
			continue
		}
		for _, y := range r.Hits {
			if y {
				counts[1]++
			} else {
				counts[0]++
			}
		}
	}
	for step := 0; step < 400; step++ {
		var grad ScienceGate
		for _, r := range rows {
			if r.Fold == exclude {
				continue
			}
			for i, f := range r.Features {
				y := 0
				if r.Hits[i] {
					y = 1
				}
				scale := (float64(y) - w.score(f)) / (2 * float64(counts[y]))
				for j, a := range f {
					grad[j] += scale * a
				}
			}
		}
		for j := range w {
			w[j] += 2 * (grad[j] - .002*w[j])
		}
	}
	return w
}
func TestFitScienceGate(t *testing.T) {
	dir := os.Getenv("SCI_GATE_FIT")
	if dir == "" {
		t.Skip()
	}
	f, e := os.Open(dir + "/relevance.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer f.Close()
	d := json.NewDecoder(f)
	d.DisallowUnknownFields()
	var rows []gateRow
	for d.More() {
		var r struct {
			relevanceExample
			Fold int
		}
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		if r.Fold < 0 || r.Fold >= 5 || len(r.Packet) != 12 || len(r.Relevant) != 12 {
			t.Fatal("invalid fit row")
		}
		row := gateRow{Fold: r.Fold}
		var body []string
		for _, j := range ScienceBundle(r.Claim, r.Packet) {
			body = append(body, r.Packet[j])
			row.Hits = append(row.Hits, r.Relevant[j])
		}
		row.Features = gateFeatures(r.Claim, body)
		rows = append(rows, row)
	}
	if len(rows) != 505 {
		t.Fatal(len(rows))
	}
	var conf [2][2]int
	var best, first, total int
	for fold := 0; fold < 5; fold++ {
		w := fitGate(rows, fold)
		for _, r := range rows {
			if r.Fold != fold {
				continue
			}
			idx := 0
			for i, x := range r.Features {
				pred, y := 0, 0
				if w.score(x) >= .5 {
					pred = 1
				}
				if r.Hits[i] {
					y = 1
				}
				conf[y][pred]++
				if w.score(x) > w.score(r.Features[idx]) {
					idx = i
				}
			}
			if r.Hits[idx] {
				best++
			}
			if r.Hits[0] {
				first++
			}
			total++
		}
	}
	t.Log("grouped", total, "first", first, "learned", best, "actual x predicted", conf)
	base := fitGate(rows, -1)
	b, e := json.Marshal(base[:16])
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(dir+"/gate.json", b, 0600); e != nil {
		t.Fatal(e)
	}
}
