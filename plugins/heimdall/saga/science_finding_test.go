//go:build scifact

package saga

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"
)

func TestFindingBranches(t *testing.T) {
	dir := os.Getenv("SCI_GATE_CHECK")
	if dir == "" {
		t.Skip()
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), ScienceExperts: dir, Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	const q = "Mortality increased in patients."
	body := []string{"Study methods.", "Study period.", "Mortality decreased in patients."}
	gate := ScienceGate{0: 10, 12: -3}
	rank := ScienceFinding{0: 1}
	readCount := 0
	read := func(_ context.Context, event TokenEvent) ([]string, error) {
		readCount++
		if event.Step != 1 {
			t.Fatal(event.Step)
		}
		return body, nil
	}
	run := func(w *ScienceFinding) ScienceConsult {
		t.Helper()
		readCount = 0
		trace, err := g.ConsultScienceWithFinding(t.Context(), q, read, &gate, nil, w)
		if err != nil || readCount != 1 || trace.Route == nil || trace.Route.Reason != "conflict" || trace.Specialist == "" {
			t.Fatal(trace, err, readCount)
		}
		return trace
	}
	control := run(nil)
	selected := run(&rank)
	first := run(&ScienceFinding{})
	again := run(nil)
	if selected.Finding == nil || selected.Finding.Index != 2 || first.Finding == nil || first.Finding.Index != 0 || selected.Finding.First != first.After || first.After != first.Finding.First {
		t.Fatal("first sentence control or selection mismatch")
	}
	if control.Finding != nil || again.Finding != nil || control.Before != selected.Before || control.After != again.After || control.Specialist != again.Specialist {
		t.Fatal("original branch changed")
	}
	denied := errors.New("denied")
	for _, failure := range []string{"denied", "short", "empty", "cancel"} {
		ctx, cancel := context.WithCancel(t.Context())
		trace, err := g.ConsultScienceWithFinding(ctx, q, func(context.Context, TokenEvent) ([]string, error) {
			switch failure {
			case "denied":
				return nil, denied
			case "short":
				return body[:2], nil
			case "empty":
				return []string{"A", " ", "C"}, nil
			default:
				cancel()
				return body, nil
			}
		}, &gate, nil, &rank)
		cancel()
		if err == nil || trace != (ScienceConsult{}) {
			t.Fatal(failure, trace, err)
		}
	}
}

func TestFitFinding(t *testing.T) {
	dir := os.Getenv("SCI_FINDING_FIT")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/../gate/relevance.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	folds, e := os.Open(dir + "/../focus/train.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer folds.Close()
	d, f := json.NewDecoder(file), json.NewDecoder(folds)
	d.DisallowUnknownFields()
	f.DisallowUnknownFields()
	var claims, pairs []gateRow
	for d.More() {
		var r struct {
			relevanceExample
			Fold int
		}
		var group struct {
			Claim string
			Fold  int
			Body  []string
		}
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		if e = f.Decode(&group); e != nil {
			t.Fatal(e)
		}
		if group.Claim != r.Claim || group.Fold < 0 || group.Fold >= 5 || len(r.Packet) != 12 || len(r.Relevant) != 12 {
			t.Fatal("invalid training packet")
		}
		row := gateRow{Fold: group.Fold}
		var body []string
		for _, j := range ScienceBundle(r.Claim, r.Packet) {
			body = append(body, r.Packet[j])
			row.Hits = append(row.Hits, r.Relevant[j])
		}
		if len(body) != 3 {
			t.Fatal("incomplete triple")
		}
		row.Features = findingFeatures(r.Claim, body)
		claims = append(claims, row)
		for i, hit := range row.Hits {
			if !hit {
				continue
			}
			for j, other := range row.Hits {
				if other {
					continue
				}
				var pos, neg ScienceGate
				for k, v := range row.Features[i] {
					pos[k] = v - row.Features[j][k]
					neg[k] = -pos[k]
				}
				pairs = append(pairs, gateRow{Fold: row.Fold, Features: []ScienceGate{pos, neg}, Hits: []bool{true, false}})
			}
		}
	}
	if len(claims) != 505 || f.More() {
		t.Fatal(len(claims))
	}
	var first, ranked, wins, losses int
	for k := 0; k < 5; k++ {
		w := ScienceFinding(fitGate(pairs, k))
		for _, r := range claims {
			if r.Fold != k {
				continue
			}
			a, b := r.Hits[0], r.Hits[w.selectRow(r.Features)]
			if a {
				first++
			}
			if b {
				ranked++
			}
			if b && !a {
				wins++
			}
			if a && !b {
				losses++
			}
		}
	}
	t.Log("pairs", len(pairs), "claims", len(claims), "first", first, "ranked", ranked, "wins", wins, "losses", losses)
	b, e := json.Marshal(fitGate(pairs, -1))
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(dir+"/finding.json", b, 0600); e != nil {
		t.Fatal(e)
	}
}
