//go:build scifact

package saga

import (
	"encoding/json"
	"os"
	"strings"
	"testing"
)

func TestScopeVeto(t *testing.T) {
	w := ScienceGate{12: 3, 16: 1}
	for _, tc := range []struct{ q, s, want string }{
		{"Mortality increased.", "Mortality decreased.", "conflict"},
		{"Mortality increased.", "Mortality increased. There was no change in pain.", "relevant"},
		{"Mortality increased.", "Mortality decreased and pain increased.", "relevant"},
		{"Mortality increased.", "Pain decreased.", "relevant"},
	} {
		if r := w.Route(tc.q, []string{tc.s}); r.Reason != tc.want {
			t.Fatal(tc, r)
		}
	}
	w[16] = -1
	if r := w.Route("Mortality increased.", []string{"Mortality decreased."}); r.Blocked != "alignment" {
		t.Fatal(r)
	}
}

func TestFitScope(t *testing.T) {
	dir := os.Getenv("SCI_SCOPE_FIT")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/../gate/relevance.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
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
		if len(r.Keys) != 12 || len(r.Relevant) != 12 || len(r.Packet) != 12 || r.Fold < 0 || r.Fold >= 5 {
			t.Fatal("bad example")
		}
		papers := map[string]bool{}
		for j, y := range r.Relevant {
			if y {
				papers[strings.Split(r.Keys[j], ":")[0]] = true
			}
		}
		row := gateRow{Fold: r.Fold}
		hasOther := false
		for j, k := range r.Keys {
			if !papers[strings.Split(k, ":")[0]] {
				continue
			}
			f, _ := scopeFeatures(r.Claim, r.Packet[j])
			row.Features = append(row.Features, f)
			row.Hits = append(row.Hits, r.Relevant[j])
			hasOther = hasOther || !r.Relevant[j]
		}
		if hasOther {
			rows = append(rows, row)
		}
	}
	if len(rows) != 283 {
		t.Fatal(len(rows))
	}
	var conf [2][2]int
	var first, best int
	for fold := 0; fold < 5; fold++ {
		w := fitGate(rows, fold)
		for _, r := range rows {
			if r.Fold != fold {
				continue
			}
			idx := 0
			for j, f := range r.Features {
				y, p := 0, 0
				if r.Hits[j] {
					y = 1
				}
				if w.score(f) >= .5 {
					p = 1
				}
				conf[y][p]++
				if w.score(f) > w.score(r.Features[idx]) {
					idx = j
				}
			}
			if r.Hits[0] {
				first++
			}
			if r.Hits[idx] {
				best++
			}
		}
	}
	t.Log("claims", len(rows), "first", first, "learned", best, "actual x predicted", conf)
	b, e := os.ReadFile(dir + "/../gate/gate.json")
	if e != nil {
		t.Fatal(e)
	}
	var base []float64
	if json.Unmarshal(b, &base) != nil || len(base) != 16 {
		t.Fatal("bad base")
	}
	w := fitGate(rows, -1)
	b, e = json.Marshal(append(base, w[:16]...))
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(dir+"/gate.json", b, 0600); e != nil {
		t.Fatal(e)
	}
}
