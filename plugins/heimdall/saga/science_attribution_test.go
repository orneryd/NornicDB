//go:build scifact

package saga

import (
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
)

func TestAttributionMask(t *testing.T) {
	body := []string{"Risk of death increased in adults.", "Trial results.", "Other findings."}
	w := ScienceAttribution{0: -1, 18: 4}
	a := w.Score("Risk of death increased in adults.", body)
	b := w.Score("Risk of death decreased in adults.", body)
	if a != b || a <= .5 || w.Score("Risk of death increased.", body[:2]) != 0 || w.Score("No increase in risk.", body) != 0 {
		t.Fatal(a, b)
	}
}

func TestFitAttribution(t *testing.T) {
	dir := os.Getenv("SCI_ATTR_FIT")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/../direction/papers.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	type paper struct {
		Paper, Fold int
		Title       string
		Body        []string
	}
	var papers []paper
	var masks []string
	var tokens []map[string]bool
	var bundles [][]string
	bundle := func(mask string, body []string) []string {
		var triple []string
		for _, j := range ScienceBundle(mask, body) {
			triple = append(triple, body[j])
		}
		return triple
	}
	for d.More() {
		var r paper
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		mask, y := MaskDirection(r.Title)
		if y == 0 {
			continue
		}
		body := bundle(mask, r.Body)
		if len(body) != 3 || len(directionInput(mask, body)) > 2400 {
			continue
		}
		papers = append(papers, r)
		masks = append(masks, mask)
		tokens = append(tokens, words(strings.ReplaceAll(mask, "[MASK]", " ")))
		bundles = append(bundles, body)
	}
	if len(papers) != 720 {
		t.Fatal(len(papers))
	}
	split := func(f int) int {
		if f < 7 {
			return 0
		}
		if f == 7 {
			return 1
		}
		return 2
	}
	var train []gateRow
	var held [3][]gateRow
	var pairs [][3]int
	for i, r := range papers {
		best, j := -1., -1
		for k, p := range papers {
			if p.Paper == r.Paper || split(p.Fold) != split(r.Fold) {
				continue
			}
			hits := 0
			for key := range tokens[i] {
				if tokens[k][key] {
					hits++
				}
			}
			score := float64(hits) / math.Sqrt(float64(max(1, len(tokens[i])*len(tokens[k]))))
			if score > best {
				best, j = score, k
			}
		}
		if j < 0 {
			t.Fatal(i)
		}
		other := bundle(masks[i], papers[j].Body)
		if len(other) != 3 {
			t.Fatal(j)
		}
		row := gateRow{Features: []ScienceGate{attributionFeatures(masks[i], bundles[i]), attributionFeatures(masks[i], other)}, Hits: []bool{true, false}}
		s := split(r.Fold)
		held[s] = append(held[s], row)
		if s == 0 {
			train = append(train, row)
		}
		pairs = append(pairs, [3]int{r.Paper, papers[j].Paper, s})
	}
	w := fitGate(train, -1)
	for s, rows := range held {
		var accepted, rejected, preferred, coverage int
		for _, r := range rows {
			a, b := w.score(r.Features[0]), w.score(r.Features[1])
			if a >= .5 {
				accepted++
			}
			if b < .5 {
				rejected++
			}
			if a > b {
				preferred++
			}
			if r.Features[0][18] > r.Features[1][18] {
				coverage++
			}
		}
		t.Log("split", s, "pairs", len(rows), "accepted", accepted, "rejected", rejected, "preferred", preferred, "union overlap preferred", coverage)
	}
	for name, obj := range map[string]any{"attribution": w, "pairs": pairs} {
		b, e := json.Marshal(obj)
		if e != nil {
			t.Fatal(e)
		}
		if e = os.WriteFile(dir+"/"+name+".json", b, 0600); e != nil {
			t.Fatal(e)
		}
	}
}
