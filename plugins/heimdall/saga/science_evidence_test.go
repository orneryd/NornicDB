//go:build scifact

package saga

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"testing"
)

// Recheck selection on the saved live packets without opening any judgments.
func TestEvidenceReproduction(t *testing.T) {
	root := os.Getenv("SCI_VERIFY_RANK")
	if root == "" {
		t.Skip()
	}
	read := func(name string, consume func(*json.Decoder)) {
		f, e := os.Open(root + "/" + name)
		if e != nil {
			t.Fatal(e)
		}
		defer f.Close()
		d := json.NewDecoder(f)
		for d.More() {
			consume(d)
		}
	}
	var w EvidenceWeights
	read("reproduction/evidence.json", func(d *json.Decoder) {
		if e := d.Decode(&w); e != nil {
			t.Fatal(e)
		}
	})
	text := map[string]string{}
	length := map[string]int{}
	read("sentences.jsonl", func(d *json.Decoder) {
		var s struct {
			Paper, Text string
			Index       int
		}
		if e := d.Decode(&s); e != nil {
			t.Fatal(e)
		}
		length[s.Paper] = max(length[s.Paper], s.Index+1)
		text[fmt.Sprintf("%s:%d", s.Paper, s.Index)] = s.Text
	})
	claims := map[string]string{}
	read("../queries.vectors", func(d *json.Decoder) {
		var q struct {
			ID   string `json:"_id"`
			Text string
		}
		if e := d.Decode(&q); e != nil {
			t.Fatal(e)
		}
		claims[q.ID] = strings.TrimSpace(q.Text)
	})
	selected := map[string][]string{}
	read("endpoint-reads.jsonl", func(d *json.Decoder) {
		var r struct {
			Claim string
			Arms  map[string][]string
		}
		if e := d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		keys := r.Arms["guided"]
		var packet []string
		var lengths []int
		for _, k := range keys {
			p, _, _ := strings.Cut(k, ":")
			packet = append(packet, text[k])
			lengths = append(lengths, length[p])
		}
		if claims[r.Claim] == "" {
			t.Fatal("missing claim")
		}
		for _, i := range w.Bundle(claims[r.Claim], packet, keys, lengths) {
			selected[r.Claim] = append(selected[r.Claim], keys[i])
		}
	})
	n := 0
	read("endpoint-answers.jsonl", func(d *json.Decoder) {
		var a struct {
			ID   string
			Arms map[string]struct{ Sources []string }
		}
		if e := d.Decode(&a); e != nil {
			t.Fatal(e)
		}
		if !slices.Equal(selected[a.ID], a.Arms["guided"].Sources) {
			t.Fatal("selection mismatch", a.ID)
		}
		n++
	})
	if len(selected) != 300 || n != 300 {
		t.Fatal(len(selected), n)
	}
}

type relevanceExample struct {
	Claim        string
	Packet, Keys []string
	Lengths      []int
	Relevant     []bool
}

func TestFitEvidence(t *testing.T) {
	third := os.Getenv("SCI_THIRD") == "1"
	dir := os.Getenv("SCI_RELEVANCE")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/relevance.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	var rows []relevanceExample
	var pairs [][]EvidenceWeights
	owner := map[string]int{}
	var parent []int
	find := func(i int) int {
		for parent[i] != i {
			i = parent[i]
		}
		return i
	}
	for d.More() {
		var r relevanceExample
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		n := len(rows)
		rows = append(rows, r)
		parent = append(parent, n)
		pairs = append(pairs, nil)
		if len(r.Packet) != len(r.Keys) || len(r.Packet) != len(r.Lengths) || len(r.Packet) != len(r.Relevant) {
			t.Fatal("invalid packet")
		}
		f := evidenceFeatures(r.Claim, r.Packet, r.Keys, r.Lengths)
		var frozen []int
		if third {
			frozen = ScienceBundle(r.Claim, r.Packet)[:2]
		}
		for i, a := range f {
			if !r.Relevant[i] {
				continue
			}
			paper, _, _ := strings.Cut(r.Keys[i], ":")
			if previous, ok := owner[paper]; ok {
				parent[find(n)] = find(previous)
			}
			owner[paper] = n
			if slices.Contains(frozen, i) {
				continue
			}
			for j, b := range f {
				if r.Relevant[j] || slices.Contains(frozen, j) {
					continue
				}
				var delta EvidenceWeights
				for k := range a {
					delta[k] = a[k] - b[k]
				}
				pairs[n] = append(pairs[n], delta)
			}
		}
	}
	if len(rows) != 505 {
		t.Fatal(len(rows))
	}
	for fold := 0; fold <= 5; fold++ {
		var train []EvidenceWeights
		for i, v := range pairs {
			if find(i)%5 != fold {
				train = append(train, v...)
			}
		}
		if len(train) == 0 {
			t.Fatal("empty training split")
		}
		w := fitRelevance(train)
		if fold == 5 {
			t.Log(len(rows), len(train), w)
			b, e := json.Marshal(w)
			if e != nil {
				t.Fatal(e)
			}
			name := "evidence.json"
			if third {
				name = "third.json"
			}
			if e = os.WriteFile(dir+"/"+name, b, 0600); e != nil {
				t.Fatal(e)
			}
			continue
		}
		var count int
		var first, anyHit [2]int
		for i, r := range rows {
			if find(i)%5 != fold {
				continue
			}
			count++
			pick := w.Bundle
			if third {
				pick = w.CompleteBundle
			}
			for method, ids := range [][]int{ScienceBundle(r.Claim, r.Packet), pick(r.Claim, r.Packet, r.Keys, r.Lengths)} {
				for rank, j := range ids {
					if r.Relevant[j] {
						if rank == 0 {
							first[method]++
						}
						anyHit[method]++
						break
					}
				}
			}
		}
		t.Log("fold", fold, "n", count, "first", first, "any", anyHit)
	}
}

func fitRelevance(pairs []EvidenceWeights) EvidenceWeights {
	var w EvidenceWeights
	for step := 0; step < 300; step++ {
		var grad EvidenceWeights
		for _, x := range pairs {
			score := 0.
			for j, v := range x {
				score += w[j] * v
			}
			mult := 1 / (1 + math.Exp(score))
			for j, v := range x {
				grad[j] += v * mult
			}
		}
		for j := range w {
			w[j] += 2 * (grad[j]/float64(len(pairs)) - .002*w[j])
		}
	}
	return w
}

func TestEvidenceBundle(t *testing.T) {
	w := EvidenceWeights{12: 1}
	packet := []string{"opening", "next", "last", "last"}
	selected := w.Bundle("claim", packet, []string{"1:0", "1:1", "1:2", "2:3"}, []int{3, 3, 3, 4})
	if len(selected) != 3 || selected[0] != 2 || selected[1] != 1 || selected[2] != 0 {
		t.Fatal(selected)
	}
}
