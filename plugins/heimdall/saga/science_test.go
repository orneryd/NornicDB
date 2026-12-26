//go:build scifact

package saga

import (
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"os"
	"slices"
	"testing"
)

func TestScienceBundle(t *testing.T) {
	packet := []string{"A result", "A result ", "unrelated", "another finding"}
	if got := ScienceBundle("A result", packet); len(got) != 3 || got[0] != 0 || slices.Contains(got, 1) {
		t.Fatal(got)
	}
	if got := ScienceBundle("anything", nil); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestClaimLogProbability(t *testing.T) {
	// Compare the batched continuation likelihood to independent serial steps.
	if os.Getenv("SCI_CHECK") == "" {
		t.Skip()
	}
	g, err := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Vulkan: os.Getenv("SAGA_VULKAN") == "1", Metal: os.Getenv("SAGA_METAL") == "1"})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	prefix := []int{1, 308, 502, 114}
	claim := []int{314, 734, 582, 378, 128, 144, 1987, 1253, 3, 8, 202, 924, 178, 951}
	got, pooled, last, err := m.claimScores(t.Context(), prefix, claim, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	_, fastPool, fastLast, err := m.claimScores(t.Context(), prefix, claim, nil, false)
	if err != nil || !slices.Equal(pooled, fastPool) || !slices.Equal(last, fastLast) {
		t.Fatal("skipping likelihood changed states", err)
	}
	seq := sequence{m: m}
	var x []float32
	for _, id := range prefix {
		x, err = seq.step(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
	}
	for i, id := range claim {
		v, e := m.logits(x)
		if e != nil {
			t.Fatal(e)
		}
		var total float64
		for _, score := range v {
			total += math.Exp(float64(score))
		}
		ref := float64(v[id]) - math.Log(total)
		if math.Abs(ref-got[i]) > 1e-5 || math.IsNaN(got[i]) {
			t.Fatal(i, ref, got[i])
		}
		x, err = seq.step(t.Context(), id)
		if err != nil {
			t.Fatal(err)
		}
	}
	if !slices.Equal(x, last) {
		t.Fatal("final state differs")
	}
}

func TestScienceRankFit(t *testing.T) {
	root := os.Getenv("SCI_TRAIN")
	if root == "" {
		t.Skip()
	}
	in, e := os.Open(root + "/rank.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer in.Close()
	dec := json.NewDecoder(in)
	type group struct {
		x [][]float64
		y []bool
		n int
	}
	var groups []group
	for {
		var r struct {
			Claim        string
			Packet, Gold []string
		}
		if e := dec.Decode(&r); e == io.EOF {
			break
		} else if e != nil {
			t.Fatal(e)
		}
		g := group{x: RankFeatures(r.Claim, r.Packet)}
		for _, s := range r.Packet {
			ok := slices.Contains(r.Gold, s)
			g.y = append(g.y, ok)
			if ok {
				g.n++
			}
		}
		if g.n == 0 {
			t.Fatal("missing rationale")
		}
		groups = append(groups, g)
	}
	if len(groups) != 505 {
		t.Fatal(len(groups))
	}
	// Listwise cross entropy, uniform target over annotated sentences.
	var weights [12]float64
	for epoch := 0; epoch < 800; epoch++ {
		var grad [12]float64
		for _, g := range groups {
			scores := make([]float64, len(g.x))
			for i, row := range g.x {
				for j, v := range row {
					scores[i] += weights[j] * v
				}
			}
			top := slices.Max(scores)
			var z float64
			for i, v := range scores {
				scores[i] = math.Exp(v - top)
				z += scores[i]
			}
			for i, row := range g.x {
				d := scores[i] / z
				if g.y[i] {
					d -= 1 / float64(g.n)
				}
				for j, v := range row {
					grad[j] += d * v
				}
			}
		}
		for j, w := range weights {
			weights[j] -= 1.5 * (grad[j]/float64(len(groups)) + .002*w)
		}
	}
	raw, e := json.Marshal(weights)
	if e != nil {
		t.Fatal(e)
	}
	if e = os.WriteFile(root+"/rank.json", raw, 0600); e != nil {
		t.Fatal(e)
	}
	t.Log(len(groups), weights)
}

func TestRelationInputs(t *testing.T) {
	if len(measurements("IL-6, p53, CD4")) != 0 {
		t.Fatal("identifier parsed as measurement")
	}
	if !measurements("3 months and 20 percent")["20%"] {
		t.Fatal("percent")
	}
	if len(ScienceRelations("a", []string{"b"})) != 24 {
		t.Fatal("shape")
	}
}

func TestExportRelations(t *testing.T) {
	root := os.Getenv("SCI_TRAIN")
	if root == "" {
		t.Skip()
	}
	for _, name := range []string{"../v3", "."} {
		in, e := os.Open(root + "/" + name + "/train.jsonl")
		if e != nil {
			t.Fatal(e)
		}
		defer in.Close()
		out, e := os.Create(root + "/" + name + "/relations.bin")
		if e != nil {
			t.Fatal(e)
		}
		defer out.Close()
		dec := json.NewDecoder(in)
		for {
			var r struct {
				Claim  string
				Packet []string
			}
			if e := dec.Decode(&r); e == io.EOF {
				break
			} else if e != nil {
				t.Fatal(e)
			}
			body := slices.Clone(r.Packet)
			if name == "." {
				slices.Reverse(body)
			} else {
				body = nil
				for _, j := range ScienceBundle(r.Claim, r.Packet) {
					body = append(body, r.Packet[j])
				}
			}
			if e := binary.Write(out, binary.LittleEndian, ScienceRelations(r.Claim, body)); e != nil {
				t.Fatal(e)
			}
		}
	}
}

func TestScienceTrain(t *testing.T) {
	root := os.Getenv("SCI_TRAIN")
	if root == "" {
		t.Skip()
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	in, e := os.Open(root + "/train.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer in.Close()
	out, e := os.Create(root + "/features.bin")
	if e != nil {
		t.Fatal(e)
	}
	defer out.Close()
	dec := json.NewDecoder(in)
	for i := 0; ; i++ {
		var r struct {
			Claim  string
			Packet []string
		}
		if e := dec.Decode(&r); e == io.EOF {
			break
		} else if e != nil {
			t.Fatal(e)
		}
		var f []float32
		if os.Getenv("SCI_MULTI") == "1" {
			var selected []string
			for _, j := range ScienceBundle(r.Claim, r.Packet) {
				selected = append(selected, r.Packet[j])
			}
			if os.Getenv("SCI_FIXED") == "1" {
				selected = slices.Clone(r.Packet)
				// MultiProbe reverses its input. Preserve original paper order.
				slices.Reverse(selected)
			}
			f, e = g.MultiProbe(t.Context(), r.Claim, selected, true)
		} else {
			f, _, e = g.ScienceProbe(t.Context(), r.Claim, r.Packet)
		}
		if e != nil {
			t.Fatal(i, e)
		}
		if e := binary.Write(out, binary.LittleEndian, f); e != nil {
			t.Fatal(e)
		}
		if i%100 == 0 {
			t.Log(i, len(f))
		}
	}
}
