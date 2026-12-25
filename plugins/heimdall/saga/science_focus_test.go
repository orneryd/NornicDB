//go:build scifact

package saga

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"testing"
)

func TestExtractFocus(t *testing.T) {
	dir := os.Getenv("SCI_FOCUS_FIT")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/train.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	out, e := os.Create(dir + "/features.f32")
	if e != nil {
		t.Fatal(e)
	}
	defer out.Close()
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	m := g.model
	count := 0
	for d.More() {
		var r struct {
			Claim string
			Body  []string
			Fold  int
		}
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		seq := sequence{m: m}
		ids, e := m.tok.encode(focusPrompt(r.Claim))
		if e != nil {
			t.Fatal(e)
		}
		x, e := seq.prefillIDs(t.Context(), ids, 2)
		if e != nil {
			t.Fatal(e)
		}
		if len(x) != 2560 {
			t.Fatal(len(x))
		}
		row := []float32{float32(r.Fold), 0, 0}
		for _, s := range r.Body {
			if quantity.MatchString(s) {
				row[1] = 1
			}
		}
		if quantity.MatchString(r.Claim) {
			row[2] = 1
		}
		if e = binary.Write(out, binary.LittleEndian, append(row, x...)); e != nil {
			t.Fatal(e)
		}
		count++
	}
	if count != 505 {
		t.Fatal(count)
	}
}

func TestFocusParity(t *testing.T) {
	dir := os.Getenv("SCI_FOCUS_PARITY")
	if dir == "" {
		t.Skip()
	}
	b, e := os.ReadFile(dir + "/focus.json")
	if e != nil {
		t.Fatal(e)
	}
	var weights []float32
	if json.Unmarshal(b, &weights) != nil || len(weights) != len(ScienceFocus{}) {
		t.Fatal("invalid focus weights")
	}
	plan := ScienceFocus(weights)
	file, e := os.Open(dir + "/claims.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	out, e := os.Create(dir + "/metal-focus.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer out.Close()
	enc := json.NewEncoder(out)
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	count := 0
	for d.More() {
		var r struct {
			ID    int
			Claim string
		}
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		seq := sequence{m: g.model}
		ids, e := g.model.tok.encode(focusPrompt(r.Claim))
		if e != nil {
			t.Fatal(e)
		}
		x, e := seq.prefillIDs(t.Context(), ids, 2)
		if e != nil {
			t.Fatal(e)
		}
		m, e := plan.margin(r.Claim, x)
		if e != nil {
			t.Fatal(e)
		}
		if e = enc.Encode(map[string]any{"id": r.ID, "margin": m}); e != nil {
			t.Fatal(e)
		}
		count++
	}
	if count != 300 {
		t.Fatal(count)
	}
}
