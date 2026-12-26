//go:build scifact

package saga

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"testing"
)

func TestDirectionPolicy(t *testing.T) {
	up, positive := MaskDirection("Mortality increased in adults.")
	down, negative := MaskDirection("Mortality decreased in adults.")
	if up != down || positive != 1 || negative != -1 {
		t.Fatal(up, down)
	}
	for _, q := range []string{"Mortality did not increase.", "Mortality increased and pain decreased.", "Trial in adults."} {
		if _, sign := MaskDirection(q); sign != 0 {
			t.Fatal(q)
		}
	}
	var none *DirectionTrace
	if none.Select("UNKNOWN") != "UNKNOWN" || (&DirectionTrace{}).Select("UNKNOWN") != "UNKNOWN" || (&DirectionTrace{Confident: true, Reversed: true}).Select("SUPPORT") != "CONTRADICT" || (&DirectionTrace{Confident: true}).Select("UNKNOWN") != "SUPPORT" {
		t.Fatal("direction selection")
	}
	if _, e := LoadScienceDirection([]byte(`{"threshold":0.5}`)); e == nil {
		t.Fatal("invalid weights accepted")
	}
}

func TestDirectionProbe(t *testing.T) {
	dir := os.Getenv("SCI_DIRECTION_CHECK")
	if dir == "" {
		t.Skip()
	}
	data, e := os.ReadFile(dir + "/direction.json")
	if e != nil {
		t.Fatal(e)
	}
	w, e := LoadScienceDirection(data)
	if e != nil {
		t.Fatal(e)
	}
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: os.Getenv("SAGA_METAL") == "1", Vulkan: os.Getenv("SAGA_VULKAN") == "1"})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	body := []string{"Mortality increased in adults.", "Older patients had higher mortality.", "Mortality was higher in the study group."}
	const q = "Mortality increased in adults."
	if _, e = g.ProbeDirection(t.Context(), q, body[:1], w); e == nil {
		t.Fatal("partial evidence")
	}
	a, e := g.ProbeDirection(t.Context(), q, body, w)
	if e != nil {
		t.Fatal(e)
	}
	b, e := g.ProbeDirection(t.Context(), "Mortality decreased in adults.", body, w)
	if e != nil {
		t.Fatal(e)
	}
	if a.Combined != b.Combined || a.Reversed == b.Reversed || !a.Confident || a.Reversed {
		t.Fatal(a, b)
	}
}

func TestExtractDirection(t *testing.T) {
	dir := os.Getenv("SCI_DIRECTION_FIT")
	if dir == "" {
		t.Skip()
	}
	file, e := os.Open(dir + "/papers.jsonl")
	if e != nil {
		t.Fatal(e)
	}
	defer file.Close()
	d := json.NewDecoder(file)
	d.DisallowUnknownFields()
	out, e := os.Create(dir + "/states.f32")
	if e != nil {
		t.Fatal(e)
	}
	defer out.Close()
	g, e := Open(t.Context(), Options{Directory: os.Getenv("SAGA_MODEL"), Metal: true})
	if e != nil {
		t.Fatal(e)
	}
	defer g.Close()
	count := 0
	for d.More() {
		var r struct {
			Paper, Fold int
			Title       string
			Body        []string
		}
		if e = d.Decode(&r); e != nil {
			t.Fatal(e)
		}
		mask, y := MaskDirection(r.Title)
		if y == 0 {
			continue
		}
		var body []string
		for _, j := range ScienceBundle(mask, r.Body) {
			body = append(body, r.Body[j])
		}
		if len(body) != 3 || len(directionInput(mask, body)) > 2400 {
			continue
		}
		cues := directionCues(mask, body)
		row := []float32{float32(r.Fold), float32(y)}
		row = append(row, cues[:]...)
		for _, b := range [][]string{nil, body} {
			x, e := g.model.directionState(t.Context(), mask, b)
			if e != nil {
				t.Fatal(r.Paper, e)
			}
			if len(x) != 2560 {
				t.Fatal(len(x))
			}
			row = append(row, x...)
		}
		if e = binary.Write(out, binary.LittleEndian, row); e != nil {
			t.Fatal(e)
		}
		count++
	}
	t.Log("papers", count)
}
