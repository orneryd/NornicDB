package graphrows

import (
	"context"
	"os"
	"slices"
	"testing"
)

func TestModel(t *testing.T) {
	path := os.Getenv("HGRN_IMAGE")
	if path == "" {
		t.Skip("set HGRN_IMAGE for checkpoint test")
	}
	m, err := load(path)
	if err != nil {
		t.Fatal(err)
	}
	expected := [][]int{{28705, 28705, 1024, 272, 28742, 272}, {28705, 28705, 1812, 659, 264, 324, 304, 272, 28725, 13, 1073, 582, 582, 304, 272, 4143, 304, 272, 304, 13}, {28705, 272, 368, 309, 576, 272, 1253, 2061, 28804, 13}, {28705, 272, 368, 625, 582, 582, 28804, 1684}, {28705, 403, 28723, 28725, 272, 28797, 12328, 28725, 13, 28740, 162, 143, 171, 13}}
	for j, q := range []string{"The day after Monday is", "The bicycle was repaired on Tuesday. I picked it up from the shop on Wednesday.", "Where did Mara repair the blue bike?", "When did I pick it up?", "She’s in Québec. 🚲"} {
		ids, err := m.encode(q)
		if err != nil {
			t.Fatal(err)
		}
		var s state
		var got []int
		for _, id := range ids {
			v, err := m.step(context.Background(), &s, id)
			if err != nil {
				t.Fatal(err)
			}
			scores := make([]float32, classes)
			project(v, m.head, scores, nil)
			got = append(got, slices.Index(scores, slices.Max(scores)))
		}
		if !slices.Equal(got, expected[j]) {
			t.Fatalf("reference %d: got %v, want %v", j, got, expected[j])
		}
	}
}

func TestSubsets(t *testing.T) {
	// Include every valid pattern of four signed coefficients.
	for n := 0; n < 81; n++ {
		packed := byte(0)
		var sum int
		for j, k := 0, n; j < 4; j, k = j+1, k/3 {
			sign := k%3 - 1
			sum += sign * []int{127, -127, 0, 127}[j]
			if sign > 0 {
				packed |= 1 << j
			}
			if sign < 0 {
				packed |= 16 << j
			}
		}
		x := []float32{1, -1, 0, 1}
		y := make([]float32, 1)
		project(x, projection{[]float32{1, 1, 1, 1}, []byte{0, packed}, 1}, y, []int{1})
		normalize(x, []float32{1, 1, 1, 1})
		if want := float32(sum) * (x[0] / 127); y[0] != want {
			t.Fatalf("mask %02x: got %f want %f", packed, y[0], want)
		}
	}
}
func TestImageErrors(t *testing.T) {
	if _, err := Open(""); err == nil {
		t.Fatal("empty model")
	}
	path := t.TempDir() + "/model.hm"
	if _, err := Open(path); err == nil {
		t.Fatal("missing image")
	}
	if err := os.WriteFile(path, []byte("other"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(path); err == nil {
		t.Fatal("truncated image")
	}
}
