//go:build amd64 && !nosimd && !cgovulkan

package saga

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	cpufeatures "golang.org/x/sys/cpu"
)

func TestOrderedFiLM(t *testing.T) {
	if !cpufeatures.X86.HasAVX {
		t.Skip("AVX unavailable")
	}
	rng := rand.New(rand.NewPCG(48, 16))
	values := func(n int) []float32 {
		x := make([]float32, n)
		for i := range x {
			x[i] = float32(rng.NormFloat64())
		}
		return x
	}
	down, up := values(width*elrRank), values(width*elrRank)
	film := elrFiLM{
		scale: values(width), shift: values(width), gate: values(elrRank),
		elrProjection: &elrProjection{down: down, up: up},
	}
	packed := film
	packed.elrProjection = &elrProjection{
		down: slices.Clone(down), up: slices.Clone(up), apply: applyOrderedFiLM,
	}
	scratch := make([]float32, width*elrRank)
	packFiLMRows(scratch, packed.down, width)
	packFiLMRows(scratch, packed.up, elrRank)
	for range 4 {
		want := values(width)
		got := slices.Clone(want)
		film.input(want)
		packed.input(got)
		for i := range got {
			if math.Float32bits(got[i]) != math.Float32bits(want[i]) {
				t.Fatalf("lane %d: packed FiLM got %g, want %g", i, got[i], want[i])
			}
		}
	}
}
