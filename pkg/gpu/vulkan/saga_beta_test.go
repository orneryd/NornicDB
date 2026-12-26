//go:build !cgovulkan

package vulkan

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/orneryd/nornicdb/pkg/simd"
)

func TestSAGABetaParity(t *testing.T) {
	if simd.Info().Implementation != simd.ImplAVX2 || !IsAvailable() {
		t.Skip("Vulkan and the x86 SIMD reference are required")
	}
	d, err := NewDevice(0)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Release()
	if !d.sagaExactLayers {
		t.Skip("device lacks the float controls for ordered SAGA beta")
	}
	rng := rand.New(rand.NewPCG(2560, 42))
	weights := make([]float32, sagaDim*sagaDim)
	for i := range weights {
		weights[i] = float32(rng.IntN(2047)-1023) / 4096
	}
	var x [sagaDim]float32
	for i := range x {
		x[i] = float32(rng.NormFloat64())
	}
	for _, mode := range []struct {
		name  string
		bytes uint64
	}{
		{"lossless-fp16", 2 * sagaDim * sagaDim},
		{"fp32", 4 * sagaDim * sagaDim},
	} {
		t.Run(mode.name, func(t *testing.T) {
			g, err := d.NewTernary(sagaDim, sagaDim)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Release()
			if mode.bytes == 4*sagaDim*sagaDim {
				weights[0] = math.Nextafter32(.125, 1)
			}
			ready, err := g.PrepareSAGABeta(weights)
			if err != nil {
				t.Fatal(err)
			}
			if !ready {
				t.Skip("device-local storage unavailable")
			}
			if got := g.weights[sagaBetaWeights].size; got != mode.bytes {
				t.Fatalf("stored %d bytes, want %d", got, mode.bytes)
			}
			var y [sagaDim]float32
			if err := g.SAGABeta(y[:], x[:]); err != nil {
				t.Fatal(err)
			}
			for i, got := range y {
				want := simd.DotProduct(weights[i*sagaDim:(i+1)*sagaDim], x[:])
				if math.Float32bits(got) != math.Float32bits(want) {
					t.Fatalf("row %d: GPU got %g, SIMD reference %g", i, got, want)
				}
			}
		})
	}
}
