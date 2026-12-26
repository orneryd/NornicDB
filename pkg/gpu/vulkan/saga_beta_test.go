//go:build !cgovulkan

package vulkan

import (
	"math"
	"math/rand/v2"
	"testing"

	"github.com/orneryd/nornicdb/pkg/simd"
	"github.com/x448/float16"
)

func TestSAGABetaHalfRejectsOverflow(t *testing.T) {
	if _, err := packBetaHalf([]float32{65536}, true); err == nil {
		t.Fatal("accepted a weight that rounds to infinity")
	}
}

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
		name        string
		bytes       uint64
		approximate bool
	}{
		{"lossless-fp16", 2 * sagaDim * sagaDim, false},
		{"fp32", 4 * sagaDim * sagaDim, false},
		{"rounded-fp16", 2 * sagaDim * sagaDim, true},
	} {
		t.Run(mode.name, func(t *testing.T) {
			g, err := d.NewTernary(sagaDim, sagaDim)
			if err != nil {
				t.Fatal(err)
			}
			defer g.Release()
			prepare := g.PrepareSAGABeta
			if mode.approximate {
				prepare = g.PrepareSAGABetaFP16
			}
			if mode.name != "lossless-fp16" {
				weights[0] = .1234567
			}
			ready, err := prepare(weights)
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
			reference := weights
			if mode.approximate {
				reference = make([]float32, len(weights))
				for i, value := range weights {
					reference[i] = float16.Fromfloat32(value).Float32()
				}
			}
			for i, got := range y {
				want := simd.DotProduct(reference[i*sagaDim:(i+1)*sagaDim], x[:])
				if math.Float32bits(got) != math.Float32bits(want) {
					t.Fatalf("row %d: GPU got %g, SIMD reference %g", i, got, want)
				}
			}
		})
	}
}
