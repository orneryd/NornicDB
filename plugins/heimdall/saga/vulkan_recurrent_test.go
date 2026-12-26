//go:build !cgovulkan

package saga

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestVulkanRecurrentAttentionParity(t *testing.T) {
	modelDir, checkpoint := os.Getenv("SAGA_MODEL"), os.Getenv("SAGA_MLX_CHECKPOINT")
	if os.Getenv("SAGA_VULKAN") != "1" || modelDir == "" || checkpoint == "" {
		t.Skip("set SAGA_VULKAN=1, SAGA_MODEL and SAGA_MLX_CHECKPOINT for trained Vulkan parity")
	}
	g, err := Open(t.Context(), Options{
		Directory: modelDir, Vulkan: true, Loops: 2, LoopCache: "per_loop",
		ELRWeights: filepath.Join(checkpoint, "elr.bin"), HybridWeights: filepath.Join(checkpoint, "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	fused := m.recurrentStep
	if fused == nil {
		t.Skip("device lacks the float controls for fused recurrent attention")
	}
	same := func(x, y []float32) bool {
		return slices.EqualFunc(x, y, func(a, b float32) bool { return math.Float32bits(a) == math.Float32bits(b) })
	}
	var compared, fallback int
	m.recurrentStep = func(layer int, x []float32, state *[width]float32) ([]float32, error) {
		originalState := *state
		referenceState := originalState
		got, err := fused(layer, x, state)
		if err != nil {
			return nil, err
		}
		if got == nil {
			if !same(state[:], referenceState[:]) {
				t.Fatalf("fallback changed state at layer %d", layer)
			}
			fallback++
			return nil, nil
		}
		prefix := fmt.Sprintf("model.layers.%d.attn.", layer)
		y, err := m.projectRecurrentInputs(prefix, [][]float32{x})
		if err != nil {
			return nil, err
		}
		g := m.updateRecurrent(layer, prefix, &referenceState, y[0][0], y[1][0], y[2][0])
		want, err := m.project(prefix+"o_proj", g)
		if err != nil {
			return nil, err
		}
		if !same(state[:], referenceState[:]) || !same(got, want) {
			t.Fatalf("fused recurrent state or output differs at layer %d, comparison %d", layer, compared)
		}
		if compared == 0 {
			input := make([]float32, 3*width)
			var scales [3]float32
			denominator := projectionDenominator(x)
			for i, name := range recurrentInputNames(prefix) {
				scales[i] = quantizeInputInto(input[i*width:(i+1)*width], x, m.norms[name+".norm"], denominator)
			}
			packed, err := m.backend.(*gpu).SAGARecurrent(layer, input, scales, originalState[:])
			if err != nil || !same(originalState[:], referenceState[:]) || !same(packed, want) {
				t.Fatalf("host-quantized fused recurrent attention differs at layer %d: %v", layer, err)
			}
		}
		compared++
		return got, nil
	}
	s := sequence{m: m}
	x, err := s.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 32)
	if err != nil {
		t.Fatal(err)
	}
	for range 32 {
		logits, err := m.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		token, _, err := bestScore(logits)
		if err != nil {
			t.Fatal(err)
		}
		x, err = s.step(t.Context(), token)
		if err != nil {
			t.Fatal(err)
		}
	}
	if compared == 0 {
		t.Fatal("trained decoder did not exercise fused recurrent attention")
	}
	t.Logf("%d bit-exact recurrent states and outputs, %d reference fallbacks", compared, fallback)
}
