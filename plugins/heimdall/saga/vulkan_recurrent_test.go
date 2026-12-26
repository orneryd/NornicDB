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
	m.recurrentStep = func(layer int, a []float32, scales [3]float32, state *[width]float32) ([]float32, error) {
		referenceState := *state
		got, err := fused(layer, a, scales, state)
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
		y, err := m.backend.(recurrentProjector).MultiplyRecurrentInputs(recurrentInputNames(prefix), a, 1)
		if err != nil {
			return nil, err
		}
		for i := range y {
			y[i] *= scales[i/width]
		}
		g := m.updateRecurrent(layer, prefix, &referenceState, y[:width], y[width:2*width], y[2*width:])
		want, err := m.project(prefix+"o_proj", g)
		if err != nil {
			return nil, err
		}
		if !same(state[:], referenceState[:]) || !same(got, want) {
			t.Fatalf("fused recurrent state or output differs at layer %d, comparison %d", layer, compared)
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
