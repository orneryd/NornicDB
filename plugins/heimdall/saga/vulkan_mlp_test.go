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

func TestVulkanSharedMLPParity(t *testing.T) {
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
	fused := m.sharedMLPStep
	if fused == nil {
		t.Skip("device lacks the float controls for fused MLP")
	}
	if got, err := fused(0, make([]float32, width), 0x1p-125); got != nil || err != nil {
		t.Fatalf("subnormal-scale input did not select the reference path: %v", err)
	}
	var compared, fallback int
	m.sharedMLPStep = func(layer int, a []float32, scale float32) ([]float32, error) {
		got, err := fused(layer, a, scale)
		if err != nil {
			return nil, err
		}
		if got == nil {
			fallback++
			return nil, nil
		}
		prefix := fmt.Sprintf("model.layers.%d.mlp.", layer)
		gates, err := m.projectQuantized(prefix+"gate_proj", a, scale)
		if err != nil {
			return nil, err
		}
		want, err := m.project(prefix+"down_proj", swiglu(gates))
		if err != nil {
			return nil, err
		}
		if !slices.EqualFunc(got, want, func(a, b float32) bool { return math.Float32bits(a) == math.Float32bits(b) }) {
			t.Fatalf("fused MLP differs from separate projections at layer %d, comparison %d", layer, compared)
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
		t.Fatal("trained decoder did not exercise the fused MLP")
	}
	t.Logf("%d bit-exact fused projections, %d reference fallbacks", compared, fallback)
}
