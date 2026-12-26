//go:build !cgovulkan

package saga

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

func TestVulkanOrdinarySpanParity(t *testing.T) {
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
	fused := m.ordinaryBlockStep
	if fused == nil {
		t.Skip("device lacks the float controls for fused backbone spans")
	}
	reference := *m
	reference.ordinaryBlockStep = nil
	refSeq := sequence{m: &reference}
	same := func(x, y []float32) bool {
		return slices.EqualFunc(x, y, func(a, b float32) bool { return math.Float32bits(a) == math.Float32bits(b) })
	}
	var compared, fallback int
	m.ordinaryBlockStep = func(start, end int, x []float32, state *[layers][width]float32, pass *elrPass) (bool, error) {
		want := slices.Clone(x)
		var expectedState [layers][width]float32
		copy(expectedState[start:end], state[start:end])
		done, err := fused(start, end, x, state, pass)
		if err != nil {
			return false, err
		}
		if done {
			if err := refSeq.runBlock(t.Context(), start, end, want, &expectedState, pass, nil, LoopEvent{}); err != nil {
				return false, err
			}
			compared++
		} else {
			fallback++
		}
		if !same(x, want) {
			t.Fatalf("span %d:%d changed residual: committed=%t", start, end, done)
		}
		for layer := start; layer < end; layer++ {
			if !same(state[layer][:], expectedState[layer][:]) {
				t.Fatalf("span %d:%d changed recurrent state at layer %d: committed=%t", start, end, layer, done)
			}
		}
		return done, nil
	}
	s := sequence{m: m}
	x, err := s.prefill(t.Context(), prompt("Monday, Tuesday, Wednesday,"), 32)
	if err != nil {
		t.Fatal(err)
	}
	for range 32 {
		logits, err := m.decodeLogits(x)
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
		t.Fatal("trained decoder did not exercise a fused span")
	}
	t.Logf("%d bit-exact fused spans, %d unchanged states on fallback", compared, fallback)
}
