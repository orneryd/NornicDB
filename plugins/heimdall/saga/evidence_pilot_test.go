package saga

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"testing"
)

// TestEvidenceSlotPilot fits only an injection scale for a synthetic lookup.
// It deliberately supplies the requested slot: this is a probe of the
// conditioning channel, not a learned parser or an answer-generation test.
func TestEvidenceSlotPilot(t *testing.T) {
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	if dir == "" {
		t.Skip("set SAGA_EVIDENCE_PILOT to the published checkpoint")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if metal == vulkan {
		t.Fatal("select exactly one physical GPU backend for this pilot")
	}
	g, err := Open(t.Context(), Options{
		Directory: dir, Loops: 2, LoopCache: "per_loop", Metal: metal, Vulkan: vulkan,
		ELRWeights: filepath.Join(dir, "pilot", "elr.bin"), HybridWeights: filepath.Join(dir, "pilot", "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	token := func(text string) []int {
		t.Helper()
		ids, err := m.tok.encode(text)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	type pair struct {
		a, b string
	}
	fit := []pair{{"red", "blue"}, {"green", "white"}}
	held := []pair{{"pink", "black"}, {"orange", "purple"}, {"gold", "silver"}}
	type report struct {
		total, positive, pairs int
		margin                 float64
	}
	run := func(pairs []pair, arm string, scale float32) report {
		t.Helper()
		var result report
		for _, p := range pairs {
			a, b := token(p.a), token(p.b)
			if len(a) != 2 || len(b) != 2 || a[1] == b[1] {
				t.Fatalf("lookup values must be distinct single tokens: %v %v", a, b)
			}
			for _, field := range []string{"Primary", "Backup"} {
				ids := token(field + " slot value:")
				m.untrainedToken = func(id int) bool { return id == ids[len(ids)-1] }
				correct := true
				for _, swap := range []bool{false, true} {
					first, second := p.a, p.b
					want, other := a[1], b[1]
					if swap {
						first, second = second, first
						want, other = other, want
					}
					selected, distractor := first, second
					if field == "Backup" {
						selected, distractor = second, first
						want, other = other, want
					}
					knowledge := selected
					switch arm {
					case "pooled":
						knowledge = "Primary " + first + " Backup " + second
					case "wrong_record", "wrong_delta":
						knowledge = distractor
					}
					decision := LoopDecision{Knowledge: knowledge, Weight: scale}
					if scale != 0 && (arm == "selected_delta" || arm == "wrong_delta") {
						delta, err := m.knowledgeEmbedding(knowledge)
						if err != nil {
							t.Fatal(err)
						}
						var squared float64
						for _, v := range delta {
							squared += float64(v) * float64(v)
						}
						if squared == 0 {
							t.Fatal("zero lookup embedding")
						}
						factor := scale / float32(math.Sqrt(squared))
						for j := range delta {
							delta[j] *= factor
						}
						decision = LoopDecision{Delta: delta}
					}
					s := sequence{m: m}
					var injections int
					if scale != 0 {
						s.loopHook = func(_ context.Context, e LoopEvent) (LoopDecision, error) {
							if e.Step != len(ids)-1 || e.Loop != 1 || e.Routing {
								return LoopDecision{}, nil
							}
							injections++
							return decision, nil
						}
					}
					var x []float32
					for _, id := range ids {
						x, err = s.step(t.Context(), id)
						if err != nil {
							t.Fatal(err)
						}
					}
					if scale != 0 && injections != 1 {
						t.Fatalf("expected one boundary injection, got %d", injections)
					}
					logits, err := m.logits(x)
					if err != nil {
						t.Fatal(err)
					}
					margin := float64(logits[want] - logits[other])
					if math.IsNaN(margin) || math.IsInf(margin, 0) {
						t.Fatal("nonfinite lookup margin")
					}
					result.total++
					result.margin += margin
					if margin > 0 {
						result.positive++
					} else {
						correct = false
					}
				}
				if correct {
					result.pairs++
				}
			}
		}
		result.margin /= float64(result.total)
		return result
	}
	selectScale := func(arm string, scales []float32) float32 {
		var bestScale float32
		bestMargin := math.Inf(-1)
		for _, scale := range scales {
			result := run(fit, arm, scale)
			t.Logf("fit %s scale=%g: %+v", arm, scale, result)
			if result.margin > bestMargin {
				bestScale, bestMargin = scale, result.margin
			}
		}
		t.Logf("%s selected_scale=%g", arm, bestScale)
		return bestScale
	}
	bestWeight := selectScale("selected_slot", []float32{0, 0.25, 1, 4})
	bestNorm := selectScale("selected_delta", []float32{0, 1, 4, 16})
	for _, arm := range []struct {
		name  string
		scale float32
	}{
		{"no_hook", 0}, {"pooled", 1}, {"selected_slot", bestWeight}, {"wrong_record", bestWeight},
		{"selected_delta", bestNorm}, {"wrong_delta", bestNorm},
	} {
		t.Logf("heldout %s scale=%g: %+v", arm.name, arm.scale, run(held, arm.name, arm.scale))
	}
}
