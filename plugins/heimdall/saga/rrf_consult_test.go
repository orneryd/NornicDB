package saga

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"testing"
	"unicode/utf8"
)

type rrfPilotPassage struct {
	ID   string
	Text string
}

type rrfPilotRow struct {
	ID, Claim, Label string
	Passages         []rrfPilotPassage
	Complete         bool
}

// The archive stores fused order, not fused scores. Apply a separate
// reciprocal rank discount to the passage vectors, then equalize L2.
func rankPilotDelta(vectors [][]float32, mode string) []float32 {
	delta := make([]float32, width)
	for i, vec := range vectors {
		weight := float32(1)
		switch mode {
		case "discount":
			weight = 1 / float32(61+i)
		case "reverse":
			weight = 1 / float32(60+len(vectors)-i)
		}
		for j, v := range vec {
			delta[j] += weight * v
		}
	}
	scale := 1 / float32(math.Sqrt(magnitude(delta)))
	for j := range delta {
		delta[j] *= scale
	}
	return delta
}

func TestRRFConsultationPilot(t *testing.T) {
	file := os.Getenv("SAGA_RRF_PILOT")
	if file == "" {
		t.Skip("set SAGA_RRF_PILOT to a sealed rank-ordered evidence fixture")
	}
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	var rows []rrfPilotRow
	if err := json.Unmarshal(data, &rows); err != nil || len(rows) != 6 {
		t.Fatalf("invalid evidence fixture: %v", err)
	}
	seen := map[string]bool{}
	labels := map[string]int{}
	for _, row := range rows {
		if row.ID == "" || seen[row.ID] || row.Claim == "" || !utf8.ValidString(row.Claim) ||
			len(row.Passages) != 10 || (row.Label != "SUPPORT" && row.Label != "CONTRADICT") {
			t.Fatal("malformed evidence case", row.ID)
		}
		seen[row.ID] = true
		labels[row.Label]++
		passages := map[string]bool{}
		for _, p := range row.Passages {
			if p.ID == "" || p.Text == "" || passages[p.ID] || !utf8.ValidString(p.Text) {
				t.Fatal("malformed evidence passage", row.ID, p.ID)
			}
			passages[p.ID] = true
		}
	}
	if labels["SUPPORT"] != 3 || labels["CONTRADICT"] != 3 {
		t.Fatal("expected two equally sized classes")
	}
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if dir == "" || metal == vulkan {
		t.Fatal("specify the published checkpoint and one physical GPU")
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
	token := func(value string) int {
		t.Helper()
		ids, err := m.tok.encode(value)
		if err != nil || len(ids) != 2 || m.tok.decode(ids[1:]) != value {
			t.Fatalf("invalid single-token readout %q: %v", value, err)
		}
		return ids[1]
	}
	yes, no := token("Yes"), token("No")
	type result struct {
		correct, greedy int
		margin          float64
	}
	modes := []string{"none", "uniform", "discount", "reverse"}
	out := make(map[string]result)
	for _, row := range rows {
		var vectors [][]float32
		for _, p := range row.Passages {
			ids, err := m.tok.encode(p.Text)
			if err != nil || len(ids) <= 1 {
				t.Fatalf("encode passage %q: %v", p.ID, err)
			}
			ids = ids[1:min(len(ids), 65)]
			vec, temp := make([]float32, width), make([]float32, width)
			for _, id := range ids {
				m.embed(id, temp)
				for j, v := range temp {
					vec[j] += v / float32(len(ids))
				}
			}
			vectors = append(vectors, vec)
		}
		ids, err := m.tok.encode("Is the claim supported by the evidence? Answer Yes or No.\nClaim: " + row.Claim + "\nAnswer:")
		if err != nil {
			t.Fatal(err)
		}
		m.untrainedToken = func(id int) bool { return id == ids[len(ids)-1] }
		for _, mode := range modes {
			var delta []float32
			if mode != "none" {
				delta = rankPilotDelta(vectors, mode)
				if norm := magnitude(delta); math.IsNaN(norm) || math.Abs(norm-1) > 1e-4 {
					t.Fatalf("invalid pilot delta norm %g", norm)
				}
			}
			calls := 0
			s := sequence{m: m, loopHook: func(_ context.Context, e LoopEvent) (LoopDecision, error) {
				if e.Step == len(ids)-1 && e.Loop == 1 && !e.Routing {
					calls++
					return LoopDecision{Delta: delta}, nil
				}
				return LoopDecision{}, nil
			}}
			x, err := s.prefillIDs(t.Context(), ids, 1)
			if err != nil || calls != 1 {
				t.Fatalf("expected one boundary consultation: %d, %v", calls, err)
			}
			scores, err := m.logits(x)
			if err != nil {
				t.Fatal(err)
			}
			want, other := yes, no
			if row.Label == "CONTRADICT" {
				want, other = no, yes
			}
			top, _, err := bestScore(scores)
			if err != nil {
				t.Fatal(err)
			}
			margin := float64(scores[want] - scores[other])
			got := out[mode]
			got.margin += margin
			if margin > 0 {
				got.correct++
			}
			if top == want {
				got.greedy++
			}
			out[mode] = got
			t.Logf("case=%s mode=%s complete=%t margin=%+.5f greedy=%q", row.ID, mode, row.Complete, margin, m.tok.decode([]int{top}))
		}
	}
	for _, mode := range modes {
		got := out[mode]
		t.Logf("%s forced_choice=%d/6 greedy_correct=%d/6 mean_margin=%+.5f", mode, got.correct, got.greedy, got.margin/6)
	}
}
