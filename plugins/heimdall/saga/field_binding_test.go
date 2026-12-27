package saga

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

// A research-only selector trained on lookup addresses. Values and record
// identities are deliberately absent from its features.
type bindingWeights [4]float64

func bindingFeatures(question, field string) bindingWeights {
	words := strings.Fields(glossaryKey(question))
	i := slices.Index(words, field)
	x := bindingWeights{1}
	if i >= 0 {
		x[1] = 1
		if i > 0 && words[i-1] == "not" {
			x[2] = 1
		}
		if i == len(words)-1 {
			x[3] = 1
		}
	}
	return x
}

func (w bindingWeights) score(x bindingWeights) float64 {
	var z float64
	for i := range w {
		z += w[i] * x[i]
	}
	return 1 / (1 + math.Exp(-z))
}

// Require one confident match. A missing or ambiguous address cannot
// contribute a token bias.
func (w bindingWeights) selectField(question string, fields [2]string) int {
	selected := -1
	for i, field := range fields {
		if w.score(bindingFeatures(question, field)) >= 0.9 {
			if selected >= 0 {
				return -1
			}
			selected = i
		}
	}
	return selected
}

type bindingRow struct {
	question string
	fields   [2]string
	values   [2]string
	address  int
}

func bindingRows(train bool) []bindingRow {
	fields := [2]string{"primary", "backup"}
	values := [][2]string{{"red", "blue"}, {"green", "white"}}
	if !train {
		fields = [2]string{"east", "west"}
		values = [][2]string{{"gold", "silver"}, {"pink", "black"}, {"orange", "purple"}}
	}
	var rows []bindingRow
	for n, pair := range values {
		for i, field := range fields {
			q := "Read " + field
			if !train {
				q = "Which color for " + field + "?"
			}
			if n%2 == 1 {
				q += ", not " + fields[1-i]
			}
			for _, vals := range [][2]string{pair, {pair[1], pair[0]}} {
				rows = append(rows, bindingRow{q, fields, vals, i})
			}
		}
	}
	return rows
}

func fitBinding(rows []bindingRow) bindingWeights {
	var w bindingWeights
	for range 200 {
		for _, row := range rows {
			for i, field := range row.fields {
				x := bindingFeatures(row.question, field)
				target := 0.0
				if i == row.address {
					target = 1
				}
				residual := target - w.score(x)
				for j := range w {
					w[j] += 0.1 * residual * x[j]
				}
			}
		}
	}
	return w
}

func TestBindingSelector(t *testing.T) {
	w := fitBinding(bindingRows(true))
	for _, row := range bindingRows(false) {
		if w.selectField(row.question, row.fields) != row.address {
			t.Fatal(row.question, w)
		}
	}
	for _, q := range []string{"read north", "read east and west", "not east", "read eastern"} {
		if w.selectField(q, [2]string{"east", "west"}) != -1 {
			t.Fatal("unsafe selection", q)
		}
	}
}

func TestFieldBindingPilot(t *testing.T) {
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	if dir == "" {
		t.Skip("set SAGA_EVIDENCE_PILOT to the published checkpoint")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if metal == vulkan {
		t.Fatal("select exactly one GPU")
	}
	g, err := Open(t.Context(), Options{
		Directory: dir, Metal: metal, Vulkan: vulkan, Loops: 2, LoopCache: "per_loop",
		ELRWeights: filepath.Join(dir, "pilot", "elr.bin"), HybridWeights: filepath.Join(dir, "pilot", "hybrid.bin"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer g.Close()
	m := g.model
	train, held := bindingRows(true), bindingRows(false)
	ids := map[string]int{}
	seen := map[string]bool{}
	for split, rows := range [][]bindingRow{train, held} {
		for i, r := range rows {
			if r.address < 0 || r.address > 1 || r.values[0] == r.values[1] ||
				r.fields[0] == r.fields[1] || r.question == "" || r.fields[0] == "" || r.fields[1] == "" {
				t.Fatal("invalid lookup trace", r)
			}
			if i%2 == 1 && (rows[i-1].question != r.question || rows[i-1].address != r.address ||
				rows[i-1].values != [2]string{r.values[1], r.values[0]}) {
				t.Fatal("unpaired trace")
			}
			for _, v := range r.values {
				tokens, err := m.tok.encode(v)
				if err != nil || len(tokens) != 2 || m.tok.decode(tokens[1:]) != v || split == 1 && seen[v] {
					t.Fatal("invalid or leaked value", v)
				}
				ids[v] = tokens[1]
				if split == 0 {
					seen[v] = true
				}
			}
		}
	}
	w := fitBinding(train)
	pack := func(r bindingRow) string {
		return r.fields[0] + ": " + r.values[0] + "\n" + r.fields[1] + ": " + r.values[1] + "\n" + r.question + "\nColor:"
	}
	logits := func(r bindingRow) []float32 {
		s := sequence{m: m}
		x, err := s.prefill(t.Context(), pack(r), 1)
		if err != nil {
			t.Fatal(err)
		}
		scores, err := m.logits(x)
		if err != nil {
			t.Fatal(err)
		}
		return scores
	}
	var bias float32
	for _, r := range train {
		scores := logits(r)
		gap := slices.Max(scores) - scores[ids[r.values[r.address]]]
		if !finite(gap) {
			t.Fatal("invalid logit gap")
		}
		bias = min(float32(32), max(bias, gap+1))
	}
	t.Logf("fit rows=%d weights=%v bias=%.5f", len(train), w, bias)
	for _, arm := range []string{"two_loop", "one_loop", "one_expert"} {
		m.loops, m.hybrid.top = 2, 2
		if arm == "one_loop" {
			m.loops = 1
		}
		if arm == "one_expert" {
			m.hybrid.top = 1
		}
		var selected, plain, correct, swapped, wrong, changed int
		previous := false
		for i, r := range held {
			scores := logits(r)
			want := ids[r.values[r.address]]
			if slices.Index(scores, slices.Max(scores)) == want {
				plain++
			}
			slot := w.selectField(r.question, r.fields)
			if slot == r.address {
				selected++
			}
			if slot < 0 {
				previous = false
				continue
			}
			predict := func(slot int) int {
				adjusted := slices.Clone(scores)
				if err := applyBias(adjusted, map[int]float32{ids[r.values[slot]]: bias}); err != nil {
					t.Fatal(err)
				}
				return slices.Index(adjusted, slices.Max(adjusted))
			}
			prediction := predict(slot)
			// Check the real greedy hook path against the offline readout.
			input, err := m.tok.encode(pack(r))
			if err != nil {
				t.Fatal(err)
			}
			answer, err := m.decodeWith(t.Context(), input, h.GenerateParams{MaxTokens: 1},
				func(_ context.Context, e TokenEvent) (Decision, error) {
					return Decision{Bias: map[int]float32{ids[r.values[slot]]: bias}}, nil
				}, nil)
			if err != nil || answer != m.tok.decode([]int{prediction}) {
				t.Fatalf("hook parity: %q vs token %d: %v", answer, prediction, err)
			}
			if prediction != slices.Index(scores, slices.Max(scores)) {
				changed++
			}
			if predict(1-slot) == want {
				wrong++
			}
			if prediction == want {
				correct++
				if i%2 == 1 && previous {
					swapped++
				}
			}
			previous = prediction == want
			t.Logf("%s %q %v selected=%d top=%q", arm, r.question, r.values, slot, m.tok.decode([]int{prediction}))
		}
		t.Logf("%s held=%d selected=%d prompt_only=%d biased=%d swapped_pairs=%d wrong_field=%d changed=%d",
			arm, len(held), selected, plain, correct, swapped, wrong, changed)
	}
}
