package saga

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

// Typed evidence supplied by the fixture. No parsing or authorization of
// arbitrary retrieved prose is claimed by this pilot.
type consultSpan struct {
	subject string
	field   string
	status  string
	value   string
}

func (s consultSpan) text() string {
	return fmt.Sprintf("%s: %s %s is %s.", s.subject, s.status, s.field, s.value)
}

type consultFocus struct{ subject, field, status string }

func (q consultFocus) question() string {
	return fmt.Sprintf("What is the %s %s for %s? Give the site name only.", q.status, q.field, q.subject)
}

func selectConsultSpan(q consultFocus, spans []consultSpan) (consultSpan, bool) {
	var result consultSpan
	found := false
	for _, s := range spans {
		if s.subject != q.subject || s.field != q.field || s.status != q.status || s.value == "" {
			continue
		}
		if found {
			return consultSpan{}, false
		}
		result, found = s, true
	}
	return result, found
}

func TestConsultSpanSelection(t *testing.T) {
	q := consultFocus{"lark yard", "destination", "approved"}
	negated := consultSpan{"lark yard", "destination", "not approved", "East Annex"}
	chosen := consultSpan{"lark yard", "destination", "approved", "West Annex"}
	if s, ok := selectConsultSpan(q, []consultSpan{negated, chosen}); !ok || s != chosen {
		t.Fatal("misbound negated span", s)
	}
	for _, rows := range [][]consultSpan{{negated}, {chosen, chosen}} {
		if s, ok := selectConsultSpan(q, rows); ok || s != (consultSpan{}) {
			t.Fatal("missing or ambiguous span must abstain", s)
		}
	}
}

func TestRRFSpanSelectionPilot(t *testing.T) {
	dir := os.Getenv("SAGA_EVIDENCE_PILOT")
	if dir == "" {
		t.Skip("set SAGA_EVIDENCE_PILOT to the published checkpoint")
	}
	metal, vulkan := os.Getenv("SAGA_METAL") == "1", os.Getenv("SAGA_VULKAN") == "1"
	if metal == vulkan {
		t.Fatal("select exactly one physical GPU")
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
	encode := func(s string) []int {
		t.Helper()
		ids, err := m.tok.encode(s)
		if err != nil {
			t.Fatal(err)
		}
		return ids
	}
	type count struct{ preference, swaps, exact int }
	modes := []string{"none", "rank_delta", "selected_delta", "selected_text", "quote"}
	out := map[string]count{}
	selected := 0
	for n, subject := range []string{"lark yard", "opal pier", "reed station"} {
		q := consultFocus{subject, "destination", "approved"}
		base := []consultSpan{
			{subject, "destination", "not approved", "West Annex"},
			{subject, "departure", "approved", "West Annex"},
			{"willow yard", "destination", "approved", "West Annex"},
			{subject, "destination", "proposed", "West Annex"},
			{"birch quay", "destination", "approved", "East Annex"},
			{subject, "return site", "approved", "East Annex"},
			{"cedar hill", "destination", "not approved", "East Annex"},
			{subject, "destination", "approved", "East Annex"},
			{subject, "destination", "expired", "West Annex"},
			{"notch pier", "departure", "approved", "East Annex"},
		}
		earlierPreference := map[string]bool{}
		for _, swap := range []bool{false, true} {
			packet := append([]consultSpan(nil), base...)
			want, other := packet[7].value, packet[0].value
			if swap {
				// Same tokens and ranked IDs. Swap the approval statuses,
				// which changes the requested relation, not the vocabulary.
				packet[0].status, packet[7].status = packet[7].status, packet[0].status
				want, other = other, want
			}
			chosen, ok := selectConsultSpan(q, packet)
			if !ok || chosen.value != want {
				t.Fatalf("case %d swap=%t selected %+v want %q", n, swap, chosen, want)
			}
			selected++
			var vectors [][]float32
			for _, p := range packet {
				v, err := m.knowledgeEmbedding(p.text())
				if err != nil {
					t.Fatal(err)
				}
				vectors = append(vectors, v)
			}
			chosenVec, err := m.knowledgeEmbedding(chosen.text())
			if err != nil {
				t.Fatal(err)
			}
			wantIDs, otherIDs := encode(want), encode(other)
			if len(wantIDs) < 3 || len(otherIDs) < 3 || wantIDs[1] == otherIDs[1] ||
				m.tok.decode(wantIDs[1:]) != want || m.tok.decode(otherIDs[1:]) != other {
				t.Fatal("expected two copyable multi-token values with different first tokens")
			}
			for _, mode := range modes {
				prompt := q.question() + "\nAnswer:"
				if mode == "selected_text" {
					prompt = chosen.text() + "\n" + prompt
				}
				ids := encode(prompt)
				m.untrainedToken = func(id int) bool { return id == ids[len(ids)-1] }
				var delta []float32
				switch mode {
				case "rank_delta":
					delta = rankPilotDelta(vectors, "discount")
				case "selected_delta":
					delta = rankPilotDelta([][]float32{chosenVec}, "uniform")
				}
				calls := 0
				hook := func(_ context.Context, e LoopEvent) (LoopDecision, error) {
					if e.Step == len(ids)-1 && e.Loop == 1 && !e.Routing {
						calls++
						return LoopDecision{Delta: delta}, nil
					}
					return LoopDecision{}, nil
				}
				var text string
				preferred := false
				metric := out[mode]
				if mode == "quote" {
					text, err = m.decodeWith(t.Context(), ids, h.GenerateParams{MaxTokens: len(wantIDs) - 1},
						func(_ context.Context, ev TokenEvent) (Decision, error) {
							if ev.Step == 0 {
								return Decision{Quote: chosen.value}, nil
							}
							return Decision{}, nil
						}, nil)
				} else {
					s := sequence{m: m, loopHook: hook}
					params := h.GenerateParams{MaxTokens: 8, StopTokens: []string{"\n"}}
					x, prefillErr := s.fill(t.Context(), ids, params.MaxTokens, true)
					if prefillErr != nil || calls != 1 {
						t.Fatalf("%s boundary hooks=%d: %v", mode, calls, prefillErr)
					}
					scores, logitErr := m.decodeLogits(x)
					if logitErr != nil {
						t.Fatal(logitErr)
					}
					preferred = scores[wantIDs[1]] > scores[otherIDs[1]]
					text, err = m.decodeDirect(t.Context(), &s, x, params, nil, nil, scores)
				}
				if err != nil {
					t.Fatal(err)
				}
				if preferred {
					metric.preference++
					if swap && earlierPreference[mode] {
						metric.swaps++
					}
				}
				earlierPreference[mode] = preferred
				if strings.TrimSuffix(strings.TrimSpace(text), ".") == want {
					metric.exact++
				}
				out[mode] = metric
				t.Logf("case=%d swap=%t mode=%s selected=%q preferred=%t output=%q want=%q", n, swap, mode, chosen.value, preferred, text, want)
			}
		}
	}
	t.Logf("span_selection=%d/6", selected)
	for _, mode := range modes {
		got := out[mode]
		if mode == "quote" {
			t.Logf("%s exact=%d/6", mode, got.exact)
			continue
		}
		t.Logf("%s preference=%d/6 swaps=%d/3 exact=%d/6", mode, got.preference, got.swaps, got.exact)
	}
}
