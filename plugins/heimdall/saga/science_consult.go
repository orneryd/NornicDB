//go:build scifact

package saga

import (
	"context"
	"strings"
)

// ScienceConsult records constrained token proposals, separate from the
// supervised reader. The host binds the query; no generated text is executed.
type ScienceConsult struct {
	Direction            *DirectionTrace `json:",omitempty"`
	Focus, Before, After string
	Step                 int
	Route                *ScienceRoute `json:",omitempty"`
	Specialist           string        `json:",omitempty"`
	OriginalFocus        string        `json:",omitempty"`
	FocusMargin          *float64      `json:",omitempty"`
	Finding              *FindingTrace `json:",omitempty"`
}

func (m *model) scienceChoice(scores []float32, labels ...string) (string, int, error) {
	best := -1
	name := ""
	for _, label := range labels {
		id, ok := m.tok.vocab["▁"+label]
		if !ok || id >= len(scores) {
			return "", 0, errRound
		}
		if best < 0 || scores[id] > scores[best] {
			best, name = id, label
		}
	}
	if best < 0 {
		return "", 0, errRound
	}
	return name, best, nil
}

// ConsultScience pauses decoding before committing the first verdict
// token. The callback must not reenter this generator. A single authenticated
// read is mandatory for the scientific verification task.
func (g *Generator) ConsultScience(parent context.Context, q string, read func(context.Context, TokenEvent) ([]string, error)) (ScienceConsult, error) {
	return g.ConsultScienceWithGate(parent, q, read, nil)
}

// ConsultScienceWithGate also decodes a controlled branch from the same
// synchronized state and evidence using only the selected final MLP.
func (g *Generator) ConsultScienceWithGate(parent context.Context, q string, read func(context.Context, TokenEvent) ([]string, error), gate *ScienceGate) (result ScienceConsult, err error) {
	return g.ConsultScienceWithFocus(parent, q, read, gate, nil)
}

// ScienceFocus predicts the presence of a measurement in cited evidence.
// Its only output action is choosing one of two fixed prompt tokens.
type ScienceFocus [2562]float32

func (plan *ScienceFocus) margin(q string, x []float32) (float64, error) {
	if len(x) != len(plan)-2 {
		return 0, errRound
	}
	m := float64(plan[0])
	if quantity.MatchString(q) {
		m += float64(plan[1])
	}
	for j, v := range x {
		m += float64(v) * float64(plan[j+2])
	}
	return m, nil
}

func focusPrompt(q string) string {
	return "Claim: " + q + "\nCheck the evidence for the number or effect. Focus:"
}

func (g *Generator) ConsultScienceWithFocus(parent context.Context, q string, read func(context.Context, TokenEvent) ([]string, error), gate *ScienceGate, plan *ScienceFocus) (result ScienceConsult, err error) {
	return g.ConsultScienceWithFinding(parent, q, read, gate, plan, nil)
}

// ConsultScienceWithFinding restricts only the resumed token branches to one
// cited text. Routing and the separate guided pass retain the entire triple.
func (g *Generator) ConsultScienceWithFinding(parent context.Context, q string, read func(context.Context, TokenEvent) ([]string, error), gate *ScienceGate, plan *ScienceFocus, rank *ScienceFinding) (result ScienceConsult, err error) {
	if read == nil || strings.TrimSpace(q) == "" {
		return ScienceConsult{}, errRound
	}
	ctx, release, err := g.acquire(parent)
	if err != nil {
		return ScienceConsult{}, err
	}
	defer release()
	if gate != nil && (g.experts == nil || !g.experts.science) {
		return ScienceConsult{}, errRound
	}
	m := g.model
	seq := sequence{m: m}
	prefix, err := m.tok.encode(focusPrompt(q))
	if err != nil {
		return ScienceConsult{}, err
	}
	x, err := seq.prefillIDs(ctx, prefix, 2)
	if err != nil {
		return ScienceConsult{}, err
	}
	var margin float64
	if plan != nil {
		margin, err = plan.margin(q, x)
		if err != nil {
			return ScienceConsult{}, err
		}
	}
	logits, err := m.project("lm_head", x)
	if err != nil {
		return ScienceConsult{}, err
	}
	focus, id, err := m.scienceChoice(logits, "effect", "number")
	if err != nil {
		return ScienceConsult{}, err
	}
	original := focus
	if plan != nil {
		focus = "effect"
		if margin >= 0 {
			focus = "number"
		}
		id = m.tok.vocab["▁"+focus]
	}
	if _, err = seq.step(ctx, id); err != nil {
		return ScienceConsult{}, err
	}
	// Fork from the synchronized post-plan state so the only difference
	// between the two completions is the evidence inserted at this boundary.
	verdict := func(s *sequence, body string) (string, TokenEvent, error) {
		tail, e := m.tok.encode("\nEvidence: " + body + "\nClaim: " + q + "\nIs the claim true, false or unknown? Answer:")
		if e != nil || len(prefix)+len(tail)+1 > contextSize {
			return "", TokenEvent{}, errRound
		}
		h, e := s.consume(ctx, tail[1:], false, nil)
		if e != nil {
			return "", TokenEvent{}, e
		}
		scores, e := m.project("lm_head", h)
		if e != nil {
			return "", TokenEvent{}, e
		}
		event, e := proposal(scores, 1, false)
		if e != nil {
			return "", TokenEvent{}, e
		}
		word, _, e := m.scienceChoice(scores, "true", "false", "unknown")
		return word, event, e
	}
	draft := seq.clone()
	before, event, err := verdict(&draft, "")
	if err != nil {
		return ScienceConsult{}, err
	}
	if err = ctx.Err(); err != nil {
		return ScienceConsult{}, err
	}
	sentences, err := read(ctx, event)
	if err != nil {
		return ScienceConsult{}, err
	}
	if err = ctx.Err(); err != nil {
		return ScienceConsult{}, err
	}
	if len(sentences) != 3 {
		return ScienceConsult{}, errRound
	}
	for _, s := range sentences {
		if strings.TrimSpace(s) == "" {
			return ScienceConsult{}, errRound
		}
	}
	body := strings.Join([]string{sentences[2], sentences[1], sentences[0]}, "\n")
	var finding *FindingTrace
	if rank != nil {
		i := rank.selectRow(findingFeatures(q, sentences))
		body = sentences[i]
		finding = &FindingTrace{Index: i}
	}
	control := seq.clone()
	after, _, err := verdict(&control, body)
	if err != nil {
		return ScienceConsult{}, err
	}
	if finding != nil {
		finding.First = after
		if finding.Index != 0 {
			first := seq.clone()
			finding.First, _, err = verdict(&first, sentences[0])
			if err != nil {
				return ScienceConsult{}, err
			}
		}
	}
	result = ScienceConsult{Focus: focus, Before: before, After: after, Step: event.Step, Finding: finding}
	if plan != nil {
		result.OriginalFocus = original
		result.FocusMargin = &margin
	}
	if gate != nil {
		route := gate.Route(q, sentences)
		result.Route = &route
		defer func() {
			if e := g.experts.apply(m, len(expertNames)); e != nil {
				g.cancel()
				result, err = ScienceConsult{}, e
			}
		}()
		if e := g.experts.apply(m, route.index()); e != nil {
			return ScienceConsult{}, e
		}
		result.Specialist, _, err = verdict(&seq, body)
		if err != nil {
			return ScienceConsult{}, err
		}
	}
	return result, nil
}
