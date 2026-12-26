//go:build scifact

package saga

import (
	"context"
	"encoding/json"
	"math"
	"regexp"
	"strings"
)

type ScienceDirection struct {
	Title, Cues, Evidence, Combined []float32
	Threshold                       *float64
}

func LoadScienceDirection(data []byte) (*ScienceDirection, error) {
	var w ScienceDirection
	if json.Unmarshal(data, &w) != nil || len(w.Title) != 2561 || len(w.Evidence) != 2561 || len(w.Cues) != 9 || len(w.Combined) != 2569 || w.Threshold == nil || *w.Threshold < 0 {
		return nil, errRound
	}
	return &w, nil
}

type DirectionTrace struct {
	Sign                            int
	Title, Cues, Evidence, Combined float64
	Confident, Reversed             bool
}

// Select returns the fallback unchanged for unsupported or low-margin claims.
// This research policy is scored separately from both token branches.
func (t *DirectionTrace) Select(fallback string) string {
	if t == nil || !t.Confident {
		return fallback
	}
	if t.Reversed {
		return "CONTRADICT"
	}
	return "SUPPORT"
}

func directionMargin(w, x []float32) float64 {
	v := float64(w[0])
	for i, a := range x {
		v += float64(w[i+1]) * float64(a)
	}
	return v
}

// ProbeDirection is a diagnostic readout. It cannot initiate a retrieval
// or alter an expert selection. Only compare with the claim after scoring.
func (g *Generator) ProbeDirection(parent context.Context, q string, body []string, w *ScienceDirection) (*DirectionTrace, error) {
	mask, sign := MaskDirection(q)
	if sign == 0 {
		return nil, nil
	}
	if len(body) != 3 || w == nil || w.Threshold == nil || len(w.Title) != 2561 || len(w.Cues) != 9 || len(w.Evidence) != 2561 || len(w.Combined) != 2569 {
		return nil, errRound
	}
	for _, s := range body {
		if strings.TrimSpace(s) == "" {
			return nil, errRound
		}
	}
	ctx, release, e := g.acquire(parent)
	if e != nil {
		return nil, e
	}
	defer release()
	cues := directionCues(mask, body)
	title, e := g.model.directionState(ctx, mask, nil)
	if e != nil {
		return nil, e
	}
	t := &DirectionTrace{Sign: sign, Title: directionMargin(w.Title, title), Cues: directionMargin(w.Cues, cues[:])}
	x, e := g.model.directionState(ctx, mask, body)
	if e != nil {
		return nil, e
	}
	t.Evidence = directionMargin(w.Evidence, x)
	t.Combined = directionMargin(w.Combined, append(cues[:], x...))
	t.Confident = math.Abs(t.Combined) >= *w.Threshold
	t.Reversed = (t.Combined >= 0) != (sign > 0)
	return t, nil
}

// A single unnegated direction is needed to define a masked restoration task.
// Avoid broad cues like "induced" and "more" that need additional context.
var directionUp = regexp.MustCompile(`(?i)\b(?:increas\w*|higher|elevat\w*|enhanc\w*|promot(?:e|es|ed|ing)|activat(?:e|es|ed|ing)|positiv\w*|improv\w*|accelerat\w*|stimulat\w*|augment\w*|facilitat\w*|upregulat\w*)\b`)
var directionDown = regexp.MustCompile(`(?i)\b(?:decreas\w*|lower\w*|reduc\w*|inhibit\w*|suppress\w*|negativ\w*|declin\w*|prevent\w*|impair\w*|imped\w*|diminish\w*|attenuat\w*|block\w*|downregulat\w*|protect\w*|delay\w*|restrict\w*)\b`)

func MaskDirection(q string) (string, int) {
	if deny.MatchString(strings.ToLower(q)) {
		return "", 0
	}
	a, b := directionUp.FindAllStringIndex(q, -1), directionDown.FindAllStringIndex(q, -1)
	if len(a)+len(b) != 1 {
		return "", 0
	}
	sign := 1
	if len(b) > 0 {
		a = b
		sign = -1
	}
	return q[:a[0][0]] + "[MASK]" + q[a[0][1]:], sign
}

func directionInput(mask string, body []string) string {
	return "Finding: " + mask + "\nEvidence: " + strings.Join(body, "\n") + "\nMissing direction (increase or decrease):"
}

func (m *model) directionState(ctx context.Context, mask string, body []string) ([]float32, error) {
	ids, e := m.tok.encode(directionInput(mask, body))
	if e != nil {
		return nil, e
	}
	s := sequence{m: m}
	return s.prefillIDs(ctx, ids, 1)
}

// Signed cues remain separate from the masked question. The head sees only
// supplied texts and their alignment, never the missing word or claim sign.
func directionCues(mask string, body []string) [8]float32 {
	var v [8]float32
	best := -1.
	for i, s := range body {
		clauses := scopeBoundary.Split(s, -1)
		j, cov := ScienceSelect(mask, clauses)
		c := clauses[j]
		up, down := directionUp.MatchString(c), directionDown.MatchString(c)
		var sign float32
		if up != down && !deny.MatchString(strings.ToLower(c)) {
			sign = 1
			if down {
				sign = -1
			}
		}
		v[i] = sign
		v[3+i] = sign * float32(cov)
		if cov > best {
			v[6] = sign
			best = cov
		}
		v[7] += sign / 3
	}
	return v
}
