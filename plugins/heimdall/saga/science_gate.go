//go:build scifact

package saga

import (
	"context"
	"math"
	"strings"
)

// ScienceGate estimates sentence relevance, never a claim verdict.
// Optional second half estimates alignment among same-paper alternatives.
type ScienceGate [32]float64
type ScienceRoute struct {
	Reason    string
	Sentence  int
	Score     float64
	Alignment *float64 `json:",omitempty"`
	Blocked   string   `json:",omitempty"`
}

func gateFeatures(q string, body []string) []ScienceGate {
	rows := RankFeatures(q, body)
	out := make([]ScienceGate, len(body))
	for i, row := range rows {
		copy(out[i][:], row)
		out[i][12] = 1
		out[i][13] = 1 / float64(i+1)
		out[i][14] = row[0] * row[4]
		out[i][15] = row[0] * row[5]
	}
	return out
}
func (w ScienceGate) score(f ScienceGate) float64 {
	var z float64
	for i, a := range f {
		z += a * w[i]
	}
	return 1 / (1 + math.Exp(-z))
}

// Compare the most lexically aligned clause, so an unrelated qualification
// elsewhere in the sentence cannot trigger a specialist switch.
func conflictCue(q, s string) bool {
	q = strings.ToLower(q)
	clauses := clauseBreak.Split(strings.ToLower(s), -1)
	i, coverage := ScienceSelect(q, clauses)
	if coverage == 0 {
		return false
	}
	c := clauses[i]
	return deny.MatchString(q) != deny.MatchString(c) || direction(q)*direction(c) < 0
}

func (w ScienceGate) Route(q string, body []string) ScienceRoute {
	r := ScienceRoute{Reason: "weak", Sentence: -1}
	for i, f := range gateFeatures(q, body) {
		score := w.score(f)
		if score > r.Score {
			r.Sentence, r.Score = i, score
		}
	}
	if r.Score >= .5 {
		r.Reason = "relevant"
		if conflictCue(q, body[r.Sentence]) {
			r.Reason = "conflict"
			var scope ScienceGate
			copy(scope[:16], w[16:])
			if scope != (ScienceGate{}) {
				f, eligible := scopeFeatures(q, body[r.Sentence])
				a := scope.score(f)
				r.Alignment = &a
				if !eligible {
					r.Blocked = "ambiguous"
				} else if a < .5 {
					r.Blocked = "alignment"
				}
				if r.Blocked != "" {
					r.Reason = "relevant"
				}
			}
		}
	}
	return r
}

func (r ScienceRoute) index() int {
	if r.Reason == "conflict" {
		return 1
	}
	return 0
}
func (g *Generator) GatedMultiProbe(ctx context.Context, q string, body []string, likelihood bool, r ScienceRoute) ([]float32, string, error) {
	i := r.index()
	v, e := g.scienceProbeWithExpert(ctx, q, body, likelihood, i, true)
	return v, []string{"logic", "contrast"}[i], e
}
