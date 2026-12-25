//go:build scifact

package saga

import (
	"context"
	"math"
	"regexp"
	"slices"
	"strings"
)

var rising = regexp.MustCompile(`\b(increas\w*|rais\w*|more|higher|elevat\w*|greater|enhanc\w*|promot\w*|activat\w*|positiv\w*|improv\w*|accelerat\w*|induc\w*|stimulat\w*|augment\w*|facilitat\w*|upregulat\w*)\b`)
var falling = regexp.MustCompile(`\b(decreas\w*|less|lower\w*|reduc\w*|fewer|inhibit\w*|suppress\w*|negativ\w*|declin\w*|prevent\w*|impair\w*|imped\w*|diminish\w*|attenuat\w*|block\w*|downregulat\w*|protect\w*|delay\w*|restrict\w*)\b`)

// Retain the lexical winner, then add complementary high-ranked evidence.
func ScienceBundle(q string, packet []string) []int {
	if len(packet) == 0 {
		return nil
	}
	first, _ := ScienceSelect(q, packet)
	ids := []int{first}
	features := RankFeatures(q, packet)
	seen := map[string]bool{strings.TrimSpace(packet[first]): true}
	for len(ids) < 3 {
		best, idx := math.Inf(-1), -1
		for i, row := range features {
			if seen[strings.TrimSpace(packet[i])] {
				continue
			}
			score := row[0] + .28/float64(i+1) + .10*row[4] - .22*row[5] + .05*row[7]
			if score > best {
				best, idx = score, i
			}
		}
		if idx < 0 {
			break
		}
		ids = append(ids, idx)
		seen[strings.TrimSpace(packet[idx])] = true
	}
	return ids
}

// Teacher-forced token log probabilities for a fixed claim continuation.
// Project only after collecting the states, so no head call interrupts prefill.
func (m *model) claimScores(ctx context.Context, prefix, claim, tail []int, likelihood bool) ([]float64, []float32, []float32, error) {
	ids := slices.Concat(prefix, claim, tail)
	if len(ids) > contextSize {
		return nil, nil, nil, errRound
	}
	seq := sequence{m: m}
	var hidden [][]float32
	pool := make([]float32, width)
	x, err := seq.consume(ctx, ids, true, func(i int, v []float32) {
		j := i - len(prefix)
		if likelihood && j >= -1 && j < len(claim)-1 {
			hidden = append(hidden, v)
		}
		if j >= 0 && j < len(claim) {
			for k, a := range v {
				pool[k] += a
			}
		}
	})
	if err != nil {
		return nil, nil, nil, err
	}
	logp := make([]float64, len(claim))
	if !likelihood {
		return logp, pool, x, nil
	}
	for i, id := range claim {
		if err := ctx.Err(); err != nil {
			return nil, nil, nil, err
		}
		scores, err := m.logits(hidden[i])
		if err != nil {
			return nil, nil, nil, err
		}
		_, top, err := bestScore(scores)
		if err != nil {
			return nil, nil, nil, err
		}
		var z float64
		for _, v := range scores {
			z += math.Exp(float64(v - top))
		}
		logp[i] = float64(scores[id]-top) - math.Log(z)
	}
	return logp, pool, x, nil
}

func (g *Generator) MultiProbe(parent context.Context, q string, packet []string, likelihood bool) ([]float32, error) {
	return g.scienceProbeWithExpert(parent, q, packet, likelihood, -1, false)
}

var compoundClaim = regexp.MustCompile(`(?i)\b(and|or|whereas|although|but|both|either)\b`)

// The problem router was trained on question templates, not scientific
// assertions. Use a fixed, claim-only gate for this transfer experiment.
func scienceRoute(q string) int {
	if quantity.MatchString(q) {
		return 1
	}
	if compoundClaim.MatchString(q) {
		return 3
	}
	return 0
}

func (g *Generator) ExpertMultiProbe(parent context.Context, q string, packet []string, likelihood bool) ([]float32, string, error) {
	i := scienceRoute(q)
	f, e := g.scienceProbeWithExpert(parent, q, packet, likelihood, i, false)
	return f, expertNames[i], e
}

// Use the comparison specialist when the claim or leading sentence
// expresses direction or denial. The gate does not assign a verdict.
func comparisonRoute(q string, packet []string) int {
	if len(packet) > 0 {
		q += "\n" + packet[0]
	}
	q = strings.ToLower(q)
	if rising.MatchString(q) || falling.MatchString(q) || deny.MatchString(q) {
		return 1
	}
	return 0
}
func (g *Generator) ComparisonMultiProbe(parent context.Context, q string, packet []string, likelihood bool) ([]float32, string, error) {
	i := comparisonRoute(q, packet)
	f, e := g.scienceProbeWithExpert(parent, q, packet, likelihood, i, true)
	return f, []string{"logic", "contrast"}[i], e
}

func (g *Generator) scienceProbeWithExpert(parent context.Context, q string, packet []string, likelihood bool, index int, science bool) (out []float32, err error) {
	ctx, done, err := g.acquire(parent)
	if err != nil {
		return nil, err
	}
	defer done()
	if len(packet) == 0 || q == "" {
		return nil, errRound
	}
	m := g.model
	if index >= 0 {
		if g.experts == nil || g.experts.science != science || index >= len(expertNames) || (science && index >= 2) {
			return nil, errRound
		}
		defer func() {
			if e := g.experts.apply(m, len(expertNames)); e != nil {
				g.cancel()
				out, err = nil, e
			}
		}()
		if err = g.experts.apply(m, index); err != nil {
			return nil, err
		}
	}
	// Put the strongest lexical match closest to the claim.
	ordered := slices.Clone(packet)
	slices.Reverse(ordered)
	prefix, err := m.tok.encode("Evidence: " + strings.Join(ordered, "\n") + "\nClaim:")
	if err != nil {
		return nil, err
	}
	claim, err := m.tok.encode(q)
	if err != nil {
		return nil, err
	}
	claim = claim[1:]
	tail, err := m.tok.encode("Is the claim true, false or unknown? Answer:")
	if err != nil {
		return nil, err
	}
	prior := make([]float64, len(claim))
	if likelihood {
		empty, e := m.tok.encode("Claim:")
		if e != nil {
			return nil, e
		}
		prior, _, _, err = m.claimScores(ctx, empty, claim, nil, true)
		if err != nil {
			return nil, err
		}
	}
	post, pool, last, err := m.claimScores(ctx, prefix, claim, tail[1:], likelihood)
	if err != nil {
		return nil, err
	}
	logits, err := m.logits(last)
	if err != nil {
		return nil, err
	}
	var f []float32
	for _, a := range []string{"true", "false", "unknown"} {
		f = append(f, logits[m.tok.vocab["▁"+a]])
	}
	gain := make([]float64, len(post))
	for i := range gain {
		gain[i] = post[i] - prior[i]
	}
	for _, xs := range [][]float64{post, prior, gain} {
		var sum, negative float64
		for _, x := range xs {
			sum += x
			negative += min(x, 0)
		}
		f = append(f, float32(sum/float64(len(xs))), float32(slices.Min(xs)), float32(slices.Max(xs)), float32(negative/float64(len(xs))))
	}
	bit := func(x bool) float32 {
		if x {
			return 1
		}
		return 0
	}
	q = strings.ToLower(q)
	f = append(f, bit(neg.MatchString(q)), bit(rising.MatchString(q)), bit(falling.MatchString(q)), bit(digits.MatchString(q)))
	for _, s := range []string{packet[0], strings.Join(packet, "\n")} {
		s = strings.ToLower(s)
		_, overlap := ScienceSelect(q, []string{s})
		f = append(f, float32(overlap), bit(neg.MatchString(s)), bit(neg.MatchString(q) != neg.MatchString(s)),
			bit(rising.MatchString(q) && falling.MatchString(s) || falling.MatchString(q) && rising.MatchString(s)),
			bit(rising.MatchString(q) && rising.MatchString(s) || falling.MatchString(q) && falling.MatchString(s)),
			bit(resultCue.MatchString(s)), bit(goalCue.MatchString(s)))
	}
	for _, v := range [][]float32{pool, last} {
		d := float32(math.Sqrt(max(magnitude(v), 1e-16)))
		for _, a := range v {
			f = append(f, a/d)
		}
	}
	return f, nil
}
