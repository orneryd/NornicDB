//go:build scifact

package saga

import (
	"math"
	"strings"
)

// ScienceAttribution measures whether the supplied evidence resembles the
// original source of a masked finding. No sign or verdict is a feature.
type ScienceAttribution [32]float64

// AttributeDirection can only veto the previous direction override.
// Missing or low-confidence directions retain the existing logic decision.
func (w ScienceAttribution) AttributeDirection(q string, body []string, t *DirectionTrace, logic string) (string, float64) {
	score := w.Score(q, body)
	if score >= .5 {
		return t.Select(logic), score
	}
	return logic, score
}

func attributionFeatures(mask string, body []string) ScienceGate {
	content := func(s string) map[string]bool {
		return words(scopeCue.ReplaceAllString(strings.ToLower(strings.ReplaceAll(s, "[MASK]", " ")), " "))
	}
	query := content(mask)
	parts := strings.SplitN(mask, "[MASK]", 2)
	left, right := content(parts[0]), content(parts[1])
	var f ScienceGate
	f[0] = 1
	f[1] = math.Log1p(float64(len(query))) / 4
	union := map[string]bool{}
	counts := map[string]int{}
	for _, s := range body {
		sw := content(s)
		for k := range sw {
			union[k] = true
			counts[k]++
		}
		cov, precision, hits := scopeOverlap(query, sw)
		l, _, _ := scopeOverlap(left, sw)
		r, _, _ := scopeOverlap(right, sw)
		_, clause := ScienceSelect(mask, scopeBoundary.Split(s, -1))
		feats := [8]float64{cov, precision, hits, l, r, min(l, r), clause, cov * precision}
		for i, v := range feats {
			f[2+i] = max(f[2+i], v)
			f[10+i] += v / 3
		}
	}
	f[18], f[19], f[20] = scopeOverlap(query, union)
	f[21], _, _ = scopeOverlap(left, union)
	f[22], _, _ = scopeOverlap(right, union)
	f[23] = min(f[21], f[22])
	for k := range query {
		n := counts[k]
		if n > 0 {
			f[23+n] += 1 / float64(max(1, len(query)))
			if len(k) >= 7 {
				f[27] += 1 / float64(max(1, len(query)))
			}
			if digits.MatchString(k) {
				f[28] = 1
			}
		}
	}
	f[29] = f[18] - f[2]
	f[30] = f[18] * f[1]
	f[31] = f[7] * f[1]
	return f
}

func (w ScienceAttribution) Score(q string, body []string) float64 {
	mask, sign := MaskDirection(q)
	if sign == 0 || len(body) != 3 {
		return 0
	}
	for _, s := range body {
		if strings.TrimSpace(s) == "" {
			return 0
		}
	}
	return ScienceGate(w).score(attributionFeatures(mask, body))
}
