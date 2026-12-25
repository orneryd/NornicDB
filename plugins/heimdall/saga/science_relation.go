//go:build scifact

package saga

import (
	"math"
	"regexp"
	"strings"
)

// Count explicit measurements only. Digits in names such as IL-6, p53
// and CD4 do not establish a numerical comparison.
var quantity = regexp.MustCompile(`(?i)\b[0-9]+(?:\.[0-9]+)?\s*(?:%|(?:mg|g|kg|ml|mm|cm|days?|weeks?|months?|years?|hours?|percent|fold)\b)`)
var clauseBreak = regexp.MustCompile(`(?i)[;:]|\b(?:but|whereas|although|however)\b`)
var relation = regexp.MustCompile(`\b(associat\w*|predict\w*|correlat\w*|link\w*|relat\w*|cause\w*|effect\w*|impact\w*|contribut\w*)\b`)
var deny = regexp.MustCompile(`\b(no|not|never|without|lack\w*|fail\w*|neither|unrelated|independent|unchanged|unaffected|cannot|insignificant|unlikely|absence|unable|ineffective|unassociated)\b`)

func measurements(s string) map[string]bool {
	out := map[string]bool{}
	for _, v := range quantity.FindAllString(strings.ToLower(s), -1) {
		k := strings.ReplaceAll(strings.Join(strings.Fields(v), ""), "percent", "%")
		out[strings.TrimSuffix(k, "s")] = true
	}
	return out
}

func direction(s string) float32 {
	a, b := rising.FindStringIndex(s), falling.FindStringIndex(s)
	if a == nil && b == nil {
		return 0
	}
	if b == nil || a != nil && a[0] < b[0] {
		return 1
	}
	return -1
}

// Compare both the best matching clause and the mean over the selected
// sentences. Flags are model inputs only; no rule assigns a verdict.
func ScienceRelations(q string, body []string) []float32 {
	q = strings.ToLower(q)
	qw, nums := words(q), measurements(q)
	bit := func(b bool) float32 {
		if b {
			return 1
		}
		return 0
	}
	vec := func(s string) []float32 {
		sw, values := words(s), measurements(s)
		hits, matches := 0, 0
		for w := range qw {
			if sw[w] {
				hits++
			}
		}
		for n := range nums {
			if values[n] {
				matches++
			}
		}
		cov := float32(hits) / float32(max(1, len(qw)))
		d := direction(q) * direction(s)
		mismatch := deny.MatchString(q) != deny.MatchString(s)
		return []float32{cov, bit(mismatch), bit(mismatch) * cov, d, d * cov, bit(d < 0), bit(d > 0),
			bit(relation.MatchString(q) && relation.MatchString(s) && mismatch),
			bit(matches > 0), bit(len(nums) > 0 && len(values) > 0 && matches == 0),
			bit(len(nums) > 0 && matches == 0), bit(deny.MatchString(q) && deny.MatchString(s))}
	}
	best := math.Inf(-1)
	out := make([]float32, 24)
	for i, s := range body {
		s = strings.ToLower(s)
		for j, v := range vec(s) {
			out[12+j] += v / float32(len(body))
		}
		for _, clause := range clauseBreak.Split(s, -1) {
			f := vec(clause)
			score := float64(f[0]) + .03/float64(1+i)
			if score > best {
				best = score
				copy(out[:12], f)
			}
		}
	}
	return out
}
