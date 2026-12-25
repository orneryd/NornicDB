//go:build scifact

package saga

import (
	"regexp"
	"strings"
)

var scopeBoundary = regexp.MustCompile(`(?i)[;:]|\.\s+|\b(?:but|whereas|although|however)\b`)
var scopeCue = regexp.MustCompile(rising.String() + "|" + falling.String() + "|" + deny.String() + "|" + relation.String())
var population = regexp.MustCompile(`\b(?:women|men|female|male|children|adults|mice|rats|humans|patients|infants)\b`)

func scopeOverlap(a, b map[string]bool) (float64, float64, float64) {
	n := 0
	for k := range a {
		if b[k] {
			n++
		}
	}
	return float64(n) / float64(max(1, len(a))), float64(n) / float64(max(1, len(b))), float64(min(n, 5)) / 5
}

// Compare content on each side of the first predicate without encoding
// which sign was observed. Opposite polarity is checked separately.
func scopeFeatures(q, s string) (ScienceGate, bool) {
	q, s = strings.ToLower(q), strings.ToLower(s)
	parts := scopeBoundary.Split(s, -1)
	i, _ := ScienceSelect(q, parts)
	c := parts[i]
	var f ScienceGate
	f[0] = 1
	content := func(x string) map[string]bool { return words(scopeCue.ReplaceAllString(x, " ")) }
	f[1], f[2], f[3] = scopeOverlap(content(q), content(c))
	f[4], f[5], _ = scopeOverlap(content(q), content(s))
	a, b := scopeCue.FindStringIndex(q), scopeCue.FindStringIndex(c)
	if a != nil && b != nil {
		f[6] = 1
		f[7], _, _ = scopeOverlap(content(q[:a[0]]), content(c[:b[0]]))
		f[8], _, _ = scopeOverlap(content(q[a[1]:]), content(c[b[1]:]))
		f[9] = min(f[7], f[8])
	}
	if population.MatchString(q) {
		f[10], _, _ = scopeOverlap(words(strings.Join(population.FindAllString(q, -1), " ")), content(c))
	}
	if quantity.MatchString(q) {
		f[11], _, _ = scopeOverlap(measurements(q), measurements(c))
	}
	if strings.Contains(s, "result") || strings.Contains(s, "conclusion") {
		f[12] = 1
	}
	if strings.Contains(s, "objective") || strings.Contains(s, "method") {
		f[13] = 1
	}
	f[14] = float64(min(60, len(words(s)))) / 60
	if relation.MatchString(q) && relation.MatchString(c) {
		f[15] = 1
	}
	mixed := func(x string) bool { return rising.MatchString(x) && falling.MatchString(x) }
	opposite := direction(q)*direction(c) < 0
	negated := deny.MatchString(q) != deny.MatchString(c)
	// Require one interpretable difference and a shared content anchor.
	ok := f[1] > 0 && !mixed(q) && !mixed(c) && opposite != negated
	return f, ok
}
