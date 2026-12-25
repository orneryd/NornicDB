//go:build scifact

package saga

import (
	"maps"
	"math"
	"regexp"
	"slices"
	"strings"
)

var resultCue = regexp.MustCompile(`\b(associated|found|showed|observed|significant\w*|suggest\w*|demonstrat\w*|indicate\w*|results?|conclusions?|identified|revealed)\b`)
var goalCue = regexp.MustCompile(`\b(objectives?|purpose|background|aims?|methods?|context|hypothes\w*|investigate|determine|examine|assess)\b`)
var digits = regexp.MustCompile(`[0-9]+`)

// Each candidate is scored relative to the sentences supplied with the claim.
func RankFeatures(q string, packet []string) [][]float64 {
	qw := words(q)
	ordered := slices.Sorted(maps.Keys(qw))
	freq := map[string]int{}
	for _, s := range packet {
		for w := range words(s) {
			freq[w]++
		}
	}
	var rows [][]float64
	bit := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	for _, s := range packet {
		sw := words(s)
		var hits, rare, num float64
		for _, w := range ordered {
			if sw[w] {
				hits++
				rare += 1 / float64(freq[w])
				num += bit(digits.MatchString(w))
			}
		}
		n := float64(max(1, len(qw)))
		lower := strings.ToLower(s)
		rows = append(rows, []float64{hits / n, hits / math.Sqrt(n*float64(max(1, len(sw)))), rare / n, num,
			resultCueWeight(lower), bit(goalCue.MatchString(lower)), bit(neg.MatchString(lower)),
			bit(up.MatchString(lower) || down.MatchString(lower)), bit(digits.MatchString(lower)),
			math.Log1p(float64(len(sw))) / 4, bit(strings.Contains(s, "%")), bit(strings.Contains(s, "="))})
	}
	return rows
}
func resultCueWeight(s string) float64 {
	if resultCue.MatchString(s) {
		return 1
	}
	return 0
}

func PickScience(q string, packet []string, weights []float64) int {
	if len(weights) == 0 {
		i, _ := ScienceSelect(q, packet)
		return i
	}
	best, idx := math.Inf(-1), 0
	for i, row := range RankFeatures(q, packet) {
		score := 0.0
		for j, x := range row {
			score += weights[j] * x
		}
		if score > best {
			best, idx = score, i
		}
	}
	return idx
}
