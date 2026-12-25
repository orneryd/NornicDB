//go:build scifact

package saga

import (
	"math"
	"slices"
	"strconv"
	"strings"
)

// EvidenceWeights is learned from sentence locations only. Neither identifiers
// nor verdicts are input coefficients.
type EvidenceWeights [20]float64

func evidenceFeatures(q string, packet, keys []string, lengths []int) []EvidenceWeights {
	rows := RankFeatures(q, packet)
	out := make([]EvidenceWeights, len(rows))
	docs := make([]string, len(keys))
	for i, k := range keys {
		docs[i], _, _ = strings.Cut(k, ":")
	}
	query := words(q)
	for i, row := range rows {
		f := &out[i]
		copy(f[:], row)
		_, s, _ := strings.Cut(keys[i], ":")
		pos, _ := strconv.Atoi(s)
		f[12] = float64(pos) / float64(max(1, lengths[i]-1))
		if pos == 0 {
			f[13] = 1
		}
		if pos == lengths[i]-1 {
			f[14] = 1
		}
		other := map[string]bool{}
		for j, d := range docs {
			if d != docs[i] || i == j {
				continue
			}
			f[15] = math.Max(f[15], rows[j][0])
			for w := range words(packet[j]) {
				if query[w] {
					other[w] = true
				}
			}
		}
		f[16] = float64(len(other)) / float64(max(1, len(query)))
		f[17] = row[0] * f[12]
		f[18] = row[0] * row[4]
		lower := strings.ToLower(packet[i])
		if strings.Contains(lower, "we ") || strings.Contains(lower, "our ") {
			f[19] = 1
		}
	}
	return out
}

func (w EvidenceWeights) Bundle(q string, packet, keys []string, lengths []int) []int {
	return w.selectBundle(q, packet, keys, lengths, nil)
}

// CompleteBundle freezes the two primary sources before ranking alternatives.
func (w EvidenceWeights) CompleteBundle(q string, packet, keys []string, lengths []int) []int {
	base := ScienceBundle(q, packet)
	if len(base) < 3 {
		return base
	}
	return w.selectBundle(q, packet, keys, lengths, base[:2])
}

func (w EvidenceWeights) selectBundle(q string, packet, keys []string, lengths []int, prefix []int) []int {
	features := evidenceFeatures(q, packet, keys, lengths)
	var ids []int
	scores := make([]float64, len(features))
	for i, f := range features {
		ids = append(ids, i)
		for j, v := range f {
			scores[i] += w[j] * v
		}
	}
	slices.SortStableFunc(ids, func(i, j int) int {
		if scores[i] > scores[j] {
			return -1
		}
		if scores[i] < scores[j] {
			return 1
		}
		return 0
	})
	seen := map[string]bool{}
	result := slices.Clone(prefix)
	for _, i := range prefix {
		seen[strings.TrimSpace(packet[i])] = true
	}
	for _, i := range ids {
		s := strings.TrimSpace(packet[i])
		if seen[s] {
			continue
		}
		seen[s] = true
		result = append(result, i)
		if len(result) == 3 {
			break
		}
	}
	return result
}
