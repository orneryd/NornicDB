//go:build scifact

package saga

import (
	"encoding/binary"
	"strings"
)

// A two-bit code per hashed unigram or bigram. 00 = zero, 01 = +1,
// 10 = -1. The fixed threshold is fitted on RCT sentence roles.
const roleBins = 65536

type ScienceRoles struct {
	codes     [roleBins / 4]byte
	threshold int32
}

// FindingMargin returns the RCT role score relative to the finding threshold.
func (w *ScienceRoles) FindingMargin(sentence string) int {
	return w.margin(roleFeatures(sentence))
}

// FindingBundle keeps the first two sources. Only replace the third when
// all three lack a predicted finding and a same-paper result is available.
func (w *ScienceRoles) FindingBundle(q string, packet, keys []string) []int {
	selected := ScienceBundle(q, packet)
	if w == nil || len(selected) != 3 || len(keys) != len(packet) {
		return selected
	}
	for _, i := range selected {
		if w.FindingMargin(packet[i]) >= 0 {
			return selected
		}
	}
	paper, _, ok := strings.Cut(keys[selected[0]], ":")
	if !ok || paper == "" {
		return selected
	}
	var candidates []string
	var indices []int
	for i, s := range packet {
		if strings.HasPrefix(keys[i], paper+":") && strings.TrimSpace(s) != "" && w.FindingMargin(s) >= 0 {
			candidates = append(candidates, s)
			indices = append(indices, i)
		}
	}
	if len(indices) > 0 {
		i, _ := ScienceSelect(q, candidates)
		selected[2] = indices[i]
	}
	return selected
}

type RoleTrace struct {
	Margins           [3]int
	Agrees            [3]bool
	CueOnly, WithRole string
}

func LoadScienceRoles(b []byte) (*ScienceRoles, error) {
	var w ScienceRoles
	if len(b) != len(w.codes)+8 || string(b[:4]) != "RCT1" {
		return nil, errRound
	}
	w.threshold = int32(binary.LittleEndian.Uint32(b[4:8]))
	for _, v := range b[8:] {
		if v&(v>>1)&0x55 != 0 {
			return nil, errRound
		}
	}
	copy(w.codes[:], b[8:])
	return &w, nil
}
func roleHash(s string) uint16 {
	h := uint32(2166136261)
	for i := 0; i < len(s); i++ {
		h = (h ^ uint32(s[i])) * 16777619
	}
	return uint16(h ^ (h >> 16))
}
func roleFeatures(s string) []uint16 {
	toks := terms.FindAllString(strings.ToLower(s), -1)
	if len(toks) > 0 {
		switch toks[0] {
		case "background", "objective", "objectives", "methods", "results", "conclusion", "conclusions":
			toks = toks[1:]
		}
	}
	f := make([]uint16, 0, len(toks)*2+1)
	prev := "^"
	for _, w := range toks {
		if w[0] >= '0' && w[0] <= '9' {
			w = "#"
		}
		f = append(f, roleHash(w), roleHash(prev+" "+w))
		prev = w
	}
	return append(f, roleHash(prev+" $"))
}
func (w *ScienceRoles) margin(f []uint16) int {
	sum := -int(w.threshold)
	for _, i := range f {
		switch (w.codes[i/4] >> (2 * (i % 4))) & 3 {
		case 1:
			sum++
		case 2:
			sum--
		}
	}
	return sum
}

// CheckRoles can only veto an override. It neither issues reads nor treats
// absence of a reported result as evidence of an opposite finding.
func (w *ScienceRoles) CheckRoles(q string, body []string, t *DirectionTrace, logic string) RoleTrace {
	r := RoleTrace{CueOnly: logic, WithRole: logic}
	mask, sign := MaskDirection(q)
	if w == nil || len(body) != 3 || t == nil || sign == 0 || sign != t.Sign {
		return r
	}
	for _, s := range body {
		if strings.TrimSpace(s) == "" {
			return r
		}
	}
	cues := directionCues(mask, body)
	for i, s := range body {
		r.Margins[i] = w.FindingMargin(s)
		r.Agrees[i] = cues[i] != 0 && (cues[i] > 0) == (t.Combined >= 0)
		if r.Agrees[i] {
			r.CueOnly = t.Select(logic)
			if r.Margins[i] >= 0 {
				r.WithRole = r.CueOnly
			}
		}
	}
	return r
}
