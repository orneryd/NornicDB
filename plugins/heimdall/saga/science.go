//go:build scifact

package saga

import (
	"context"
	"math"
	"regexp"
	"strings"
)

var terms = regexp.MustCompile(`[a-z0-9]+`)
var neg = regexp.MustCompile(`\b(no|not|never|without|lack\w*|fail\w*|neither|unrelated|independent|unchanged|unaffected|cannot|insignificant)\b`)
var up = regexp.MustCompile(`\b(increas\w*|more|higher|elevat\w*|greater|enhanc\w*|promot\w*|activat\w*|positiv\w*|improv\w*)\b`)
var down = regexp.MustCompile(`\b(decreas\w*|less|lower\w*|reduc\w*|fewer|inhibit\w*|suppress\w*|negativ\w*|declin\w*|prevent\w*)\b`)

func words(s string) map[string]bool {
	w := map[string]bool{}
	for _, a := range terms.FindAllString(strings.ToLower(s), -1) {
		if strings.Contains(" a an of in to on the for with is are be as by that from and at or was were ", " "+a+" ") {
			continue
		}
		if len(a) > 4 {
			a = strings.TrimSuffix(a, "s")
		}
		w[a] = true
	}
	return w
}

func ScienceSelect(q string, packet []string) (int, float64) {
	qw := words(q)
	best, idx := -1., 0
	var overlap float64
	for i, s := range packet {
		sw := words(s)
		hits := 0
		for a := range qw {
			if sw[a] {
				hits++
			}
		}
		coverage := float64(hits) / float64(max(1, len(qw)))
		score := coverage + 0.12/float64(i+1)
		if score > best {
			best, idx, overlap = score, i, coverage
		}
	}
	return idx, overlap
}

// ScienceProbe is restricted to the research build. Both classifiers see
// the same selected sentence; no reference labels enter this path.
func (g *Generator) ScienceProbe(parent context.Context, q string, packet []string) ([]float32, int, error) {
	ctx, done, err := g.acquire(parent)
	if err != nil {
		return nil, 0, err
	}
	defer done()
	if len(packet) == 0 {
		return nil, 0, errRound
	}
	idx, overlap := ScienceSelect(q, packet)
	evidence := packet[idx]
	prefix := "Evidence: " + evidence + "\nClaim:"
	m := g.model
	start, err := m.tok.encode(prefix)
	if err != nil {
		return nil, 0, err
	}
	ids, err := m.tok.encode(prefix + " " + q + "\nIs the claim true, false or unknown? Answer:")
	if err != nil {
		return nil, 0, err
	}
	seq := sequence{m: m}
	pooled := make([]float32, width)
	x, err := seq.consume(ctx, ids, true, func(i int, v []float32) {
		if i >= len(start) && i < len(ids)-10 {
			for j, a := range v {
				pooled[j] += a
			}
		}
	})
	if err != nil {
		return nil, 0, err
	}
	logits, err := m.logits(x)
	if err != nil {
		return nil, 0, err
	}
	var f []float32
	for _, a := range []string{"true", "false", "unknown"} {
		id, ok := m.tok.vocab["▁"+a]
		if !ok {
			return nil, 0, errRound
		}
		f = append(f, logits[id])
	}
	q = strings.ToLower(q)
	s := strings.ToLower(evidence)
	bit := func(b bool) float32 {
		if b {
			return 1
		}
		return 0
	}
	f = append(f, float32(overlap), bit(neg.MatchString(q)), bit(neg.MatchString(s)), bit(neg.MatchString(q) != neg.MatchString(s)), bit(up.MatchString(q) && down.MatchString(s) || down.MatchString(q) && up.MatchString(s)), bit(up.MatchString(q) && up.MatchString(s) || down.MatchString(q) && down.MatchString(s)))
	for _, v := range [][]float32{pooled, x} {
		d := float32(math.Sqrt(max(magnitude(v), 1e-16)))
		for _, a := range v {
			f = append(f, a/d)
		}
	}
	return f, idx, nil
}
