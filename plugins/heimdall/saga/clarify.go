package saga

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"regexp"
	"strings"
)

// The ranker can only select from host-provided interpretations. Surface
// labels, facts, permissions and clarification messages stay outside the model.
type clarificationHead struct {
	Center  []float32
	Mask    []int8
	Weights []float64
	Margin  float64
}

func loadClarification(path string) (*clarificationHead, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var head clarificationHead
	if len(raw) > 1<<20 || json.Unmarshal(raw, &head) != nil || len(head.Center) != width || len(head.Mask) != width || len(head.Weights) != 10 || head.Margin <= 0 {
		return nil, errRound
	}
	for _, v := range head.Mask {
		if v < -1 || v > 1 {
			return nil, errRound
		}
	}
	return &head, nil
}

var choiceTokens = regexp.MustCompile(`[a-z0-9]+`)
var uncertainReply = regexp.MustCompile(`(?i)\b(either|both|anything|everything|neither|none|unsure|not sure|don't know|do not know|or|except|instead|without|not|no|never|cancel|stop|ignore|forget|delete|remove|change|update)\b`)

func choiceWords(s string) map[string]bool {
	out := map[string]bool{}
	for _, w := range choiceTokens.FindAllString(strings.ToLower(s), -1) {
		if strings.Contains(" i am is a an the would can could should may do does want find show looking for like to need please tell what how where when why give me information on of about more and in be that it are my some yes no help which know ", " "+w+" ") {
			continue
		}
		if len(w) > 4 {
			w = strings.TrimSuffix(w, "s")
		}
		out[w] = true
	}
	return out
}
func choiceGrams(words map[string]bool) map[string]bool {
	out := map[string]bool{}
	for w := range words {
		w = " " + w + " "
		for i := 0; i+3 <= len(w); i++ {
			out[w[i:i+3]] = true
		}
	}
	return out
}
func lexicalChoiceFeatures(q string, options []string) [][]float64 {
	words := choiceWords(q)
	grams := choiceGrams(words)
	frequency := map[string]int{}
	candidates := make([]map[string]bool, len(options))
	for i, s := range options {
		candidates[i] = choiceWords(s)
		for w := range candidates[i] {
			frequency[w]++
		}
	}
	features := make([][]float64, len(options))
	for i, c := range candidates {
		var hit, unique, weighted, gh float64
		for w := range c {
			if words[w] {
				hit++
				weighted += 1 / float64(frequency[w])
				if frequency[w] == 1 {
					unique++
				}
			}
		}
		cg := choiceGrams(c)
		for g := range cg {
			if grams[g] {
				gh++
			}
		}
		a, b := float64(max(len(words), 1)), float64(max(len(c), 1))
		features[i] = []float64{hit / a, hit / b, hit / math.Sqrt(a*b), unique, weighted, gh / math.Sqrt(float64(max(1, len(grams)*len(cg)))), gh / float64(max(1, len(grams))), hit}
	}
	return features
}
func (p *Plugin) rankChoice(ctx context.Context, detail string, options []string) (int, error) {
	for i, opt := range options {
		if strings.EqualFold(detail, opt) {
			return i, nil
		}
	}
	if len(options) < 2 || len(choiceWords(detail)) == 0 || uncertainReply.MatchString(detail) {
		return -1, nil
	}
	features := lexicalChoiceFeatures(detail, options)
	c, release, err := p.acquire(ctx)
	if err != nil {
		return -1, err
	}
	defer release()
	h := p.clarify
	vector := func(s string) ([]float32, error) {
		x, e := p.model.pooledText(c, s)
		if e != nil {
			return nil, e
		}
		d := float32(math.Sqrt(max(magnitude(x), 1e-16)))
		for j := range x {
			x[j] = x[j]/d - h.Center[j]
		}
		d = float32(math.Sqrt(max(magnitude(x), 1e-16)))
		for j := range x {
			x[j] /= d
		}
		return x, nil
	}
	x, err := vector(detail)
	if err != nil {
		return -1, err
	}
	best, second, idx := math.Inf(-1), math.Inf(-1), -1
	for i, opt := range options {
		y, e := vector(opt)
		if e != nil {
			return -1, e
		}
		var cosine, masked float64
		for j, v := range x {
			z := float64(v) * float64(y[j])
			cosine += z
			masked += z * float64(h.Mask[j])
		}
		var score float64
		for j, v := range append(features[i], cosine, masked) {
			score += v * h.Weights[j]
		}
		if score > best {
			best, second, idx = score, best, i
		} else if score > second {
			second = score
		}
	}
	if idx < 0 || best-second < h.Margin || features[idx][3] == 0 {
		return -1, nil
	}
	// Never resolve an utterance that names different distinguishing terms.
	for j, row := range features {
		if j != idx && row[3] > 0 {
			return -1, nil
		}
	}
	return idx, nil
}
