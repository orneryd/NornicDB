package saga

import (
	"context"
	"strings"
)

// CompleteProblem measures the native backbone without dialogue residuals,
// tool execution or reference answer tokens. Stop at a line boundary.
func (g *Generator) CompleteProblem(ctx context.Context, prompt string, limit int) (answer string, err error) {
	if limit < 1 || limit > 128 {
		return "", errRound
	}
	c, release, err := g.acquire(ctx)
	if err != nil {
		return "", err
	}
	defer release()
	s := sequence{m: g.model}
	input, err := s.m.tok.encode(prompt)
	if err != nil {
		return "", err
	}
	if len(input)+limit > contextSize {
		return "", errRound
	}
	if g.experts != nil && !g.experts.science {
		i := g.experts.route(input)
		defer func() {
			if e := g.experts.apply(s.m, 4); e != nil {
				g.cancel()
				answer, err = "", e
			}
		}()
		if err = g.experts.apply(s.m, i); err != nil {
			return "", err
		}
	}
	x, err := s.prefillIDs(c, input, limit)
	if err != nil {
		return "", err
	}
	var ids []int
	for i := 0; i < limit; i++ {
		if err := c.Err(); err != nil {
			return "", err
		}
		logits, e := s.m.project("lm_head", x)
		if e != nil {
			return "", e
		}
		id, _, e := bestScore(logits)
		if e != nil {
			return "", e
		}
		if id == 2 {
			break
		}
		ids = append(ids, id)
		if strings.Contains(s.m.tok.decode(ids), "\n") || i+1 == limit {
			break
		}
		x, e = s.step(c, id)
		if e != nil {
			return "", e
		}
	}
	text, _, _ := strings.Cut(s.m.tok.decode(ids), "\n")
	return strings.TrimSpace(text), nil
}
