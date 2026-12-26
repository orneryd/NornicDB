package saga

import (
	"context"
	"fmt"
	"slices"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type draftToken struct {
	id    int
	after *sequence
	x     []float32
}

// Drafts and target have separate recurrent and attention state. Draft state
// advances along the accepted prefix and never becomes target state.
type loopDrafter struct {
	seq     *sequence
	x       []float32
	pending []draftToken
}

func newLoopDrafter(ctx context.Context, m *model, ids []int, limit int) (*loopDrafter, error) {
	one := *m
	one.loops = 1
	one.headerIDs, one.headerState = nil, nil
	seq := &sequence{m: &one}
	x, err := seq.prefillIDs(ctx, ids, limit)
	if err != nil {
		return nil, err
	}
	return &loopDrafter{seq: seq, x: x}, nil
}

func (d *loopDrafter) propose(ctx context.Context, count int) error {
	seq, x := d.seq, d.x
	if len(d.pending) != 0 {
		tail := d.pending[len(d.pending)-1]
		if tail.id == 2 {
			return nil
		}
		seq, x = tail.after, tail.x
	}
	for range count {
		scores, err := seq.m.decodeLogits(x)
		if err != nil {
			return err
		}
		id, _, err := bestScore(scores)
		if err != nil {
			return err
		}
		if id == 2 {
			d.pending = append(d.pending, draftToken{id: id})
			break
		}
		next := seq.clone()
		x, err = next.step(ctx, id)
		if err != nil {
			return err
		}
		d.pending = append(d.pending, draftToken{id, &next, x})
		seq = &next
	}
	return nil
}

func (d *loopDrafter) commit(ctx context.Context, target int) error {
	first := d.pending[0]
	if first.id == target {
		d.seq, d.x = first.after, first.x
		d.pending[0] = draftToken{}
		d.pending = d.pending[1:]
		return nil
	}
	// Reject the entire unverified suffix and extend the last accepted draft
	// state with the target token.
	clear(d.pending)
	d.pending = d.pending[:0]
	var err error
	d.x, err = d.seq.step(ctx, target)
	return err
}

// decodeDraft verifies a proposed suffix on a fork of the target. Only a
// fully accepted branch can become the live target state. On rejection,
// replay the accepted prefix plus the replacement from the original state.
func (m *model) decodeDraft(ctx context.Context, target *sequence, x []float32, ids []int, p h.GenerateParams) (string, error) {
	draft, err := newLoopDrafter(ctx, m, ids, p.MaxTokens)
	if err != nil {
		return "", err
	}
	var output []int
	for len(output) < p.MaxTokens {
		count := min(m.loopDraft, p.MaxTokens-len(output))
		if count == 1 {
			return m.decodeDirect(ctx, target, x, p, nil, output, nil)
		}
		if err := draft.propose(ctx, 1); err != nil {
			return "", err
		}
		first, err := m.logits(x)
		if err != nil {
			return "", err
		}
		id, _, err := bestScore(first)
		if err != nil {
			return "", err
		}
		if id != draft.pending[0].id {
			return m.decodeDirect(ctx, target, x, p, nil, output, first)
		}
		if id == 2 {
			return m.tok.decode(output), nil
		}
		if err := draft.propose(ctx, count-1); err != nil {
			return "", err
		}
		var proposed []int
		for _, item := range draft.pending {
			if item.id == 2 {
				break
			}
			proposed = append(proposed, item.id)
		}
		branch := target.clone()
		advanced, err := branch.stepBatch(ctx, proposed)
		if err != nil {
			return "", err
		}
		tailScores, err := m.draftLogits(advanced[:len(draft.pending)-1])
		if err != nil {
			return "", err
		}
		var verified []int
		scores := append([][]float32{first}, tailScores...)
		for i, item := range draft.pending {
			id, _, err := bestScore(scores[i])
			if err != nil {
				return "", err
			}
			if id == 2 {
				return m.tok.decode(output), nil
			}
			output = append(output, id)
			if text, stopped := m.stopText(output, p.StopTokens); stopped {
				return text, nil
			}
			if len(output) == p.MaxTokens {
				return m.tok.decode(output), nil
			}
			verified = append(verified, id)
			if err := draft.commit(ctx, id); err != nil {
				return "", err
			}
			if id != item.id {
				break
			}
		}
		if slices.Equal(verified, proposed) {
			target = &branch
			x = advanced[len(advanced)-1]
		} else {
			y, err := target.stepBatch(ctx, verified)
			if err != nil {
				return "", err
			}
			return m.decodeDirect(ctx, target, y[len(y)-1], p, nil, output, nil)
		}
	}
	return m.tok.decode(output), nil
}

func (s *sequence) canBatchLoops() bool {
	m := s.m
	_, accelerated := m.backend.(batchProjector)
	return accelerated && (m.loops == 1 || m.loopCache == loopCachePerLoop) && m.elr != nil &&
		s.loopHook == nil && m.layerStep == nil
}

// stepBatch advances a block of known tokens. Per-loop state is separate
// for every pass, so its causal dependencies permit layer-major verification.
// Last-loop state feeds the next token's first pass and must remain token-major.
func (s *sequence) stepBatch(ctx context.Context, ids []int) ([][]float32, error) {
	m := s.m
	xs := make([][]float32, len(ids))
	if len(ids) == 0 {
		return xs, nil
	}
	if len(ids) == 1 || !s.canBatchLoops() {
		for i, id := range ids {
			x, err := s.step(ctx, id)
			if err != nil {
				return nil, err
			}
			xs[i] = x
		}
		return xs, nil
	}
	s.initLoopState(m.loops)
	block := func(start, end int, state *[layers][width]float32, pass *elrPass, recurrent *latentCache) error {
		for i := start; i < end; {
			if err := ctx.Err(); err != nil {
				return err
			}
			if next := m.deviceBlockEnd(i, end); next > i {
				if err := m.blockStep(i, next, xs, state, pass); err != nil {
					return err
				}
				i = next
				continue
			}
			if group, member := hybridLocation(i); m.hybrid != nil && group >= 0 && member == 0 {
				// Cross-layer selection belongs to the current token. Run the
				// writer and reader together before the next token writes.
				for _, x := range xs {
					if err := s.runBlock(ctx, i, i+2, x, state, pass, recurrent, LoopEvent{}); err != nil {
						return err
					}
				}
				i += 2
				continue
			}
			if err := m.runLayerBatch(i, xs, state, pass); err != nil {
				return err
			}
			i++
		}
		return nil
	}
	for i, id := range ids {
		if id < 0 || id >= vocabSize || len(m.emb) < (id+1)*width*2 {
			return nil, fmt.Errorf("invalid SAGA token id %d", id)
		}
		xs[i] = make([]float32, width)
		m.embed(id, xs[i])
	}
	if err := block(0, loopRecurrentStart, &s.state, nil, nil); err != nil {
		return nil, err
	}
	anchors := make([][]float32, len(xs))
	for i, x := range xs {
		anchors[i] = slices.Clone(x)
	}
	var pass *elrPass
	for turn := range m.loops {
		pass = &m.elr.passes[m.loops-1][turn]
		previous, gates := make([][]float32, len(xs)), make([][]float32, len(xs))
		for i, x := range xs {
			previous[i] = slices.Clone(x)
			var err error
			gates[i], err = m.elr.begin(x, anchors[i], turn, pass)
			if err != nil {
				return nil, err
			}
		}
		var recurrent *latentCache
		if s.loopLatent != nil {
			recurrent = &s.loopLatent[turn]
		}
		state := &s.state
		if s.loopStates != nil {
			state = &s.loopStates[turn]
		}
		if err := block(loopRecurrentStart, loopRecurrentEnd, state, pass, recurrent); err != nil {
			return nil, err
		}
		for i, x := range xs {
			pass.finish(x, previous[i], gates[i], turn)
		}
	}
	if err := block(loopOutputStart, layers, &s.state, pass, nil); err != nil {
		return nil, err
	}
	s.pos += len(ids)
	for i, x := range xs {
		xs[i] = norm(x, m.norms["model.norm"], 1e-6)
	}
	return xs, nil
}

func (m *model) draftLogits(hidden [][]float32) ([][]float32, error) {
	if len(hidden) == 0 {
		return nil, nil
	}
	if m.batchHead != nil {
		return m.batchHead(hidden)
	}
	scores := make([][]float32, len(hidden))
	for i, x := range hidden {
		y, err := m.logits(x)
		if err != nil {
			return nil, err
		}
		scores[i] = y
	}
	return scores, nil
}

func logitRows(scores []float32, n int) [][]float32 {
	rows := make([][]float32, n)
	for i := range rows {
		rows[i] = scores[i*vocabSize : (i+1)*vocabSize : (i+1)*vocabSize]
	}
	return rows
}
