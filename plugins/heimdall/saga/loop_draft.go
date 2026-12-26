package saga

import "context"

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
	for range count {
		scores, err := seq.m.logits(x)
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
