package saga

import "context"

type savedLatents struct {
	history []packedLatent
	pending [2][latentStride][latentWidth]float32
}

func saveLatents(cache *latentCache) savedLatents {
	return savedLatents{
		history: cache.history[:len(cache.history):len(cache.history)],
		pending: [2][latentStride][latentWidth]float32{cache.local[0].pending, cache.local[1].pending},
	}
}

func (saved savedLatents) restore(start int) latentCache {
	c := latentCache{history: saved.history, replayFrom: start}
	for i := range c.local {
		c.local[i].count = start
		c.local[i].pending = saved.pending[i]
	}
	return c
}

// The prefix contains only the fixed, public header. The snapshot keeps
// recurrence at the tail boundary and the completed global latents at the
// end. Local windows are rebuilt from the last window of header tokens.
type prefixReplay struct {
	state      [layers][width]float32
	loopStates *[maxLoops][layers][width]float32
	latents    [hybridGroups]savedLatents
	loopLatent *[maxLoops]savedLatents
}

func (s *sequence) prefillWithReplay(ctx context.Context, ids []int, prefix int, stream bool) ([]float32, error) {
	m := s.m
	start := prefix - latentWindow
	if p := m.headerReplay; p != nil {
		s.state, s.pos = p.state, start
		s.latents = new([hybridGroups]latentCache)
		for i, saved := range p.latents {
			s.latents[i] = saved.restore(start)
		}
		if p.loopStates != nil {
			s.loopStates = new([maxLoops][layers][width]float32)
			*s.loopStates = *p.loopStates
			s.loopLatent = new([maxLoops]latentCache)
			for i, saved := range p.loopLatent {
				s.loopLatent[i] = saved.restore(start)
			}
		}
		if _, err := s.consume(ctx, ids[start:prefix], false, nil); err != nil {
			return nil, err
		}
		for i := range s.latents {
			s.latents[i].replayFrom = 0
		}
		if s.loopLatent != nil {
			for i := range s.loopLatent {
				s.loopLatent[i].replayFrom = 0
			}
		}
	} else {
		if _, err := s.consume(ctx, ids[:start], false, nil); err != nil {
			return nil, err
		}
		p := &prefixReplay{state: s.state}
		if s.loopStates != nil {
			p.loopStates = new([maxLoops][layers][width]float32)
			*p.loopStates = *s.loopStates
		}
		if _, err := s.consume(ctx, ids[start:prefix], false, nil); err != nil {
			return nil, err
		}
		for i := range s.latents {
			p.latents[i] = saveLatents(&s.latents[i])
		}
		if s.loopLatent != nil {
			p.loopLatent = new([maxLoops]savedLatents)
			for i := range s.loopLatent {
				p.loopLatent[i] = saveLatents(&s.loopLatent[i])
			}
		}
		m.headerReplay = p
	}
	return s.consume(ctx, ids[prefix:], stream, nil)
}
