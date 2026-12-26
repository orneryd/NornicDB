package saga

import (
	"math"
	"slices"
)

const (
	latentWidth      = 64
	latentWindow     = 32
	latentStride     = 4
	latentTop        = 16
	latentCandidates = latentTop + latentWindow + latentStride - 1
	fp4Block         = 16
	latentIndex      = 8
)

var fp4Magnitudes = [...]float32{0, .5, 1, 1.5, 2, 3, 4, 6}

type packedLatent struct {
	scale [latentWidth / fp4Block]float32
	codes [latentWidth / 2]byte
	index [latentIndex]float32
}

func packLatent(x [latentWidth]float32) (p packedLatent) {
	for b := range p.scale {
		block := x[b*fp4Block : (b+1)*fp4Block]
		var peak float32
		for _, v := range block {
			peak = max(peak, v, -v)
		}
		p.scale[b] = peak / 6
		if p.scale[b] == 0 {
			continue
		}
		for j, v := range block {
			v /= p.scale[b]
			a := max(v, -v)
			var code byte
			for int(code)+1 < len(fp4Magnitudes) &&
				a > (fp4Magnitudes[code]+fp4Magnitudes[code+1])/2 {
				code++
			}
			if v < 0 {
				code |= 8
			}
			p.codes[(b*fp4Block+j)/2] |= code << (4 * (j % 2))
		}
	}
	for j, v := range x {
		p.index[j/(latentWidth/latentIndex)] += v / (latentWidth / latentIndex)
	}
	return
}

func (p *packedLatent) unpack() (x [latentWidth]float32) {
	for i := range x {
		c := (p.codes[i/2] >> (4 * (i % 2))) & 15
		x[i] = fp4Magnitudes[c&7] * p.scale[i/fp4Block]
		if c&8 != 0 {
			x[i] = -x[i]
		}
	}
	return
}

type latentWindowState struct {
	recent  [latentWindow][latentWidth]float32
	pending [latentStride][latentWidth]float32
	count   int
}

type latentCache struct {
	local      [2]latentWindowState
	history    []packedLatent
	selected   [latentTop]int
	nSelect    int
	replayFrom int
}

func (c latentCache) fork() latentCache {
	// Completed groups are immutable; force copy-on-append for branches.
	c.history = c.history[:len(c.history):len(c.history)]
	return c
}

func (c *latentCache) push(member int, kv []float32) {
	w := &c.local[member]
	slot := w.count % latentWindow
	if c.replayFrom == 0 && w.count >= latentWindow {
		index := (w.count - latentWindow) % latentStride
		w.pending[index] = w.recent[slot]
		if member == 0 && index == latentStride-1 {
			var mean [latentWidth]float32
			for _, old := range w.pending {
				for j, value := range old {
					mean[j] += value / latentStride
				}
			}
			c.history = append(c.history, packLatent(mean))
		}
	}
	copy(w.recent[slot][:], kv)
	w.count++
}

func latentDot(q []float32, kv *[latentWidth]float32) float32 {
	var score float32
	for i, v := range q {
		score += v * kv[i]
	}
	return score
}

type latentCandidate struct {
	kv  [latentWidth]float32
	age int
}

// The writer computes one index selection for both layers. The reader has
// its own main query but reuses the selected indices and long-range latents.
func (c *latentCache) selectGlobal(query []float32) {
	type score struct {
		index int
		value float32
	}
	var selected [latentTop]score
	n := 0
	visible := len(c.history)
	if c.replayFrom != 0 {
		visible = min(visible, max(0, c.local[0].count-latentWindow)/latentStride)
	}
	for i := range visible {
		var value float32
		for j, k := range c.history[i].index {
			value += k * query[j]
		}
		if n == latentTop && value <= selected[n-1].value {
			continue
		}
		at := n
		if at < latentTop {
			n++
		} else {
			at--
		}
		for at > 0 && value > selected[at-1].value {
			selected[at] = selected[at-1]
			at--
		}
		selected[at] = score{i, value}
	}
	c.nSelect = n
	for i, entry := range selected[:n] {
		c.selected[i] = entry.index
	}
}

func (c *latentCache) candidates(member int, scratch *[latentCandidates]latentCandidate) []latentCandidate {
	w := &c.local[member]
	replay := scratch[:0]
	for _, index := range c.selected[:c.nSelect] {
		replay = append(replay, latentCandidate{c.history[index].unpack(), w.count - (index+1)*latentStride})
	}
	start := max(0, w.count-latentWindow)
	if c.replayFrom != 0 {
		start = max(start, c.replayFrom)
	} else {
		pending := start % latentStride
		for i := range pending {
			replay = append(replay, latentCandidate{w.pending[i], w.count - start + pending - i - 1})
		}
	}
	for i := start; i < w.count; i++ {
		replay = append(replay, latentCandidate{w.recent[i%latentWindow], w.count - i - 1})
	}
	return replay
}

func attendLatents(query []float32, replay []latentCandidate, slope float32, out []float32) {
	var scores [latentCandidates]float32
	for i := range replay {
		scores[i] = latentDot(query, &replay[i].kv)/8 - slope*float32(replay[i].age)
	}
	top := slices.Max(scores[:len(replay)])
	var sum float32
	for i := range replay {
		w := float32(math.Exp(float64(scores[i] - top)))
		sum += w
		for j, v := range replay[i].kv {
			out[j] += w * v
		}
	}
	for j := range out {
		out[j] /= sum
	}
}
