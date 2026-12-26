package saga

import (
	"context"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"slices"
)

const (
	hybridMagic   = "SAGAMIX\x01"
	hybridGroups  = 3
	latentHeads   = 4
	sparseExperts = 4
	expertWidth   = 128
	hybridSize    = len(hybridMagic) + hybridGroups*((width*((4*latentHeads+2)*latentWidth+latentIndex))/64*18+
		sparseExperts*(4*width+3*expertWidth*width/64*18))
)

type hybridLayer struct {
	kv, query, output string
}

type hybridGroup struct {
	layers  [2]hybridLayer
	router  []float32
	experts [sparseExperts][2]string
}

type hybridModel struct {
	groups [hybridGroups]hybridGroup
	top    int
}

// Each adjacent pair shares one latent cache. The input, recurrent and output
// blocks have separate groups so cache writers never cross a loop boundary.
func hybridLocation(layer int) (group, member int) {
	switch layer {
	case 6, 7:
		return 0, layer - 6
	case 22, 23:
		return 1, layer - 22
	case 30, 31:
		return 2, layer - 30
	default:
		return -1, -1
	}
}

func loadHybrid(ctx context.Context, path string, backend projector, top int) (*hybridModel, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return readHybrid(ctx, f, backend, top)
}

func readHybrid(ctx context.Context, f io.Reader, backend projector, top int) (*hybridModel, error) {
	var magic [len(hybridMagic)]byte
	if _, err := io.ReadFull(f, magic[:]); err != nil || string(magic[:]) != hybridMagic {
		return nil, fmt.Errorf("invalid SAGA hybrid weights header")
	}
	readMatrix := func(name string, cols, rows int) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		data := make([]byte, cols/64*rows*18)
		if _, err := io.ReadFull(f, data); err != nil {
			return "", fmt.Errorf("%s: %w", name, err)
		}
		scale := le.Uint16(data)
		if scale < 0x0400 || scale >= 0x7c00 {
			return "", fmt.Errorf("%s: invalid T64 scale", name)
		}
		for i := 0; i < len(data); i += 18 {
			if le.Uint16(data[i:]) != scale {
				return "", fmt.Errorf("%s: inconsistent T64 scale", name)
			}
			for _, codes := range data[i+2 : i+18] {
				if codes&(codes>>1)&0x55 != 0 {
					return "", fmt.Errorf("%s: reserved T64 code", name)
				}
			}
		}
		return name, backend.Upload(name, data)
	}
	readRouter := func(prefix string) ([]float32, error) {
		data := make([]byte, 4*sparseExperts*width)
		if _, err := io.ReadFull(f, data); err != nil {
			return nil, err
		}
		router := floats(data)
		for _, w := range router {
			if !finite(w) {
				return nil, fmt.Errorf("%s: invalid router weight", prefix)
			}
		}
		return router, nil
	}
	result, err := hybridLayout(top, readMatrix, readRouter)
	if err != nil {
		return nil, err
	}
	var extra [1]byte
	if _, err := f.Read(extra[:]); err != io.EOF {
		return nil, fmt.Errorf("invalid SAGA hybrid weights length")
	}
	return result, nil
}

// Keep serialization order, shapes and projection bindings in one place.
func hybridLayout(top int, matrix func(string, int, int) (string, error), router func(string) ([]float32, error)) (*hybridModel, error) {
	result := &hybridModel{top: top}
	var err error
	for i := range result.groups {
		g := &result.groups[i]
		prefix := fmt.Sprintf("hybrid.%d.", i)
		for j := range g.layers {
			b := fmt.Sprintf("%s%d.", prefix, j)
			g.layers[j].kv, err = matrix(b+"latent", width, latentWidth)
			if err != nil {
				return nil, err
			}
			g.layers[j].query, err = matrix(b+"query", width, hybridQueryWidth(j))
			if err != nil {
				return nil, err
			}
			g.layers[j].output, err = matrix(b+"output", latentHeads*latentWidth, width)
			if err != nil {
				return nil, err
			}
		}
		g.router, err = router(prefix)
		if err != nil {
			return nil, err
		}
		for j := range g.experts {
			b := fmt.Sprintf("%sexpert.%d.", prefix, j)
			g.experts[j][0], err = matrix(b+"gate_up", width, 2*expertWidth)
			if err != nil {
				return nil, err
			}
			g.experts[j][1], err = matrix(b+"down", expertWidth, width)
			if err != nil {
				return nil, err
			}
		}
	}
	return result, nil
}

func initHybrid(ctx context.Context, backend projector, rng *rand.Rand) (*hybridModel, error) {
	return hybridLayout(2, func(name string, cols, rows int) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		t64 := make([]byte, cols/64*rows*18)
		// Powers of two keep the initial scales representable on every backend.
		scale := uint16(0x2400) // 1/64
		if cols < width {
			scale = 0x2800 // 1/32
		}
		for i := 0; i < len(t64); i += 18 {
			le.PutUint16(t64[i:], scale)
			for j := i + 2; j < i+18; j++ {
				var packed byte
				for shift := range 4 {
					packed |= byte(rng.IntN(3)) << (2 * shift)
				}
				t64[j] = packed
			}
		}
		return name, backend.Upload(name, t64)
	}, func(_ string) ([]float32, error) {
		router := make([]float32, sparseExperts*width)
		for i := range router {
			router[i] = float32(.01 * rng.NormFloat64())
		}
		return router, nil
	})
}

func writeHybrid(w io.Writer, h *hybridModel, backend cpu) error {
	if _, err := io.WriteString(w, hybridMagic); err != nil {
		return err
	}
	next := 0
	_, err := hybridLayout(h.top, func(name string, _, _ int) (string, error) {
		_, err := w.Write(backend[name])
		return name, err
	}, func(_ string) ([]float32, error) {
		router := h.groups[next].router
		next++
		data := make([]byte, 4*len(router))
		for i, value := range router {
			le.PutUint32(data[4*i:], math.Float32bits(value))
		}
		_, err := w.Write(data)
		return nil, err
	})
	return err
}

func (m *model) quantizedHybridInput(name string, x []float32) ([]float32, float32, error) {
	a := slices.Grow(m.hybridInput[:0], len(x))[:len(x)]
	peak, err := quantizeHybridInto(name, a, x)
	if err != nil || peak == 0 {
		return nil, 0, err
	}
	return a, peak / 127, nil
}

// Return the peak separately from the output scale: a subnormal peak may
// round to zero when divided by 127 and still have nonzero quantized lanes.
func quantizeHybridInto(name string, a, x []float32) (float32, error) {
	var peak float32
	for _, v := range x {
		if !finite(v) {
			return 0, fmt.Errorf("%s: nonfinite projection input", name)
		}
		peak = max(peak, v, -v)
	}
	if peak == 0 {
		clear(a)
		return 0, nil
	}
	for i, v := range x {
		a[i] = float32(math.RoundToEven(float64(v/peak) * 127))
	}
	return peak, nil
}

func rescaleHybrid(name string, y []float32, scale float32) error {
	for j := range y {
		y[j] *= scale
		if !finite(y[j]) {
			return fmt.Errorf("%s: nonfinite projection output", name)
		}
	}
	return nil
}

func (m *model) hybridProject(name string, x []float32, rows int) ([]float32, error) {
	a, scale, err := m.quantizedHybridInput(name, x)
	if err != nil {
		return nil, err
	}
	if a == nil {
		return make([]float32, rows), nil
	}
	y, err := m.backend.Multiply(name, a, rows)
	if err != nil {
		return nil, err
	}
	if err := rescaleHybrid(name, y, scale); err != nil {
		return nil, err
	}
	return y, nil
}

type pairedProjector interface {
	MultiplyPair([2]string, []float32, [2]int, bool) ([]float32, error)
}

// Independent hybrid projections can share a submission. A nil second
// input means both matrices read the same activation.
func (m *model) hybridProjectPair(names [2]string, inputs [2][]float32, rows [2]int) ([2][]float32, error) {
	var result [2][]float32
	shared := inputs[1] == nil
	if shared {
		inputs[1] = inputs[0]
	}
	paired, ok := m.backend.(pairedProjector)
	if !ok {
		for i, name := range names {
			y, err := m.hybridProject(name, inputs[i], rows[i])
			if err != nil {
				return result, err
			}
			result[i] = y
		}
		return result, nil
	}
	cols := len(inputs[0])
	size := cols
	if !shared {
		size += cols
	}
	a := slices.Grow(m.hybridInput[:0], size)[:size]
	peak, err := quantizeHybridInto(names[0], a[:cols], inputs[0])
	if err != nil {
		return result, err
	}
	if peak == 0 && shared {
		return [2][]float32{make([]float32, rows[0]), make([]float32, rows[1])}, nil
	}
	scales := [2]float32{peak / 127, peak / 127}
	if !shared {
		peak, err := quantizeHybridInto(names[1], a[cols:], inputs[1])
		if err != nil {
			return result, err
		}
		scales[1] = peak / 127
	}
	y, err := paired.MultiplyPair(names, a, rows, shared)
	if err != nil {
		return result, err
	}
	return rescaleHybridPair(names, y, rows[0], scales)
}

func splitHybridPair(y []float32, firstRows int) [2][]float32 {
	return [2][]float32{y[:firstRows:firstRows], y[firstRows:]}
}

func rescaleHybridPair(names [2]string, y []float32, firstRows int, scales [2]float32) ([2][]float32, error) {
	result := splitHybridPair(y, firstRows)
	for i, name := range names {
		if err := rescaleHybrid(name, result[i], scales[i]); err != nil {
			return result, err
		}
	}
	return result, nil
}

func hybridAttentionRows(member int) [2]int {
	return [2]int{hybridQueryWidth(member), latentWidth}
}

func (layer hybridLayer) attend(m *model, member int, projections [2][]float32, cache *latentCache) ([]float32, error) {
	q, kv := projections[0], projections[1]
	cache.push(member, kv)
	if member == 0 {
		cache.selectGlobal(q[latentHeads*latentWidth:])
	}
	var scratch [latentCandidates]latentCandidate
	replay := cache.candidates(member, &scratch)
	values := make([]float32, latentHeads*latentWidth)
	for head := range latentHeads {
		start := head * latentWidth
		slope := float32(uint32(1)<<head) / 256
		attendLatents(q[start:start+latentWidth], replay, slope, values[start:start+latentWidth])
	}
	return m.hybridProject(layer.output, values, width)
}

func hybridQueryWidth(member int) int {
	if member == 0 {
		return latentHeads*latentWidth + latentIndex
	}
	return latentHeads * latentWidth
}

func routeMargin(scores []float32) (float32, error) {
	var highest, runnerUp = float32(math.Inf(-1)), float32(math.Inf(-1))
	for _, score := range scores {
		if !finite(score) {
			return 0, fmt.Errorf("nonfinite SAGA route score")
		}
		if score > highest {
			highest, runnerUp = score, highest
		} else {
			runnerUp = max(runnerUp, score)
		}
	}
	return highest - runnerUp, nil
}

func (g *hybridGroup) moe(m *model, z, shared, scores []float32, top int) error {
	chosen := make([]int, top)
	weights := make([]float32, top)
	var sum float32
	for i := range chosen {
		id, score, err := bestScore(scores)
		if err != nil {
			return err
		}
		chosen[i] = id
		weights[i] = score
		scores[id] = float32(math.Inf(-1))
	}
	peak := weights[0]
	for i := range weights {
		weights[i] = float32(math.Exp(float64(weights[i] - peak)))
		sum += weights[i]
	}
	add := func(i int, y []float32) {
		weight := weights[i] / sum
		for j, value := range y {
			shared[j] += weight * value
		}
	}
	first := 0
	if _, ok := m.backend.(pairedProjector); ok {
		for ; first+1 < len(chosen); first += 2 {
			expertA, expertB := g.experts[chosen[first]], g.experts[chosen[first+1]]
			gates, err := m.hybridProjectPair([2]string{expertA[0], expertB[0]}, [2][]float32{z}, [2]int{2 * expertWidth, 2 * expertWidth})
			if err != nil {
				return err
			}
			inputs := [2][]float32{swiglu(gates[0]), swiglu(gates[1])}
			outputs, err := m.hybridProjectPair([2]string{expertA[1], expertB[1]}, inputs, [2]int{width, width})
			if err != nil {
				return err
			}
			add(first, outputs[0])
			add(first+1, outputs[1])
		}
	}
	for i := first; i < len(chosen); i++ {
		expert := g.experts[chosen[i]]
		pair, err := m.hybridProject(expert[0], z, 2*expertWidth)
		if err != nil {
			return err
		}
		y, err := m.hybridProject(expert[1], swiglu(pair), width)
		if err != nil {
			return err
		}
		add(i, y)
	}
	return nil
}
