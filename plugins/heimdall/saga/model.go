package saga

import (
	"context"
	"fmt"
	"math"
	"slices"
)

const (
	width       = 2560
	layers      = 32
	vocabSize   = 32000
	contextSize = 2048
)

type projector interface {
	Upload(string, []byte) error
	Multiply(string, []float32, int) ([]float32, error)
	Release()
}
type head struct {
	names   []string
	center  []float32
	weights []byte
}
type heads struct {
	user                       head
	selector, policy, residual head
	ids                        []int
	scale                      float32
}
type model struct {
	// Only the fixed public header is shared. Generator.gate serializes access.
	headerIDs   []int
	headerState *[layers][width]float32
	outputHead  func([]float32) ([]float32, error)
	tokenStep   func([]float32, *[layers][width]float32) error
	// Maximum consecutive prompt tokens accepted by tokenStep; zero means serial.
	promptBatch int
	tok         *tokenizer
	heads       heads
	emb         []byte
	norms       map[string][]float32
	rows        map[string]int
	bounds      []float32
	backend     projector
}

func lowerBounds(raw []float32) []float32 {
	out := make([]float32, len(raw))
	for j := 0; j < width; j++ {
		peak := raw[j]
		for k := j; k < len(raw); k += width {
			peak = max(peak, raw[k])
		}
		var sum float32
		for k := j; k < len(raw); k += width {
			out[k] = float32(math.Exp(float64(raw[k] - peak)))
			sum += out[k]
		}
		first := out[j] / sum
		var acc float32
		for k := j; k < len(raw); k += width {
			acc += out[k] / sum
			out[k] = acc - first
		}
	}
	return out
}

func magnitude(x []float32) float64 {
	var s float64
	for _, v := range x {
		s += float64(v) * float64(v)
	}
	return s
}

func norm(x, w []float32, eps float64) []float32 {
	z := make([]float32, len(x))
	d := float32(math.Sqrt(magnitude(x)/float64(len(x)) + eps))
	for i, v := range x {
		z[i] = v * w[i] / d
	}
	return z
}

func sigmoid(x float32) float32 { return 1 / (1 + float32(math.Exp(-float64(x)))) }

func (h head) centered(x []float32) ([]float32, float32) {
	d := float32(math.Sqrt(max(magnitude(x), 1e-16)))
	z := make([]float32, len(x))
	for i, v := range x {
		z[i] = v/d - h.center[i]
	}
	d = float32(math.Sqrt(max(magnitude(z), 1e-16)))
	return z, d
}
func (h head) scores(x []float32) []float32 {
	z, d := h.centered(x)
	scores := make([]float32, len(h.weights)/width)
	for row := range scores {
		var sum float32
		for j, b := range h.weights[row*width : (row+1)*width] {
			sum += float32(int8(b)) * z[j]
		}
		scores[row] = sum / d
	}
	return scores
}
func (h head) choose(x []float32) string {
	scores := h.scores(x)
	return h.names[slices.Index(scores, slices.Max(scores))]
}

func quantizedInput(x, w []float32) ([]float32, float32) {
	a := norm(x, w, 1e-8)
	var peak float32
	for _, v := range a {
		peak = max(peak, v, -v)
	}
	if peak == 0 {
		return a, 0
	}
	scale := 127 / peak
	for j, v := range a {
		a[j] = float32(math.RoundToEven(float64(v * scale)))
	}
	return a, peak / 127
}
func (m *model) project(name string, x []float32) ([]float32, error) {
	a, scale := quantizedInput(x, m.norms[name+".norm"])
	if scale == 0 {
		return make([]float32, m.rows[name]), nil
	}
	y, err := m.backend.Multiply(name, a, m.rows[name])
	if err != nil {
		return nil, err
	}
	for j := range y {
		y[j] *= scale
	}
	return y, nil
}

// Each sequence owns one recurrent vector per layer, independent of history length.
type sequence struct {
	m     *model
	state [layers][width]float32
}

func (s *sequence) step(ctx context.Context, id int) ([]float32, error) {
	return s.advance(ctx, id, false)
}

// resident is valid only while holding the generator gate immediately after
// advancing this sequence. A resident stream cannot be forked or resumed
// from its stale host snapshot. Ordinary step always synchronizes both copies.
func (m *model) embed(id int, x []float32) {
	for j := range x {
		x[j] = math.Float32frombits(uint32(le.Uint16(m.emb[(id*width+j)*2:])) << 16)
	}
}

func (s *sequence) advance(ctx context.Context, id int, resident bool) ([]float32, error) {
	m := s.m
	x := make([]float32, width)
	m.embed(id, x)
	if m.tokenStep != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		state := &s.state
		if resident {
			state = nil
		}
		if err := m.tokenStep(x, state); err != nil {
			return nil, err
		}
		return norm(x, m.norms["model.norm"], 1e-6), nil
	}
	for i := range layers {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		b := fmt.Sprintf("model.layers.%d.", i)
		a := b + "attn."
		z := norm(x, m.norms[b+"attn_norm"], 1e-6)
		f, err := m.project(a+"f_proj", z)
		if err != nil {
			return nil, err
		}
		u, err := m.project(a+"i_proj", z)
		if err != nil {
			return nil, err
		}
		g, err := m.project(a+"g_proj", z)
		if err != nil {
			return nil, err
		}
		g = norm(g, m.norms[a+"g_norm"], 1e-6)
		for j := range x {
			lo := m.bounds[i*width+j]
			forget := lo + (1-lo)*sigmoid(f[j])
			h := forget*s.state[i][j] + (1-forget)*u[j]*sigmoid(u[j])
			s.state[i][j] = h
			g[j] *= h * sigmoid(h)
		}
		y, err := m.project(a+"o_proj", g)
		if err != nil {
			return nil, err
		}
		for j := range x {
			x[j] += y[j]
		}
		z = norm(x, m.norms[b+"mlp_norm"], 1e-6)
		pair, err := m.project(b+"mlp.gate_proj", z)
		if err != nil {
			return nil, err
		}
		gate := pair[:len(pair)/2]
		for j, v := range gate {
			gate[j] = v * sigmoid(v) * pair[len(gate)+j]
		}
		y, err = m.project(b+"mlp.down_proj", gate)
		if err != nil {
			return nil, err
		}
		for j := range x {
			x[j] += y[j]
		}
	}
	return norm(x, m.norms["model.norm"], 1e-6), nil
}

func (s *sequence) prefill(ctx context.Context, text string, budget int) ([]float32, error) {
	ids, err := s.m.tok.encode(text)
	if err != nil {
		return nil, err
	}
	return s.prefillIDs(ctx, ids, budget)
}

// Called on a fresh sequence. Check actual BPE IDs before reusing a prefix:
// a merge at the boundary can change the last token of the static header.
func (s *sequence) prefillIDs(ctx context.Context, ids []int, budget int) ([]float32, error) {
	return s.fill(ctx, ids, budget, false)
}

func (s *sequence) fill(ctx context.Context, ids []int, budget int, stream bool) ([]float32, error) {
	if len(ids)+budget > contextSize {
		return nil, fmt.Errorf("SAGA context exceeded: %d + %d", len(ids), budget)
	}
	m := s.m
	n := len(m.headerIDs)
	cache := n > 0 && len(ids) > n && slices.Equal(ids[:n], m.headerIDs)
	if cache && m.headerState != nil {
		s.state = *m.headerState
		ids = ids[n:]
		cache = false
	}
	if cache {
		if _, err := s.consume(ctx, ids[:n], false, nil); err != nil {
			return nil, err
		}
		state := s.state
		m.headerState = &state
		ids = ids[n:]
	}
	return s.consume(ctx, ids, stream, nil)
}

// Only known input tokens can share a layer pass. The last state of each
// synchronized chunk is a valid fork point. A streaming call starts from
// the supplied snapshot and then owns the device until the gate is released.
func (s *sequence) consume(ctx context.Context, ids []int, stream bool, visit func(int, []float32)) ([]float32, error) {
	m := s.m
	var x []float32
	for pos := 0; pos < len(ids); {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		n := min(m.promptBatch, len(ids)-pos)
		if n < 2 || m.tokenStep == nil {
			var err error
			x, err = s.advance(ctx, ids[pos], stream && pos > 0)
			if err != nil {
				return nil, err
			}
			if visit != nil {
				visit(pos, x)
			}
			pos++
			continue
		}
		buf := make([]float32, n*width)
		for i, id := range ids[pos : pos+n] {
			m.embed(id, buf[i*width:(i+1)*width])
		}
		state := &s.state
		if stream && pos > 0 {
			state = nil
		}
		if err := m.tokenStep(buf, state); err != nil {
			return nil, err
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		for i := range n {
			if visit == nil && pos+i+1 != len(ids) {
				continue
			}
			x = norm(buf[i*width:(i+1)*width], m.norms["model.norm"], 1e-6)
			if visit != nil {
				visit(pos+i, x)
			}
		}
		pos += n
	}
	return x, nil
}

func (m *model) logits(x []float32) ([]float32, error) {
	if m.outputHead != nil {
		return m.outputHead(x)
	}
	scores, err := m.project("lm_head", x)
	if err != nil {
		return nil, err
	}
	for j, v := range m.heads.residual.scores(x) {
		scores[m.heads.ids[j]] += m.heads.scale * v
	}
	return scores, nil
}

// Shared layout for Metal and Vulkan recurrent kernels.
func (m *model) layerData(i int) ([]float32, error) {
	b := fmt.Sprintf("model.layers.%d.", i)
	var data []float32
	for _, key := range []string{"attn_norm", "attn.f_proj.norm", "attn.i_proj.norm", "attn.g_proj.norm", "attn.g_norm", "attn.o_proj.norm", "mlp_norm", "mlp.gate_proj.norm"} {
		v := m.norms[b+key]
		if len(v) != width {
			return nil, fmt.Errorf("missing SAGA norm %s", key)
		}
		data = append(data, v...)
	}
	data = append(data, m.bounds[i*width:(i+1)*width]...)
	data = append(data, m.norms[b+"mlp.down_proj.norm"]...)
	if len(data) != 9*width+6912 {
		return nil, fmt.Errorf("invalid SAGA layer %d", i)
	}
	return data, nil
}
