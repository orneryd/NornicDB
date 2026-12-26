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
	headerIDs           []int
	headerState         *[layers][width]float32
	headerReplay        *prefixReplay
	publicPrefix        []int
	outputHead          func([]float32) ([]float32, error)
	transientHead       func([]float32) ([]float32, error)
	batchHead           func([][]float32) ([][]float32, error)
	tokenStep           func([]float32, *[layers][width]float32) error
	blockStep           func(int, int, [][]float32, *[layers][width]float32, *elrPass) error
	sublayerStep        func(int, []float32, *[width]float32) ([]float32, error)
	hybridAttentionStep func(int, []float32, *[width]float32, hybridLayer, [2]int) ([]float32, [2][]float32, error)
	sharedMLPStep       func(int, []float32) ([]float32, error)
	recurrentStep       func(int, []float32, *[width]float32) ([]float32, error)
	ordinaryBlockStep   func(int, int, []float32, *[layers][width]float32, *elrPass) (bool, error)
	layerInput          []float32 // reusable only while holding the generator gate
	hybridInput         []float32 // quantized projection staging under the same gate
	// Maximum consecutive prompt tokens accepted by tokenStep; zero means serial.
	promptBatch int
	tok         *tokenizer
	heads       heads
	emb         []byte
	norms       map[string][]float32
	rows        map[string]int
	bounds      []float32
	backend     projector
	// loops is the number of passes through the shared recurrent block.
	// Pretrained SAGA uses one pass; higher values are opt-in Elastic Latent
	// Recurrence runs with Dory2.0-style loop conditioning when loaded.
	loops int
	// loopCond holds learned per-position/per-budget conditioning vectors.
	loopCond           *loopConditioning
	elr                *elasticRecurrence
	hybrid             *hybridModel
	loopDraft          int
	routeConsultMargin float32
	// loopCache selects last-loop (single state footprint) or per-loop state.
	loopCache loopCacheMode
	// layerStep is a test/ablation hook that replaces one backbone layer.
	layerStep      func(int, []float32, *[layers][width]float32) error
	untrainedToken func(int) bool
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
	normInto(z, x, w, eps)
	return z
}

func normInto(z, x, w []float32, eps float64) {
	d := float32(math.Sqrt(magnitude(x)/float64(len(x)) + eps))
	for i, v := range x {
		z[i] = v * w[i] / d
	}
}

func (h head) centered(x []float32) ([]float32, float32) {
	z := make([]float32, len(x))
	return z, h.centerInto(z, x)
}

func (h head) centerInto(z, x []float32) float32 {
	d := float32(math.Sqrt(max(magnitude(x), 1e-16)))
	for i, v := range x {
		z[i] = v/d - h.center[i]
	}
	return float32(math.Sqrt(max(magnitude(z), 1e-16)))
}

const headInputStride = 2*width + 2

func (m *model) packHeadInput(dst, x []float32) {
	scale := quantizeInputInto(dst[:width], x, m.norms["lm_head.norm"], projectionDenominator(x))
	d := m.heads.residual.centerInto(dst[width:2*width], x)
	dst[2*width], dst[2*width+1] = scale, m.heads.scale/d
}

// decodeLogits is consumed before the next vocabulary projection. Batch
// verification retains logits and must use the owned output instead.
func (m *model) decodeLogits(x []float32) ([]float32, error) {
	if m.outputHead != nil && m.transientHead != nil {
		return m.transientHead(x)
	}
	return m.logits(x)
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
	a := make([]float32, len(x))
	return a, quantizeInputInto(a, x, w, projectionDenominator(x))
}

func projectionDenominator(x []float32) float32 {
	return float32(math.Sqrt(magnitude(x)/float64(len(x)) + 1e-8))
}

func quantizeInputInto(a, x, w []float32, denominator float32) float32 {
	var peak float32
	for j, v := range x {
		v = v * w[j] / denominator
		a[j] = v
		peak = max(peak, v, -v)
	}
	if peak == 0 {
		return 0
	}
	scale := 127 / peak
	for j, v := range a {
		a[j] = float32(math.RoundToEven(float64(v * scale)))
	}
	return peak / 127
}
func (m *model) project(name string, x []float32) ([]float32, error) {
	a, scale := quantizedInput(x, m.norms[name+".norm"])
	return m.projectQuantized(name, a, scale)
}

func (m *model) projectQuantized(name string, a []float32, scale float32) ([]float32, error) {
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
	m        *model
	state    [layers][width]float32
	loopHook LoopHook
	pos      int
	// loopStates is allocated only for per-loop caching with loops > 1.
	loopStates *[maxLoops][layers][width]float32
	latents    *[hybridGroups]latentCache
	loopLatent *[maxLoops]latentCache
}

func (s sequence) clone() sequence {
	if s.loopStates != nil {
		b := new([maxLoops][layers][width]float32)
		*b = *s.loopStates
		s.loopStates = b
	}
	if s.latents != nil {
		value := *s.latents
		for i := range value {
			value[i] = value[i].fork()
		}
		s.latents = &value
	}
	if s.loopLatent != nil {
		value := *s.loopLatent
		for i := range value {
			value[i] = value[i].fork()
		}
		s.loopLatent = &value
	}
	return s
}

func (s *sequence) fused() bool {
	m := s.m
	return m.tokenStep != nil && m.loops <= 1 && m.loopCond == nil && m.elr == nil && m.hybrid == nil && s.loopHook == nil && m.layerStep == nil
}

func (s *sequence) runBlock(ctx context.Context, start, end int, x []float32, state *[layers][width]float32, pass *elrPass, recurrent *latentCache, event LoopEvent) error {
	m := s.m
	if state != nil && m.ordinaryBlockStep != nil && m.layerStep == nil {
		if next := m.ordinaryBlockEnd(start, end); next > start {
			if err := ctx.Err(); err != nil {
				return err
			}
			done, err := m.ordinaryBlockStep(start, next, x, state, pass)
			if err != nil {
				return err
			}
			if done {
				start = next
			}
		}
	}
	for i := start; i < end; {
		if err := ctx.Err(); err != nil {
			return err
		}
		if next := s.m.deviceBlockEnd(i, end); next > i {
			if err := s.m.blockStep(i, next, [][]float32{x}, state, pass); err != nil {
				return err
			}
			i = next
			continue
		}
		var film *[2]elrFiLM
		if pass != nil {
			film = &pass.layers[i-loopInputLayers]
		}
		var hybrid *hybridGroup
		var cache *latentCache
		member := 0
		if group, index := hybridLocation(i); s.latents != nil && group >= 0 {
			hybrid, member = &s.m.hybrid.groups[group], index
			cache = &s.latents[group]
			if recurrent != nil {
				cache = recurrent
			}
		}
		if err := s.runLayer(ctx, i, x, state, film, hybrid, member, cache, event); err != nil {
			return err
		}
		i++
	}
	return nil
}

// The hybrid pairs and consultation points remain host boundaries. A
// contiguous span between them can keep its intermediate tensors on device.
func (m *model) deviceBlockEnd(start, end int) int {
	if m.blockStep == nil || m.elr == nil || m.layerStep != nil {
		return start
	}
	return m.ordinaryBlockEnd(start, end)
}

func (m *model) ordinaryBlockEnd(start, end int) int {
	if m.hybrid == nil {
		return end
	}
	for layer := start; layer < end; layer++ {
		if group, _ := hybridLocation(layer); group >= 0 {
			return layer
		}
	}
	return end
}

// runLayer handles a layer that is not in a device block. Hybrid layers
// keep their attention cache, expert routing, and consultation here even
// when the backbone sublayers run on Metal.
func (s *sequence) runLayer(ctx context.Context, i int, x []float32, state *[layers][width]float32, film *[2]elrFiLM, hybrid *hybridGroup, member int, cache *latentCache, event LoopEvent) error {
	m := s.m
	if state == nil {
		return fmt.Errorf("SAGA layer %d requires host state", i)
	}
	if m.layerStep != nil {
		return m.layerStep(i, x, state)
	}
	b := fmt.Sprintf("model.layers.%d.", i)
	a := b + "attn."
	var attnFilm, mlpFilm *elrFiLM
	if film != nil {
		attnFilm, mlpFilm = &film[0], &film[1]
	}
	z := m.layerInput
	if z == nil {
		z = make([]float32, width)
	}
	normInto(z, x, m.norms[b+"attn_norm"], 1e-6)
	attnFilm.input(z)
	var y []float32
	var attention [2][]float32
	var err error
	device := m.sublayerStep != nil && m.elr != nil
	if device && hybrid != nil && m.hybridAttentionStep != nil {
		y, attention, err = m.hybridAttentionStep(i, z, &state[i], hybrid.layers[member], hybridAttentionRows(member))
	} else if device {
		y, err = m.sublayerStep(i, z, &state[i])
	} else {
		y, err = m.recurrentAttention(i, a, z, &state[i])
	}
	if err != nil {
		return err
	}
	if hybrid != nil {
		layer := hybrid.layers[member]
		if attention[0] == nil {
			attention, err = m.hybridProjectPair([2]string{layer.query, layer.kv}, [2][]float32{z}, hybridAttentionRows(member))
			if err != nil {
				return err
			}
		}
		latent, err := layer.attend(m, member, attention, cache)
		if err != nil {
			return err
		}
		for j, value := range latent {
			y[j] += value
		}
	}
	attnFilm.add(x, y)
	normInto(z, x, m.norms[b+"mlp_norm"], 1e-6)
	mlpFilm.input(z)
	var routes []float32
	if hybrid != nil && member == 1 {
		routes = elrLinear(hybrid.router, z)
		if s.loopHook != nil && m.routeConsultMargin > 0 {
			gap, err := routeMargin(routes)
			if err != nil {
				return err
			}
			if gap <= m.routeConsultMargin {
				event.Routing = true
				event.Piece, event.Unknown, event.Untrained = m.tokenStatus(event.Token)
				if err := s.applyConsultation(ctx, event, x); err != nil {
					return err
				}
				normInto(z, x, m.norms[b+"mlp_norm"], 1e-6)
				mlpFilm.input(z)
				routes = elrLinear(hybrid.router, z)
			}
		}
	}
	if device {
		y, err = m.sublayerStep(i, z, nil)
	} else {
		y, err = m.sharedMLP(i, b, z)
	}
	if err != nil {
		return err
	}
	if routes != nil {
		if err := hybrid.moe(m, z, y, routes, m.hybrid.top); err != nil {
			return err
		}
	}
	mlpFilm.add(x, y)
	return nil
}

func (m *model) sharedMLP(layer int, prefix string, x []float32) ([]float32, error) {
	if m.sharedMLPStep != nil {
		y, err := m.sharedMLPStep(layer, x)
		if y != nil || err != nil {
			return y, err
		}
	}
	gate := prefix + "mlp.gate_proj"
	a, scale := quantizedInput(x, m.norms[gate+".norm"])
	if scale == 0 {
		return make([]float32, width), nil
	}
	pair, err := m.projectQuantized(gate, a, scale)
	if err != nil {
		return nil, err
	}
	return m.project(prefix+"mlp.down_proj", swiglu(pair))
}

func swiglu(pair []float32) []float32 {
	gate := pair[:len(pair)/2]
	for j, v := range gate {
		gate[j] = v * sigmoid(v) * pair[len(gate)+j]
	}
	return gate
}

func (m *model) recurrentAttention(layer int, a string, z []float32, st *[width]float32) ([]float32, error) {
	if m.recurrentStep != nil {
		out, err := m.recurrentStep(layer, z, st)
		if out != nil || err != nil {
			return out, err
		}
	}
	inputs, err := m.projectRecurrentInputs(a, [][]float32{z})
	if err != nil {
		return nil, err
	}
	return m.project(a+"o_proj", m.updateRecurrent(layer, a, st, inputs[0][0], inputs[1][0], inputs[2][0]))
}

func (m *model) updateRecurrent(layer int, a string, st *[width]float32, f, u, g []float32) []float32 {
	g = norm(g, m.norms[a+"g_norm"], 1e-6)
	for j := range g {
		lo := m.bounds[layer*width+j]
		forget := lo + (1-lo)*sigmoid(f[j])
		h := forget*st[j] + (1-forget)*u[j]*sigmoid(u[j])
		st[j] = h
		g[j] *= h * sigmoid(h)
	}
	return g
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
	if id < 0 || id >= vocabSize || m.emb == nil || len(m.emb) < (id+1)*width*2 {
		return nil, fmt.Errorf("invalid SAGA token id %d", id)
	}
	x := make([]float32, width)
	m.embed(id, x)
	loops := m.loops
	if loops < 1 {
		loops = 1
	}
	step := s.pos
	s.pos++
	// Preserve the exact original single-pass device path when no ELR
	// conditioning or in-loop hook is active. The mathematical graph is the
	// same 32 layers in order as input + one recurrent pass + output.
	if s.fused() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if resident {
			if err := m.tokenStep(x, nil); err != nil {
				return nil, err
			}
		} else if err := m.tokenStep(x, &s.state); err != nil {
			return nil, err
		}
		normInto(x, x, m.norms["model.norm"], 1e-6)
		return x, nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	state := &s.state
	event := LoopEvent{Step: step, Loops: loops, Token: id}
	s.initLoopState(loops)
	// Input block (layers 0..7) produces h_in, the per-token anchor.
	if err := s.runBlock(ctx, 0, loopRecurrentStart, x, state, nil, nil, event); err != nil {
		return nil, err
	}
	var anchor [width]float32
	hIn := anchor[:]
	copy(hIn, x)
	// Last-loop caching: all loop passes start from the same committed
	// recurrent state; only the final pass retains its writes.
	var backup *[loopRecurrentLayers][width]float32
	if loops > 1 && m.loopCache == loopCacheLast {
		backup = new([loopRecurrentLayers][width]float32)
		for i := range loopRecurrentLayers {
			backup[i] = state[loopRecurrentStart+i]
		}
	}
	// Shared recurrent block (layers 8..23), repeated once per loop. Each
	// pass receives loop conditioning c_i; passes after the first also add
	// back h_in. Unknown/untrained token consultation runs before each pass.
	var pass *elrPass
	var previous [width]float32
	for turn := 0; turn < loops; turn++ {
		event.Loop = turn
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var gate []float32
		if m.elr != nil {
			pass = &m.elr.passes[loops-1][turn]
			copy(previous[:], x)
			var err error
			gate, err = m.elr.begin(x, hIn, turn, pass)
			if err != nil {
				return nil, err
			}
		} else if turn > 0 {
			for j := range x {
				x[j] += hIn[j]
			}
		}
		if m.loopCond != nil {
			c := &m.loopCond.cond[loops-1][turn]
			for j := range x {
				x[j] += c[j]
			}
		}
		if s.loopHook != nil {
			event.Piece, event.Unknown, event.Untrained = m.tokenStatus(id)
			if event.Unknown || event.Untrained {
				if err := s.applyConsultation(ctx, event, x); err != nil {
					return nil, err
				}
			}
		}
		loopState := state
		if loops > 1 && m.loopCache == loopCacheLast {
			if turn > 0 {
				for i := range loopRecurrentLayers {
					state[loopRecurrentStart+i] = backup[i]
				}
			}
		} else if loops > 1 && m.loopCache == loopCachePerLoop {
			loopState = &s.loopStates[turn]
		}
		var recurrent *latentCache
		if s.loopLatent != nil {
			recurrent = &s.loopLatent[turn]
		} else if s.latents != nil && turn < loops-1 {
			scratch := s.latents[1].fork()
			recurrent = &scratch
		}
		if err := s.runBlock(ctx, loopRecurrentStart, loopRecurrentEnd, x, loopState, pass, recurrent, event); err != nil {
			return nil, err
		}
		if pass != nil {
			pass.finish(x, previous[:], gate, turn)
		}
	}
	// Output block (layers 24..31) reads the final loop residual.
	if err := s.runBlock(ctx, loopOutputStart, layers, x, state, pass, nil, event); err != nil {
		return nil, err
	}
	normInto(x, x, m.norms["model.norm"], 1e-6)
	return x, nil
}

func (s *sequence) initLoopState(loops int) {
	if s.m.hybrid != nil && s.latents == nil {
		s.latents = new([hybridGroups]latentCache)
		if loops > 1 && s.m.loopCache == loopCachePerLoop {
			s.loopLatent = new([maxLoops]latentCache)
		}
	}
	if loops > 1 && s.m.loopCache == loopCachePerLoop && s.loopStates == nil {
		s.loopStates = new([maxLoops][layers][width]float32)
	}
}

func (s *sequence) applyConsultation(ctx context.Context, event LoopEvent, x []float32) error {
	d, err := s.loopHook(ctx, event)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.m.applyLoopDecision(x, d)
}

func (m *model) tokenStatus(id int) (piece string, unknown, untrained bool) {
	if id < 0 || id >= vocabSize || m.tok == nil || id >= len(m.tok.pieces) || m.tok.pieces[id] == "" {
		return "", true, false
	}
	piece = m.tok.pieces[id]
	if id == 0 {
		return piece, true, false
	}
	if id == 1 || id == 2 {
		return piece, false, false
	}
	if id <= 258 {
		return piece, false, true
	}
	if m.untrainedToken != nil && m.untrainedToken(id) {
		return piece, false, true
	}
	return piece, false, false
}

const (
	maxLoopKnowledgeBytes  = 512
	maxLoopKnowledgeTokens = 64
	maxLoopKnowledgeWeight = 8
	maxLoopDeltaNorm       = 32
)

func finite(v float32) bool { return !math.IsNaN(float64(v)) && !math.IsInf(float64(v), 0) }

func (m *model) knowledgeEmbedding(text string) ([]float32, error) {
	if text == "" || len(text) > maxLoopKnowledgeBytes || m.tok == nil || m.emb == nil {
		return nil, fmt.Errorf("invalid SAGA loop knowledge")
	}
	ids, err := m.tok.encode(text)
	if err != nil || len(ids) < 1 || ids[0] != 1 || len(ids)-1 > maxLoopKnowledgeTokens {
		return nil, fmt.Errorf("invalid SAGA loop knowledge")
	}
	if len(ids) == 1 {
		return nil, fmt.Errorf("empty SAGA loop knowledge")
	}
	out := make([]float32, width)
	for _, id := range ids[1:] {
		if id < 0 || id >= vocabSize || m.emb == nil || len(m.emb) < (id+1)*width*2 {
			return nil, fmt.Errorf("invalid SAGA loop knowledge token")
		}
		for j := range out {
			out[j] += math.Float32frombits(uint32(le.Uint16(m.emb[(id*width+j)*2:])) << 16)
		}
	}
	scale := 1 / float32(len(ids)-1)
	for j := range out {
		out[j] *= scale
		if !finite(out[j]) {
			return nil, fmt.Errorf("nonfinite SAGA loop knowledge")
		}
	}
	return out, nil
}

func (m *model) applyLoopDecision(x []float32, d LoopDecision) error {
	if len(x) != width {
		return fmt.Errorf("invalid SAGA residual width")
	}
	if d.Knowledge == "" {
		if d.Weight != 0 {
			return fmt.Errorf("SAGA loop weight without knowledge")
		}
	} else {
		weight := d.Weight
		if weight == 0 {
			weight = 1
		}
		if !finite(weight) || math.Abs(float64(weight)) > maxLoopKnowledgeWeight {
			return fmt.Errorf("invalid SAGA loop knowledge weight")
		}
		vec, err := m.knowledgeEmbedding(d.Knowledge)
		if err != nil {
			return err
		}
		for j := range x {
			x[j] += weight * vec[j]
			if !finite(x[j]) {
				return fmt.Errorf("nonfinite SAGA loop knowledge injection")
			}
		}
	}
	if d.Delta != nil {
		if len(d.Delta) != width {
			return fmt.Errorf("invalid SAGA loop delta width")
		}
		var sq float64
		for _, v := range d.Delta {
			if !finite(v) {
				return fmt.Errorf("nonfinite SAGA loop delta")
			}
			sq += float64(v) * float64(v)
		}
		if math.IsNaN(sq) || math.IsInf(sq, 0) || math.Sqrt(sq) > maxLoopDeltaNorm {
			return fmt.Errorf("oversized SAGA loop delta")
		}
		for j := range x {
			x[j] += d.Delta[j]
			if !finite(x[j]) {
				return fmt.Errorf("nonfinite SAGA loop residual")
			}
		}
	}
	return nil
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
	m := s.m
	ids = m.withPublicPrefix(ids)
	if len(ids)+budget > contextSize {
		return nil, fmt.Errorf("SAGA context exceeded: %d + %d", len(ids), budget)
	}
	n := len(m.headerIDs)
	// Per-loop caching owns multiple state banks; skip the single-state
	// header optimization rather than risk sharing them across sequences.
	match := s.loopHook == nil && n > 0 && len(ids) > n && slices.Equal(ids[:n], m.headerIDs)
	if match && m.hybrid != nil && n > latentWindow {
		return s.prefillWithReplay(ctx, ids, n, stream)
	}
	cache := match && m.hybrid == nil && !(m.loopCache == loopCachePerLoop && m.loops > 1)
	if cache && m.headerState != nil {
		s.state = *m.headerState
		s.pos = n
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

func (m *model) withPublicPrefix(ids []int) []int {
	if len(m.publicPrefix) == 0 || len(ids) == 0 || ids[0] != 1 {
		return ids
	}
	full := make([]int, 0, len(m.publicPrefix)+len(ids)-1)
	full = append(full, m.publicPrefix...)
	return append(full, ids[1:]...)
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
		if n >= 2 && s.canBatchLoops() {
			n = min(n, 4)
			batch, err := s.stepBatch(ctx, ids[pos:pos+n])
			if err != nil {
				return nil, err
			}
			if visit != nil {
				for i, value := range batch {
					visit(pos+i, value)
				}
			}
			x = batch[n-1]
			pos += n
			continue
		}
		if n < 2 || !s.fused() {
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
		s.pos += n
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
