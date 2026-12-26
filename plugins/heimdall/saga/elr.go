package saga

import (
	"errors"
	"math"
	"runtime"
	"sync"
)

const (
	elrMagic           = "SAGAELR\x01"
	elrFeatures        = 32
	elrHidden          = 32
	elrRank            = 16
	elrLayers          = layers - loopInputLayers
	elrConditionParams = elrHidden*(elrFeatures+1) + elrHidden*(elrHidden+1)
	elrGateEnd         = elrConditionParams + width*(width+2)
	elrEntryEnd        = elrGateEnd + 4*width*elrHidden
	elrFiLMHeads       = (3*width + elrRank) * elrHidden
	elrFiLMParams      = elrFiLMHeads + 2*width*elrRank
	elrSize            = elrEntryEnd + 2*elrLayers*elrFiLMParams
)

type elrProjection struct {
	down, up []float32
	apply    func(z, gate, down, up []float32)
}

type elrFiLM struct {
	scale, shift, residual, gate []float32
	*elrProjection
}

type elrPass struct {
	entryScale, entryShift, anchor, exit []float32
	layers                               [elrLayers][2]elrFiLM
}

type elasticRecurrence struct {
	beta, bias, rate []float32
	betaMul          func([]float32, []float32, []float32) error
	passes           [maxLoops][maxLoops]elrPass
}

func loadELR(path string) (*elasticRecurrence, error) {
	params, err := readELRParams(path)
	if err != nil {
		return nil, err
	}
	return prepareELR(params), nil
}

func readELRParams(path string) ([]float32, error) {
	data, err := readExpert(path, len(elrMagic)+4*elrSize)
	if err != nil {
		return nil, err
	}
	if string(data[:len(elrMagic)]) != elrMagic {
		return nil, errors.New("invalid SAGA ELR weights")
	}
	params := floats(data[len(elrMagic):])
	for _, value := range params {
		if !finite(value) {
			return nil, errors.New("nonfinite SAGA ELR weights")
		}
	}
	return params, nil
}

func prepareELR(params []float32) *elasticRecurrence {
	take := func(n int) []float32 {
		values := params[:n:n]
		params = params[n:]
		return values
	}
	in, inBias := take(elrHidden*elrFeatures), take(elrHidden)
	out, outBias := take(elrHidden*elrHidden), take(elrHidden)
	elr := &elasticRecurrence{beta: take(width * width), bias: take(width), rate: make([]float32, width)}
	for i, value := range take(width) {
		r := float64(value)
		elr.rate[i] = float32(max(r, 0) + math.Log1p(math.Exp(-math.Abs(r))))
	}
	entryScale, entryShift, anchor, exit := take(width*elrHidden), take(width*elrHidden), take(width*elrHidden), take(width*elrHidden)
	var layerHeads [elrLayers][2]elrFiLM
	for i := range layerHeads {
		for j := range layerHeads[i] {
			layerHeads[i][j] = elrFiLM{
				scale: take(width * elrHidden), shift: take(width * elrHidden),
				residual: take(width * elrHidden), gate: take(elrRank * elrHidden),
				elrProjection: &elrProjection{down: take(elrRank * width), up: take(width * elrRank)},
			}
		}
	}
	for b := 1; b <= maxLoops; b++ {
		for t := 1; t <= b; t++ {
			features := loopFeatures(t, b)
			h := elrLinear(in, features[:])
			for i := range h {
				h[i] += inBias[i]
				h[i] *= sigmoid(h[i])
			}
			condition := elrLinear(out, h)
			for i := range condition {
				condition[i] += outBias[i]
			}
			pass := &elr.passes[b-1][t-1]
			pass.entryScale = elrLinear(entryScale, condition)
			pass.entryShift = elrLinear(entryShift, condition)
			pass.anchor = elrLinear(anchor, condition)
			pass.exit = elrLinear(exit, condition)
			for i := range layerHeads {
				// The output block always uses progress 1; only its final
				// pass entry is consumed.
				if i >= loopRecurrentLayers && t != b {
					break
				}
				for j, head := range layerHeads[i] {
					pass.layers[i][j] = elrFiLM{
						scale: elrLinear(head.scale, condition), shift: elrLinear(head.shift, condition),
						residual: elrLinear(head.residual, condition), gate: elrLinear(head.gate, condition),
						elrProjection: head.elrProjection,
					}
				}
			}
		}
	}
	return elr
}

func loopFeatures(turn, budget int) [elrFeatures]float32 {
	var result [elrFeatures]float32
	for part, ratio := range [2]float64{float64(turn) / float64(budget), float64(budget) / maxLoops} {
		for i := range elrFeatures / 4 {
			angle := ratio * math.Exp2(float64(i)) * math.Pi
			sin, cos := math.Sincos(angle)
			base := part*(elrFeatures/2) + 2*i
			result[base], result[base+1] = float32(sin), float32(cos)
		}
	}
	return result
}

func elrLinear(weights, x []float32) []float32 {
	y := make([]float32, len(weights)/len(x))
	elrLinearInto(y, weights, x)
	return y
}

func elrLinearInto(y, weights, x []float32) {
	for i := range y {
		y[i] = elrDot(y[i], weights[i*len(x):(i+1)*len(x)], x)
	}
}

func elrDot(sum float32, weights, x []float32) float32 {
	x = x[:len(weights):len(weights)]
	for j, value := range weights {
		sum += value * x[j]
	}
	return sum
}

// The dense beta gate has independent rows. Keep the summation order within
// each row while distributing the work; the small FiLM matrices stay serial.
func (e *elasticRecurrence) betaGate(x []float32) ([]float32, error) {
	y := make([]float32, width)
	if e.betaMul != nil {
		return y, e.betaMul(y, e.beta, x)
	}
	elrParallelRows(y, e.beta, x, elrLinearInto)
	return y, nil
}

func elrParallelRows(y, weights, x []float32, multiply func([]float32, []float32, []float32)) {
	workers := min(runtime.GOMAXPROCS(0), 4, len(y))
	rows, cols := len(y), len(x)
	var wg sync.WaitGroup
	for worker := range workers - 1 {
		start, end := worker*rows/workers, (worker+1)*rows/workers
		wg.Go(func() { multiply(y[start:end], weights[start*cols:end*cols], x) })
	}
	start := (workers - 1) * rows / workers
	multiply(y[start:], weights[start*cols:], x)
	wg.Wait()
}

func (f *elrFiLM) input(z []float32) {
	if f == nil {
		return
	}
	for i := range z {
		z[i] = (1+f.scale[i])*z[i] + f.shift[i]
	}
	if f.apply != nil {
		f.apply(z, f.gate, f.down, f.up)
		return
	}
	var low [elrRank]float32
	elrLinearInto(low[:], f.down, z)
	for i := range low {
		low[i] *= f.gate[i]
	}
	for i := range z {
		start := i * elrRank
		row := (*[elrRank]float32)(f.up[start : start+elrRank])
		// Add the residual only after accumulating the projection from zero.
		z[i] += elrDot(0, row[:], low[:])
	}
}

func (f *elrFiLM) add(x, y []float32) {
	for i := range x {
		if f != nil {
			y[i] *= 1 + f.residual[i]
		}
		x[i] += y[i]
	}
}

func (e *elasticRecurrence) begin(x, anchor []float32, turn int, pass *elrPass) ([]float32, error) {
	for i := range x {
		x[i] += anchor[i]
	}
	gate, err := e.betaGate(x)
	if err != nil {
		return nil, err
	}
	for i := range gate {
		gate[i] = sigmoid(gate[i]+e.bias[i]) * e.rate[i]
	}
	if turn > 0 {
		rms := float32(math.Sqrt(magnitude(x)/float64(len(x)) + 1e-6))
		for i := range x {
			x[i] = (1+pass.entryScale[i])*x[i]/rms + pass.entryShift[i] + pass.anchor[i]*anchor[i]
		}
	}
	return gate, nil
}

func (p *elrPass) finish(x, previous, gate []float32, turn int) {
	for i := range x {
		factor := p.exit[i]
		if turn == 0 {
			factor++
		}
		x[i] = previous[i] + factor*gate[i]*(x[i]-previous[i])
	}
}
