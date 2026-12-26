//go:build !cgovulkan

package saga

import (
	"fmt"
	"slices"
	"unsafe"

	"github.com/orneryd/nornicdb/pkg/gpu/vulkan"
	"github.com/orneryd/nornicdb/pkg/simd"
)

type gpu struct {
	*vulkan.Ternary
	device *vulkan.Device
}

func (g *gpu) Release() { g.Ternary.Release(); g.device.Release() }

func (g *gpu) Multiply(key string, x []float32, rows int) ([]float32, error) {
	return g.Ternary.MultiplyFixed(key, x, rows)
}

func (g *gpu) Upload(key string, data []byte) error {
	if key == "lm_head" {
		return g.Ternary.UploadSAGAHead(key, data)
	}
	return g.UploadSAGA(key, data)
}

func (g *gpu) prepareToken(m *model) error {
	var names [layers][6]string
	var norms []float32
	for i := range layers {
		data, err := m.layerData(i)
		if err != nil {
			return err
		}
		norms = append(norms, data...)
		for j, key := range []string{"attn.f_proj", "attn.i_proj", "attn.g_proj", "attn.o_proj", "mlp.gate_proj", "mlp.down_proj"} {
			names[i][j] = fmt.Sprintf("model.layers.%d.%s", i, key)
		}
	}
	if err := g.PrepareSAGA(norms, names); err != nil {
		return err
	}
	if err := g.PrepareSAGAHead(m.heads.ids, m.heads.residual.weights); err != nil {
		return err
	}
	headInput := make([]float32, headInputStride)
	m.transientHead = func(x []float32) ([]float32, error) {
		m.packHeadInput(headInput, x)
		return g.SAGALogitsView(headInput)
	}
	m.outputHead = func(x []float32) ([]float32, error) {
		out, err := m.transientHead(x)
		return slices.Clone(out), err
	}
	m.batchHead = func(xs [][]float32) ([][]float32, error) {
		input := make([]float32, len(xs)*headInputStride)
		for i, x := range xs {
			m.packHeadInput(input[i*headInputStride:(i+1)*headInputStride], x)
		}
		out, err := g.SAGALogitsBatch(input)
		if err != nil {
			return nil, err
		}
		return logitRows(out, len(xs)), nil
	}
	m.promptBatch = vulkan.SAGAMaxBatch
	m.tokenStep = func(x []float32, state *[layers][width]float32) error {
		if state == nil {
			return g.SAGAStep(x, nil)
		}
		return g.SAGAStep(x, unsafe.Slice(&state[0][0], layers*width))
	}
	return nil
}

func (g *gpu) prepareELR(m *model, betaFP16 bool) error {
	m.layerInput = make([]float32, width)
	enabled, err := g.PrepareSAGAMLP()
	if err != nil {
		return err
	}
	if enabled {
		if err := g.PrepareSAGARecurrent(); err != nil {
			return err
		}
		m.sharedMLPStep = g.SAGASharedMLPInput
		m.recurrentStep = func(layer int, input []float32, state *[width]float32) ([]float32, error) {
			return g.SAGARecurrentInput(layer, input, state[:])
		}
		if err := g.prepareOrdinary(m); err != nil {
			return err
		}
	}
	prepareOrderedFiLM(m.elr)
	hostSIMD := simd.Info()
	if enabled && hostSIMD.Implementation == simd.ImplAVX2 {
		prepareBeta := g.PrepareSAGABeta
		if betaFP16 {
			prepareBeta = g.PrepareSAGABetaFP16
		}
		resident, err := prepareBeta(m.elr.beta)
		if err != nil {
			return err
		}
		if resident {
			m.elr.betaMul = func(y, _, x []float32) error { return g.SAGABeta(y, x) }
			return nil
		}
	}
	if betaFP16 {
		return fmt.Errorf("SAGA VulkanBetaFP16 requires ordered Vulkan beta support and device-local storage")
	}
	if hostSIMD.Accelerated {
		m.elr.betaMul = func(y, weights, x []float32) error {
			elrParallelRows(y, weights, x, func(out, w, input []float32) {
				cols := len(input)
				for i := range out {
					out[i] = simd.DotProduct(w[i*cols:(i+1)*cols], input)
				}
			})
			return nil
		}
	}
	return nil
}

func (g *gpu) prepareOrdinary(m *model) error {
	weights := make([]float32, 0, elrLayers*4*width*elrRank)
	for _, layer := range m.elr.passes[0][0].layers {
		for _, film := range layer {
			for col := range width {
				for row := range elrRank {
					weights = append(weights, film.down[row*width+col])
				}
			}
			weights = append(weights, film.up...)
		}
	}
	const conditionSize = 3*width + elrRank
	banks := map[*elrPass]int{nil: -1}
	spans := []vulkan.SAGAOrdinarySpan{{Start: 0, End: m.ordinaryBlockEnd(0, loopRecurrentStart), Bank: -1}}
	for _, budget := range []int{1, m.loops} {
		for turn := range budget {
			pass := &m.elr.passes[budget-1][turn]
			if _, exists := banks[pass]; exists {
				continue
			}
			bank := len(banks) - 1
			banks[pass] = bank
			spans = append(spans, vulkan.SAGAOrdinarySpan{
				Start: loopRecurrentStart, End: m.ordinaryBlockEnd(loopRecurrentStart, loopRecurrentEnd), Bank: bank,
			})
			if turn+1 == budget {
				spans = append(spans, vulkan.SAGAOrdinarySpan{
					Start: loopOutputStart, End: m.ordinaryBlockEnd(loopOutputStart, layers), Bank: bank,
				})
			}
			condition := make([]float32, elrLayers*2*conditionSize)
			for i := range pass.layers {
				layer := &pass.layers[i]
				if layer[0].scale == nil {
					continue
				}
				for j, film := range layer {
					start := (2*i + j) * conditionSize
					row := condition[start : start+conditionSize]
					for k := range width {
						row[k], row[2*width+k] = 1+film.scale[k], 1+film.residual[k]
					}
					copy(row[width:2*width], film.shift)
					copy(row[3*width:], film.gate)
				}
			}
			weights = append(weights, condition...)
		}
	}
	if err := g.PrepareSAGAOrdinary(weights, spans); err != nil {
		return err
	}
	m.ordinaryBlockStep = func(start, end int, x []float32, state *[layers][width]float32, pass *elrPass) (bool, error) {
		bank, exists := banks[pass]
		if !exists {
			return false, nil
		}
		span := vulkan.SAGAOrdinarySpan{Start: start, End: end, Bank: bank}
		return g.SAGAOrdinary(span, x, unsafe.Slice(&state[start][0], (end-start)*width))
	}
	return nil
}

func openGPU(index int) (projector, error) {
	d, err := vulkan.NewDevice(index)
	if err != nil {
		return nil, err
	}
	t, err := d.NewTernary(4*3*width, 4*vocabSize)
	if err != nil {
		d.Release()
		return nil, err
	}
	return &gpu{t, d}, nil
}
