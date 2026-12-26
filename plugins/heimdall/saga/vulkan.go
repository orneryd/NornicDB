//go:build !cgovulkan

package saga

import (
	"fmt"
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
	m.outputHead = func(x []float32) ([]float32, error) {
		a, scale := quantizedInput(x, m.norms["lm_head.norm"])
		z, d := m.heads.residual.centered(x)
		return g.SAGALogits(a, z, scale, m.heads.scale/d)
	}
	m.batchHead = func(xs [][]float32) ([][]float32, error) {
		const stride = 2*width + 2
		input := make([]float32, len(xs)*stride)
		for i, x := range xs {
			a, scale := quantizedInput(x, m.norms["lm_head.norm"])
			z, d := m.heads.residual.centered(x)
			row := input[i*stride : (i+1)*stride]
			copy(row, a)
			copy(row[width:], z)
			row[2*width], row[2*width+1] = scale, m.heads.scale/d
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

func (g *gpu) prepareELR(m *model) error {
	enabled, err := g.PrepareSAGAMLP()
	if err != nil {
		return err
	}
	if enabled {
		if err := g.PrepareSAGARecurrent(); err != nil {
			return err
		}
		m.sharedMLPStep = g.SAGASharedMLP
		m.recurrentStep = func(layer int, input []float32, scales [3]float32, state *[width]float32) ([]float32, error) {
			return g.SAGARecurrent(layer, input, scales, state[:])
		}
	}
	prepareOrderedFiLM(m.elr)
	hostSIMD := simd.Info()
	if enabled && hostSIMD.Implementation == simd.ImplAVX2 {
		resident, err := g.PrepareSAGABeta(m.elr.beta)
		if err != nil {
			return err
		}
		if resident {
			m.elr.betaMul = func(y, _, x []float32) error { return g.SAGABeta(y, x) }
			return nil
		}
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
