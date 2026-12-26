//go:build amd64 && !nosimd && !cgovulkan

package saga

import cpufeatures "golang.org/x/sys/cpu"

const filmLanes = 8

func prepareOrderedFiLM(e *elasticRecurrence) {
	if !cpufeatures.X86.HasAVX {
		return
	}
	scratch := make([]float32, width*elrRank)
	// These projections are shared by all budget/pass pairs. The one-loop
	// pass references every layer, including the output block.
	for _, layer := range e.passes[0][0].layers {
		for _, film := range layer {
			p := film.elrProjection
			packFiLMRows(scratch, p.down, width)
			packFiLMRows(scratch, p.up, elrRank)
			p.apply = applyOrderedFiLM
		}
	}
}

// Pack eight adjacent output rows together, in input order. The model uses
// the same number of bytes and each lane retains the scalar reduction order.
func packFiLMRows(scratch, weights []float32, cols int) {
	for block := range len(weights) / (filmLanes * cols) {
		base := block * filmLanes * cols
		for j := range cols {
			for lane := range filmLanes {
				scratch[base+j*filmLanes+lane] = weights[base+lane*cols+j]
			}
		}
	}
	copy(weights, scratch[:len(weights)])
}

func applyOrderedFiLM(z, gate, down, up []float32) {
	var low [elrRank]float32
	orderedFiLMProject(&low[0], &down[0], &z[0], elrRank/filmLanes, width, false)
	for i := range low {
		low[i] *= gate[i]
	}
	orderedFiLMProject(&z[0], &up[0], &low[0], width/filmLanes, elrRank, true)
}

//go:noescape
func orderedFiLMProject(out, weights, input *float32, blocks, cols int, add bool)
