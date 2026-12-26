package saga

import "fmt"

type batchProjector interface {
	MultiplyFixedBatch(name string, input []float32, cols, rows int) ([]float32, error)
}

type recurrentProjector interface {
	MultiplyRecurrentInputs([3]string, []float32, int) ([]float32, error)
}

func recurrentInputNames(prefix string) [3]string {
	return [3]string{prefix + "f_proj", prefix + "i_proj", prefix + "g_proj"}
}

// The three recurrent inputs are independent. Backends with grouped
// dispatch can upload their separately quantized inputs and issue all
// three projections before synchronizing with the host.
func (m *model) projectRecurrentInputs(prefix string, xs [][]float32) ([3][][]float32, error) {
	names := recurrentInputNames(prefix)
	var result [3][][]float32
	if backend, ok := m.backend.(recurrentProjector); ok {
		count := len(xs)
		input := make([]float32, len(names)*count*width)
		scales := make([]float32, len(names)*count)
		norms := [3][]float32{m.norms[names[0]+".norm"], m.norms[names[1]+".norm"], m.norms[names[2]+".norm"]}
		for t, x := range xs {
			denominator := projectionDenominator(x)
			for i, weights := range norms {
				row := i*count + t
				scales[row] = quantizeInputInto(input[row*width:(row+1)*width], x, weights, denominator)
			}
		}
		y, err := backend.MultiplyRecurrentInputs(names, input, count)
		if err != nil {
			return result, err
		}
		for i := range result {
			result[i] = make([][]float32, count)
			for t := range xs {
				row := i*count + t
				out := y[row*width : (row+1)*width : (row+1)*width]
				for j := range out {
					out[j] *= scales[row]
				}
				result[i][t] = out
			}
		}
		return result, nil
	}
	for i, name := range names {
		out, err := m.projectBatch(name, xs)
		if err != nil {
			return result, err
		}
		result[i] = out
	}
	return result, nil
}

func (m *model) projectBatch(name string, xs [][]float32) ([][]float32, error) {
	b, ok := m.backend.(batchProjector)
	if !ok || len(xs) == 1 {
		out := make([][]float32, len(xs))
		for i, x := range xs {
			y, err := m.project(name, x)
			if err != nil {
				return nil, err
			}
			out[i] = y
		}
		return out, nil
	}
	cols, rows := len(xs[0]), m.rows[name]
	input := make([]float32, cols*len(xs))
	scales := make([]float32, len(xs))
	weights := m.norms[name+".norm"]
	for i, x := range xs {
		scales[i] = quantizeInputInto(input[i*cols:(i+1)*cols], x, weights, projectionDenominator(x))
	}
	y, err := b.MultiplyFixedBatch(name, input, cols, rows)
	if err != nil {
		return nil, err
	}
	out := make([][]float32, len(xs))
	for i := range out {
		out[i] = y[i*rows : (i+1)*rows : (i+1)*rows]
		for j := range out[i] {
			out[i][j] *= scales[i]
		}
	}
	return out, nil
}

// runLayerBatch advances a non-hybrid layer over known suffix tokens. The
// projections are independent across tokens; the recurrent update runs in
// token order between the input and output projections.
func (m *model) runLayerBatch(layer int, xs [][]float32, state *[layers][width]float32, pass *elrPass) error {
	b := fmt.Sprintf("model.layers.%d.", layer)
	a := b + "attn."
	var attn, mlp *elrFiLM
	if pass != nil {
		film := &pass.layers[layer-loopInputLayers]
		attn, mlp = &film[0], &film[1]
	}
	z := make([][]float32, len(xs))
	for i, x := range xs {
		z[i] = norm(x, m.norms[b+"attn_norm"], 1e-6)
		attn.input(z[i])
	}
	projections, err := m.projectRecurrentInputs(a, z)
	if err != nil {
		return err
	}
	f, u, g := projections[0], projections[1], projections[2]
	for i := range g {
		g[i] = m.updateRecurrent(layer, a, &state[layer], f[i], u[i], g[i])
	}
	y, err := m.projectBatch(a+"o_proj", g)
	if err != nil {
		return err
	}
	for i, x := range xs {
		attn.add(x, y[i])
		z[i] = norm(x, m.norms[b+"mlp_norm"], 1e-6)
		mlp.input(z[i])
	}
	gates, err := m.projectBatch(b+"mlp.gate_proj", z)
	if err != nil {
		return err
	}
	for i, gate := range gates {
		gates[i] = swiglu(gate)
	}
	y, err = m.projectBatch(b+"mlp.down_proj", gates)
	if err != nil {
		return err
	}
	for i, x := range xs {
		mlp.add(x, y[i])
	}
	return nil
}
