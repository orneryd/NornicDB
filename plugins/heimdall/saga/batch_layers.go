package saga

import "fmt"

type batchProjector interface {
	MultiplyFixedBatch(name string, input []float32, cols, rows int) ([]float32, error)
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
	for i, x := range xs {
		a, scale := quantizedInput(x, m.norms[name+".norm"])
		copy(input[i*cols:], a)
		scales[i] = scale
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
	f, err := m.projectBatch(a+"f_proj", z)
	if err != nil {
		return err
	}
	u, err := m.projectBatch(a+"i_proj", z)
	if err != nil {
		return err
	}
	g, err := m.projectBatch(a+"g_proj", z)
	if err != nil {
		return err
	}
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
