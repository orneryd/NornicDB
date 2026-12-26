//go:build !cgovulkan

package vulkan

import "fmt"

const (
	exactPackedRecurrent = 3 * sagaDim / 4
	exactRecurrentState  = exactPackedRecurrent + 3
	exactStateReadback   = sagaDim + 2
	exactStateOffset     = 24064
)

// PrepareSAGARecurrent records the recurrent attention stage using the exact
// arithmetic pipeline initialized by PrepareSAGAMLP.
func (t *Ternary) PrepareSAGARecurrent() error {
	d := t.context.device
	g := t.token
	if g == nil || g.exactQuant == nil || g.recurrentCmd[0] != 0 ||
		len(t.input) < 2*sagaDim || len(t.output) < exactStateReadback+sagaDim {
		return fmt.Errorf("invalid Vulkan SAGA recurrent buffers")
	}
	// All offsets are float32 slots in the existing graph layout.
	const pair, quantInput, quantScale = 10240, 26624, 33536
	activationOffsets := [...]uint32{quantInput, pair, pair + sagaDim}
	scaleOffsets := [...]uint32{quantScale, pair + 2*sagaDim + 2, pair + 2*sagaDim + 4}
	var uploads [7]bufferCopy
	for i := range activationOffsets {
		uploads[2*i] = bufferCopy{SrcOffset: VkDeviceSize(i * sagaDim), DstOffset: VkDeviceSize(4 * activationOffsets[i]), Size: sagaDim}
		uploads[2*i+1] = bufferCopy{SrcOffset: VkDeviceSize(4 * (exactPackedRecurrent + i)), DstOffset: VkDeviceSize(4 * scaleOffsets[i]), Size: 4}
	}
	uploads[6] = bufferCopy{SrcOffset: exactRecurrentState * 4, DstOffset: exactStateOffset * 4, Size: sagaDim * 4}
	raw := [...]bufferCopy{
		{DstOffset: exactRawInput * 4, Size: sagaDim * 4},
		{SrcOffset: sagaDim * 4, DstOffset: exactStateOffset * 4, Size: sagaDim * 4},
	}
	readback := [...]bufferCopy{
		{Size: exactStateReadback * 4},
		{SrcOffset: exactStateOffset * 4, DstOffset: exactStateReadback * 4, Size: sagaDim * 4},
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for layer := range g.recurrentCmd {
		record := func(r exactLayerRecording, outputQuant uint32) {
			t.recordExactRecurrent(r, exactAdvanceState, outputQuant)
			r.readback(g.scratch, t.y, readback[:])
		}
		if err := d.recordExactLayer(&g.recurrentCmd[layer], layer, func(r exactLayerRecording) {
			r.upload(t.x, g.scratch, uploads[:])
			record(r, exactQuantizeRecurrent)
		}); err != nil {
			return err
		}
		if err := d.recordExactLayer(&g.recurrentInputCmd[layer], layer, func(r exactLayerRecording) {
			r.upload(t.x, g.scratch, raw[:])
			r.dispatch(g.exactQuant, g.exactNorms, exactPrepareRecurrentInput, 3)
			r.barrier()
			record(r, exactQuantizeRecurrentFromRaw)
		}); err != nil {
			return err
		}
	}
	return nil
}

func (t *Ternary) recordExactRecurrent(r exactLayerRecording, advance, outputQuant uint32) {
	g := t.token
	groups := sagaGroups(sagaDim, t.context.device.sagaSubgroup)
	for op := range 3 {
		r.dispatch(g.project, g.exactProjection[r.layer][op], uint32(exactProjectRecurrentInputs+op), groups)
	}
	r.barrier()
	r.dispatch(g.exactQuant, g.exactNorms, exactNormalizeGate, 1)
	r.barrier()
	r.dispatch(g.exactQuant, g.exactNorms, advance, sagaDim/128)
	r.barrier()
	r.dispatch(g.exactQuant, g.exactNorms, outputQuant, 1)
	r.barrier()
	r.dispatch(g.project, g.exactProjection[r.layer][3], exactProjectRecurrentOutput, groups)
}

// SAGARecurrentInput quantizes the three recurrent inputs on the device.
// Like SAGARecurrent, it leaves state unchanged when readback requests fallback.
func (t *Ternary) SAGARecurrentInput(layer int, x, state []float32) ([]float32, error) {
	g := t.token
	if len(x) != sagaDim || len(state) != sagaDim || layer < 0 || layer >= sagaLayers || g == nil || g.recurrentInputCmd[layer] == 0 {
		return nil, fmt.Errorf("invalid Vulkan SAGA recurrent input")
	}
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	copy(t.input, x)
	copy(t.input[sagaDim:], state)
	return t.submitExactRecurrent(g.recurrentInputCmd[layer], state)
}

// SAGARecurrent commits state only when every stage selected a definite
// float32 result. A nil output leaves the caller free to run the reference.
func (t *Ternary) SAGARecurrent(layer int, x []float32, scales [3]float32, state []float32) ([]float32, error) {
	g := t.token
	if len(x) != 3*sagaDim || len(state) != sagaDim || layer < 0 || layer >= sagaLayers || g == nil || g.recurrentCmd[layer] == 0 {
		return nil, fmt.Errorf("invalid Vulkan SAGA recurrent input")
	}
	for _, scale := range scales {
		if !exactScaleSupported(scale) {
			return nil, nil
		}
	}
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	packSAGAInput(t.input[:exactPackedRecurrent], x)
	copy(t.input[exactPackedRecurrent:], scales[:])
	copy(t.input[exactRecurrentState:], state)
	return t.submitExactRecurrent(g.recurrentCmd[layer], state)
}

func (t *Ternary) submitExactRecurrent(cmd VkCommandBuffer, state []float32) ([]float32, error) {
	if err := t.submit([]VkCommandBuffer{cmd}); err != nil {
		return nil, err
	}
	out := t.exactLayerOutput()
	if out != nil {
		copy(state, t.output[exactStateReadback:exactStateReadback+sagaDim])
	}
	return out, nil
}
