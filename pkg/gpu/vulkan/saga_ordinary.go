//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"fmt"
	"unsafe"
)

//go:generate glslangValidator --target-env vulkan1.1 -V shaders/saga_ordinary.comp -o shaders/saga_ordinary.spv
//go:embed shaders/saga_ordinary.spv
var sagaOrdinary []byte

const (
	sagaFilmKey       = "saga_exact_film"
	sagaFilmRank      = 16
	sagaFilmStart     = 8
	sagaFilmLayers    = sagaLayers - sagaFilmStart
	sagaFilmWeights   = sagaFilmLayers * 4 * sagaFilmRank * sagaDim
	sagaConditionBank = sagaFilmLayers * 2 * (3*sagaDim + sagaFilmRank)
	sagaResidual      = sagaStride
	sagaSpanState     = 2 * sagaStride
	ordinaryFilmDown  = 1 << 31
	ordinaryFilmUp    = 1 << 30
)

// SAGAOrdinarySpan identifies consecutive non-hybrid layers using one set
// of FiLM conditions. Bank -1 denotes an unconditioned span.
type SAGAOrdinarySpan struct {
	Start, End, Bank int
}

// PrepareSAGAOrdinary records spans that do not need host-side latent
// attention, expert routing or consultation. Data begins with the shared
// FiLM weights, followed by one condition bank per pass.
func (t *Ternary) PrepareSAGAOrdinary(data []float32, spans []SAGAOrdinarySpan) error {
	g := t.token
	d := t.context.device
	if g == nil || g.exactQuant == nil || g.ordinary != nil ||
		len(data) < sagaFilmWeights || (len(data)-sagaFilmWeights)%sagaConditionBank != 0 {
		return fmt.Errorf("invalid Vulkan SAGA ordinary layer buffers")
	}
	banks := (len(data) - sagaFilmWeights) / sagaConditionBank
	for _, span := range spans {
		if span.Start < 0 || span.Start >= span.End || span.End > sagaLayers ||
			span.Bank < -1 || span.Bank >= banks || (span.Bank >= 0 && span.Start < sagaFilmStart) {
			return fmt.Errorf("invalid Vulkan SAGA span: %+v", span)
		}
	}
	if err := t.uploadWords(sagaFilmKey, unsafe.Slice((*byte)(unsafe.Pointer(&data[0])), 4*len(data))); err != nil {
		return err
	}
	p, err := d.createPipeline(sagaOrdinary, 3, 8)
	if err != nil {
		return err
	}
	g.ordinary = p
	if g.ordinaryIO, err = d.newReadback((sagaLayers+1)*sagaDim + 1); err != nil {
		return err
	}
	if g.ordinaryMapped, err = d.mapSAGAScratch(g.ordinaryIO); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	set, err := d.sagaDescriptors(p, g.scratch, g.norms, t.weights[sagaFilmKey])
	if err != nil {
		return err
	}
	g.ordinaryCmd = make(map[SAGAOrdinarySpan]VkCommandBuffer, len(spans))
	for _, span := range spans {
		if g.ordinaryCmd[span] != 0 {
			continue
		}
		toDevice := [...]bufferCopy{
			{DstOffset: sagaResidual * 4, Size: (sagaDim + 1) * 4},
			{SrcOffset: (sagaDim + 1) * 4, DstOffset: VkDeviceSize(sagaSpanState+span.Start*sagaDim) * 4, Size: VkDeviceSize(span.End-span.Start) * sagaDim * 4},
		}
		toHost := [...]bufferCopy{
			{SrcOffset: toDevice[0].DstOffset, Size: toDevice[0].Size},
			{SrcOffset: toDevice[1].DstOffset, DstOffset: toDevice[1].SrcOffset, Size: toDevice[1].Size},
		}
		var cmd VkCommandBuffer
		err := d.recordExactLayer(&cmd, span.Start, func(r exactLayerRecording) {
			phase := uint32(4 * (span.Bank + 1))
			prepare := func(r exactLayerRecording, stage uint32) {
				r.dispatch(p, set, stage, 1)
				r.barrier()
				if span.Bank >= 0 {
					r.dispatch(p, set, stage|ordinaryFilmDown, sagaFilmRank)
					r.barrier()
					r.dispatch(p, set, stage|ordinaryFilmUp, sagaDim/128)
					r.barrier()
				}
			}
			r.upload(g.ordinaryIO, g.scratch, toDevice[:])
			for layer := span.Start; layer < span.End; layer++ {
				r.layer = uint32(layer)
				prepare(r, phase)
				r.dispatch(g.exactQuant, g.exactNorms, exactPrepareRecurrentInput, 3)
				r.barrier()
				const advanceSpanState = 9
				t.recordExactRecurrent(r, advanceSpanState, exactQuantizeRecurrentFromRaw)
				r.barrier()
				prepare(r, phase+1)
				r.dispatch(g.exactQuant, g.exactNorms, exactPrepareMLPInput, 1)
				r.barrier()
				t.recordExactMLP(r, exactQuantizeMLPFromRaw)
				r.barrier()
				r.dispatch(p, set, phase+2, 1)
				r.barrier()
			}
			r.readback(g.scratch, g.ordinaryIO, toHost[:])
		})
		g.ordinaryCmd[span] = cmd
		if err != nil {
			return err
		}
	}
	return nil
}

// SAGAOrdinary commits the residual and states only if the whole span has
// definite float32 results. Otherwise the host can replay the original span.
func (t *Ternary) SAGAOrdinary(span SAGAOrdinarySpan, x, state []float32) (bool, error) {
	g := t.token
	if g == nil || len(x) != sagaDim ||
		len(state) != (span.End-span.Start)*sagaDim {
		return false, fmt.Errorf("invalid Vulkan SAGA ordinary span")
	}
	cmd := g.ordinaryCmd[span]
	if cmd == 0 {
		return false, nil
	}
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	mapped := g.ordinaryMapped
	copy(mapped, x)
	mapped[sagaDim] = 0
	copy(mapped[sagaDim+1:], state)
	if err := t.submit([]VkCommandBuffer{cmd}); err != nil {
		return false, err
	}
	if mapped[sagaDim] != 0 {
		return false, nil
	}
	copy(x, mapped[:sagaDim])
	copy(state, mapped[sagaDim+1:])
	return true, nil
}
