//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"unsafe"

	"github.com/x448/float16"
)

//go:generate glslangValidator --target-env vulkan1.1 -V shaders/saga_beta.comp -o shaders/saga_beta.spv
//go:embed shaders/saga_beta.spv
var sagaBeta []byte

const sagaBetaWeights = "saga_elr_beta"

// PrepareSAGABeta uploads the ELR gate for the ordered x86 reduction. Keep
// the host path when the matrix cannot be placed in device-local memory.
func (t *Ternary) PrepareSAGABeta(weights []float32) (ready bool, err error) {
	if !t.context.device.sagaExactLayers || len(weights) != sagaDim*sagaDim || t.weights[sagaBetaWeights] != nil ||
		len(t.input) < sagaDim || len(t.output) < sagaDim {
		return false, fmt.Errorf("invalid Vulkan SAGA beta weights")
	}
	words := weights
	if packed := packLosslessBetaHalf(weights); packed != nil {
		words = unsafe.Slice((*float32)(unsafe.Pointer(&packed[0])), len(packed)/4)
	}
	d := t.context.device
	const deviceLocal = 1
	local, err := d.newStorageBuffer(uint64(len(words)), deviceLocal)
	if err != nil {
		if errors.Is(err, ErrBufferCreation) {
			return false, nil
		}
		return false, err
	}
	defer func() {
		if !ready {
			local.Release()
		}
	}()
	staging, err := d.NewBuffer(words)
	if err != nil {
		return false, err
	}
	defer staging.Release()
	if err := d.copyWeight(staging, local); err != nil {
		return false, err
	}
	if err := t.prepareProjection(PipelineSAGABeta, sagaBeta, 3, 4); err != nil {
		return false, err
	}
	t.weights[sagaBetaWeights] = local
	return true, nil
}

func packLosslessBetaHalf(weights []float32) []byte {
	for _, value := range weights {
		if math.Float32bits(float16.Fromfloat32(value).Float32()) != math.Float32bits(value) {
			return nil
		}
	}
	packed := make([]byte, 2*len(weights))
	for i, value := range weights {
		binary.LittleEndian.PutUint16(packed[2*i:], uint16(float16.Fromfloat32(value)))
	}
	return packed
}

func (t *Ternary) SAGABeta(out, x []float32) error {
	w := t.weights[sagaBetaWeights]
	if w == nil || len(x) != sagaDim || len(out) != sagaDim {
		return fmt.Errorf("invalid Vulkan SAGA beta input")
	}
	var half uint32
	if w.size == 2*sagaDim*sagaDim {
		half = 1
	}
	copy(t.input, x)
	if err := t.dispatch(PipelineSAGABeta, []*Buffer{w, t.x, t.y}, []uint32{half}, sagaDim/2, 1, 1); err != nil {
		return err
	}
	copy(out, t.output[:sagaDim])
	return nil
}
