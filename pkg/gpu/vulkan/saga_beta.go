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
	return t.prepareSAGABeta(weights, false)
}

// PrepareSAGABetaFP16 rounds the stored weights to FP16 but retains the
// ordered FP32 accumulation. Unlike PrepareSAGABeta, this can change logits.
func (t *Ternary) PrepareSAGABetaFP16(weights []float32) (bool, error) {
	return t.prepareSAGABeta(weights, true)
}

func (t *Ternary) prepareSAGABeta(weights []float32, approximate bool) (ready bool, err error) {
	if !t.context.device.sagaExactLayers || len(weights) != sagaDim*sagaDim || t.weights[sagaBetaWeights] != nil ||
		len(t.input) < sagaDim || len(t.output) < sagaDim {
		return false, fmt.Errorf("invalid Vulkan SAGA beta weights")
	}
	words := weights
	packed, err := packBetaHalf(weights, approximate)
	if err != nil {
		return false, err
	}
	if packed != nil {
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

func packBetaHalf(weights []float32, approximate bool) ([]byte, error) {
	if !approximate {
		for _, value := range weights {
			if math.Float32bits(float16.Fromfloat32(value).Float32()) != math.Float32bits(value) {
				return nil, nil
			}
		}
	}
	packed := make([]byte, 2*len(weights))
	for i, value := range weights {
		half := float16.Fromfloat32(value)
		if approximate && !half.IsFinite() {
			return nil, fmt.Errorf("Vulkan SAGA beta weight %d is nonfinite in FP16", i)
		}
		binary.LittleEndian.PutUint16(packed[2*i:], uint16(half))
	}
	return packed, nil
}

func (t *Ternary) SAGABeta(out, x []float32) error {
	w := t.weights[sagaBetaWeights]
	if w == nil || len(x) != sagaDim || len(out) != sagaDim {
		return fmt.Errorf("invalid Vulkan SAGA beta input")
	}
	var half uint32
	groups := uint32(sagaDim / 2)
	if w.size == 2*sagaDim*sagaDim {
		half = 1
		groups /= 2
	}
	copy(t.input, x)
	if err := t.dispatch(PipelineSAGABeta, []*Buffer{w, t.x, t.y}, []uint32{half}, groups, 1, 1); err != nil {
		return err
	}
	copy(out, t.output[:sagaDim])
	return nil
}
