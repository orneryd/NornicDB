//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"encoding/binary"
	"math"
)

//go:generate glslangValidator --target-env vulkan1.1 -V -DSAGA_BITPLANES shaders/saga_quant.comp -o shaders/saga_quant_bits.spv
//go:generate glslangValidator --target-env vulkan1.1 -V -DSAGA_BITPLANES -DPROMPT shaders/saga_quant.comp -o shaders/saga_prompt_bits.spv
//go:generate glslangValidator --target-env vulkan1.1 -V -DSAGA_BITPLANES shaders/saga_project.comp -o shaders/saga_project_bits.spv
//go:generate glslangValidator --target-env vulkan1.1 -V shaders/saga_bitplanes.comp -o shaders/saga_bitplanes.spv
//go:generate glslangValidator --target-env vulkan1.1 -V -DRECURRENT_GROUP shaders/saga_bitplanes.comp -o shaders/saga_recurrent_bits.spv
//go:generate glslangValidator --target-env vulkan1.1 -V -DHYBRID_PAIR shaders/saga_bitplanes.comp -o shaders/saga_hybrid_bits.spv
//go:generate glslangValidator --target-env vulkan1.1 -V shaders/saga_head_bits.comp -o shaders/saga_head_bits.spv

//go:embed shaders/saga_quant_bits.spv
var sagaQuantBits []byte

//go:embed shaders/saga_prompt_bits.spv
var sagaPromptBits []byte

//go:embed shaders/saga_project_bits.spv
var sagaProjectBits []byte

//go:embed shaders/saga_bitplanes.spv
var sagaBitplanes []byte

//go:embed shaders/saga_recurrent_bits.spv
var sagaRecurrentBits []byte

//go:embed shaders/saga_hybrid_bits.spv
var sagaHybridBits []byte

//go:embed shaders/saga_head_bits.spv
var sagaHeadBits []byte

const sagaByteLanes = 0x0101010101010101

// Gather one bit per byte into consecutive bits, in little-endian lane order.
func sagaByteMask(bits uint64) uint32 {
	return uint32(bits * 0x0102040810204080 >> 56)
}

func sagaPackWeightBlock(out, packed []byte) {
	lower := binary.LittleEndian.Uint64(packed[:8])
	upper := binary.LittleEndian.Uint64(packed[8:16])
	var nonzero, negative uint32
	for digit := range 4 {
		shift := uint(2 * digit)
		l0, l1 := lower>>shift&sagaByteLanes, lower>>(shift+1)&sagaByteLanes
		u0, u1 := upper>>shift&sagaByteLanes, upper>>(shift+1)&sagaByteLanes
		nz := sagaByteMask((l0^sagaByteLanes)|l1) | sagaByteMask((u0^sagaByteLanes)|u1)<<8
		neg := sagaByteMask(sagaByteLanes^(l0|l1)) | sagaByteMask(sagaByteLanes^(u0|u1))<<8
		if digit%2 == 0 {
			nonzero, negative = nz, neg
		} else {
			binary.LittleEndian.PutUint32(out[(digit-1)*4:], nonzero|nz<<16)
			binary.LittleEndian.PutUint32(out[digit*4:], negative|neg<<16)
		}
	}
}

func (t *Ternary) packSAGAInput(x []float32) []float32 {
	if cap(t.packed) < len(x)/4 {
		t.packed = make([]float32, len(x)/4)
	}
	packed := t.packed[:len(x)/4]
	for block := 0; block < len(x); block += 32 {
		var words [4]uint64
		for chunk := range words {
			for lane := range 8 {
				words[chunk] |= uint64(uint8(int32(x[block+8*chunk+lane]))) << (8 * lane)
			}
		}
		for plane := range 8 {
			var bits uint32
			for chunk, word := range words {
				bits |= sagaByteMask(word>>plane&sagaByteLanes) << (8 * chunk)
			}
			packed[block/4+plane] = math.Float32frombits(bits)
		}
	}
	return packed
}

func sagaGroups(rows, subgroup uint32) uint32 {
	tile := 128 / subgroup
	return (rows + tile - 1) / tile
}
