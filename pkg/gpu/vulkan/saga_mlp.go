//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"fmt"
	"math"
	"slices"
	"unsafe"
)

//go:generate glslangValidator --target-env vulkan1.1 -V shaders/saga_exact_quant.comp -o shaders/saga_exact_quant.spv
//go:embed shaders/saga_exact_quant.spv
var sagaExactQuant []byte

// Operation numbers match the exact epilogue and bit-plane projection shaders.
const (
	exactActivateMLP, exactQuantizeMLP                            = 0, 1
	exactNormalizeGate, exactAdvanceState, exactQuantizeRecurrent = 2, 3, 4
	exactProjectMLPDown, exactProjectMLPGate                      = 6, 7
	exactProjectRecurrentInputs, exactProjectRecurrentOutput      = 8, 11
	exactPrepareRecurrentInput, exactPrepareMLPInput              = 5, 6
	exactQuantizeRecurrentFromRaw, exactQuantizeMLPFromRaw        = 7, 8
	exactRawInput                                                 = 30000
)

// PrepareSAGAMLP records the optional two-projection shared MLP for decoders
// whose device supports both bit-plane kernels and the required float controls.
func (t *Ternary) PrepareSAGAMLP() (bool, error) {
	g := t.token
	d := t.context.device
	if g == nil || !d.sagaExactLayers {
		return false, nil
	}
	if g.exactQuant != nil || len(t.input) < sagaDim || len(t.output) < sagaDim+2 {
		return false, fmt.Errorf("invalid Vulkan SAGA MLP buffers")
	}
	p, err := d.createPipeline(sagaExactQuant, 2, 8)
	if err != nil {
		return false, err
	}
	g.exactQuant = p
	d.mu.Lock()
	defer d.mu.Unlock()
	set, err := d.sagaDescriptors(p, g.scratch, g.norms)
	if err != nil {
		return false, err
	}
	g.exactNorms = set
	const quantInput, quantScale = 26624, 33536
	copies := [2]bufferCopy{
		{DstOffset: quantInput * 4, Size: sagaDim},
		{SrcOffset: sagaDim, DstOffset: quantScale * 4, Size: 4},
	}
	readback := [...]bufferCopy{{Size: (sagaDim + 2) * 4}}
	raw := [...]bufferCopy{{DstOffset: exactRawInput * 4, Size: sagaDim * 4}}
	for layer := range g.mlpCmd {
		record := func(r exactLayerRecording, outputQuant uint32) {
			t.recordExactMLP(r, outputQuant)
			r.readback(g.scratch, t.y, readback[:])
		}
		if err := d.recordExactLayer(&g.mlpCmd[layer], layer, func(r exactLayerRecording) {
			r.upload(t.x, g.scratch, copies[:])
			record(r, exactQuantizeMLP)
		}); err != nil {
			return false, err
		}
		if err := d.recordExactLayer(&g.mlpInputCmd[layer], layer, func(r exactLayerRecording) {
			r.upload(t.x, g.scratch, raw[:])
			r.dispatch(g.exactQuant, set, exactPrepareMLPInput, 1)
			r.barrier()
			record(r, exactQuantizeMLPFromRaw)
		}); err != nil {
			return false, err
		}
	}
	return true, nil
}

func (t *Ternary) recordExactMLP(r exactLayerRecording, outputQuant uint32) {
	g := t.token
	subgroup := t.context.device.sagaSubgroup
	r.dispatch(g.project, g.exactProjection[r.layer][4], exactProjectMLPGate, sagaGroups(13824, subgroup))
	r.barrier()
	r.dispatch(g.exactQuant, g.exactNorms, exactActivateMLP, 6912/128)
	r.barrier()
	r.dispatch(g.exactQuant, g.exactNorms, outputQuant, 1)
	r.barrier()
	r.dispatch(g.project, g.exactProjection[r.layer][5], exactProjectMLPDown, sagaGroups(sagaDim, subgroup))
}

// SAGASharedMLPInput quantizes the unprojected input on the device.
func (t *Ternary) SAGASharedMLPInput(layer int, x []float32) ([]float32, error) {
	g := t.token
	if len(x) != sagaDim || layer < 0 || layer >= sagaLayers || g == nil || g.mlpInputCmd[layer] == 0 {
		return nil, fmt.Errorf("invalid Vulkan SAGA MLP input")
	}
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	copy(t.input, x)
	if err := t.submit(g.mlpInputCmd[layer : layer+1]); err != nil {
		return nil, err
	}
	return t.exactLayerOutput(), nil
}

type exactLayerRecording struct {
	cmd   VkCommandBuffer
	layer uint32
}

const (
	exactCompute         = VK_PIPELINE_STAGE_COMPUTE_SHADER_BIT
	exactShaderReadWrite = VK_ACCESS_SHADER_READ_BIT | VK_ACCESS_SHADER_WRITE_BIT
	exactTransferStage   = 0x1000
	exactTransferRead    = 0x800
	exactTransferWrite   = 0x1000
)

func (r exactLayerRecording) memoryBarrier(from, to, src, dst uint32) {
	b := VkMemoryBarrier{SType: VK_STRUCTURE_TYPE_MEMORY_BARRIER, SrcAccessMask: src, DstAccessMask: dst}
	vkCmdPipelineBarrier(r.cmd, from, to, 0, 1, &b, 0, 0, 0, 0)
}

func (r exactLayerRecording) upload(from, to *Buffer, ranges []bufferCopy) {
	vkCmdCopyBuffer(r.cmd, from.buffer, to.buffer, uint32(len(ranges)), &ranges[0])
	r.memoryBarrier(exactTransferStage, exactCompute, exactTransferWrite, exactShaderReadWrite)
}

func (r exactLayerRecording) dispatch(p *ComputePipeline, set VkDescriptorSet, op, groups uint32) {
	args := [2]uint32{r.layer, op}
	vkCmdBindPipeline(r.cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipeline)
	vkCmdBindDescriptorSets(r.cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipelineLayout, 0, 1, &set, 0, 0)
	vkCmdPushConstants(r.cmd, p.pipelineLayout, VK_SHADER_STAGE_COMPUTE_BIT, 0, 8, unsafe.Pointer(&args[0]))
	vkCmdDispatch(r.cmd, groups, 1, 1)
}

func (r exactLayerRecording) barrier() {
	r.memoryBarrier(exactCompute, exactCompute, VK_ACCESS_SHADER_WRITE_BIT, exactShaderReadWrite)
}

func (r exactLayerRecording) readback(from, to *Buffer, ranges []bufferCopy) {
	r.memoryBarrier(exactCompute, exactTransferStage, VK_ACCESS_SHADER_WRITE_BIT, exactTransferRead)
	vkCmdCopyBuffer(r.cmd, from.buffer, to.buffer, uint32(len(ranges)), &ranges[0])
	const host, hostRead = 0x4000, 0x2000
	r.memoryBarrier(exactTransferStage, host, exactTransferWrite, hostRead)
}

func (d *Device) recordExactLayer(cmd *VkCommandBuffer, layer int, record func(exactLayerRecording)) error {
	info := VkCommandBufferAllocateInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO, CommandPool: d.commandPool, Level: VK_COMMAND_BUFFER_LEVEL_PRIMARY, CommandBufferCount: 1}
	begin := VkCommandBufferBeginInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO}
	if r := vkAllocateCommandBuffers(d.device, &info, cmd); r != VK_SUCCESS {
		return fmt.Errorf("SAGA layer command allocation: %d", r)
	}
	if r := vkBeginCommandBuffer(*cmd, &begin); r != VK_SUCCESS {
		return fmt.Errorf("SAGA layer command begin: %d", r)
	}
	record(exactLayerRecording{cmd: *cmd, layer: uint32(layer)})
	if r := vkEndCommandBuffer(*cmd); r != VK_SUCCESS {
		return fmt.Errorf("SAGA layer command end: %d", r)
	}
	return nil
}

// SAGASharedMLP returns nil when the reference CPU path is required for a
// rounding-sensitive intermediate. No recurrent state is written.
func (t *Ternary) SAGASharedMLP(layer int, x []float32, scale float32) ([]float32, error) {
	g := t.token
	if len(x) != sagaDim || layer < 0 || layer >= sagaLayers || g == nil || g.mlpCmd[layer] == 0 {
		return nil, fmt.Errorf("invalid Vulkan SAGA MLP input")
	}
	// The gate projection shares the ordinary T64 shader. Keep any scale
	// that could produce subnormal gate outputs on the original path.
	if !exactScaleSupported(scale) {
		return nil, nil
	}
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	packSAGAInput(t.input[:sagaDim/4], x)
	t.input[sagaDim/4] = scale
	if err := t.submit(g.mlpCmd[layer : layer+1]); err != nil {
		return nil, err
	}
	return t.exactLayerOutput(), nil
}

func exactScaleSupported(scale float32) bool {
	return scale >= 0x1p-102 && !math.IsInf(float64(scale), 0)
}

func (t *Ternary) exactLayerOutput() []float32 {
	if t.output[sagaDim] != 0 {
		return nil
	}
	scale := t.output[sagaDim+1] / 127
	if scale == 0 {
		return make([]float32, sagaDim)
	}
	out := slices.Clone(t.output[:sagaDim])
	for i := range out {
		out[i] *= scale
	}
	return out
}
