//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"fmt"
	"math"
	"slices"
	"unsafe"
)

//go:generate glslangValidator --target-env vulkan1.1 -V shaders/saga_mlp_quant.comp -o shaders/saga_mlp_quant.spv
//go:embed shaders/saga_mlp_quant.spv
var sagaMLPQuant []byte

// PrepareSAGAMLP records the optional two-projection shared MLP for decoders
// whose device supports both bit-plane kernels and the required float controls.
func (t *Ternary) PrepareSAGAMLP() (bool, error) {
	g := t.token
	d := t.context.device
	if g == nil || !d.sagaExactMLP {
		return false, nil
	}
	if g.mlp != nil || len(t.input) <= sagaDim/4 || len(t.output) < sagaDim+2 {
		return false, fmt.Errorf("invalid Vulkan SAGA MLP buffers")
	}
	p, err := d.createPipeline(sagaMLPQuant, 2, 8)
	if err != nil {
		return false, err
	}
	g.mlp = p
	d.mu.Lock()
	defer d.mu.Unlock()
	set, err := d.sagaDescriptors(p, g.scratch, g.norms)
	if err != nil {
		return false, err
	}
	const transfer, transferRead, transferWrite = 0x1000, 0x800, 0x1000
	const host, hostRead = 0x4000, 0x2000
	const compute, sr, sw = VK_PIPELINE_STAGE_COMPUTE_SHADER_BIT, VK_ACCESS_SHADER_READ_BIT, VK_ACCESS_SHADER_WRITE_BIT
	const quantInput, quantScale = 26624, 33536
	copies := [2]bufferCopy{
		{DstOffset: quantInput * 4, Size: sagaDim},
		{SrcOffset: sagaDim, DstOffset: quantScale * 4, Size: 4},
	}
	readback := bufferCopy{Size: (sagaDim + 2) * 4}
	info := VkCommandBufferAllocateInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO, CommandPool: d.commandPool, Level: VK_COMMAND_BUFFER_LEVEL_PRIMARY, CommandBufferCount: 1}
	begin := VkCommandBufferBeginInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO}
	for layer := range g.mlpCmd {
		if r := vkAllocateCommandBuffers(d.device, &info, &g.mlpCmd[layer]); r != VK_SUCCESS {
			return false, fmt.Errorf("SAGA MLP command allocation: %d", r)
		}
		cmd := g.mlpCmd[layer]
		if r := vkBeginCommandBuffer(cmd, &begin); r != VK_SUCCESS {
			return false, fmt.Errorf("SAGA MLP command begin: %d", r)
		}
		barrier := func(from, to, src, dst uint32) {
			b := VkMemoryBarrier{SType: VK_STRUCTURE_TYPE_MEMORY_BARRIER, SrcAccessMask: src, DstAccessMask: dst}
			vkCmdPipelineBarrier(cmd, from, to, 0, 1, &b, 0, 0, 0, 0)
		}
		dispatch := func(p *ComputePipeline, set VkDescriptorSet, op, groups uint32) {
			args := [2]uint32{uint32(layer), op}
			vkCmdBindPipeline(cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipeline)
			vkCmdBindDescriptorSets(cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipelineLayout, 0, 1, &set, 0, 0)
			vkCmdPushConstants(cmd, p.pipelineLayout, VK_SHADER_STAGE_COMPUTE_BIT, 0, 8, unsafe.Pointer(&args[0]))
			vkCmdDispatch(cmd, groups, 1, 1)
		}
		vkCmdCopyBuffer(cmd, t.x.buffer, g.scratch.buffer, uint32(len(copies)), &copies[0])
		barrier(transfer, compute, transferWrite, sr|sw)
		dispatch(g.project, g.mlpProjection[layer][0], 7, sagaGroups(13824, d.sagaSubgroup))
		barrier(compute, compute, sw, sr|sw)
		dispatch(g.mlp, set, 0, 6912/128)
		barrier(compute, compute, sw, sr|sw)
		dispatch(g.mlp, set, 1, 1)
		barrier(compute, compute, sw, sr|sw)
		dispatch(g.project, g.mlpProjection[layer][1], 6, sagaGroups(sagaDim, d.sagaSubgroup))
		barrier(compute, transfer, sw, transferRead)
		vkCmdCopyBuffer(cmd, g.scratch.buffer, t.y.buffer, 1, &readback)
		barrier(transfer, host, transferWrite, hostRead)
		if r := vkEndCommandBuffer(cmd); r != VK_SUCCESS {
			return false, fmt.Errorf("SAGA MLP command end: %d", r)
		}
	}
	return true, nil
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
	if !(scale >= 0x1p-102) || math.IsInf(float64(scale), 0) {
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
	if t.output[sagaDim] != 0 {
		return nil, nil
	}
	out := slices.Clone(t.output[:sagaDim])
	downScale := t.output[sagaDim+1] / 127
	if downScale == 0 {
		clear(out)
		return out, nil
	}
	for i := range out {
		out[i] *= downScale
	}
	return out, nil
}
