//go:build !cgovulkan

package vulkan

import (
	"fmt"
	"unsafe"
)

// Reusing a recorded projection avoids rebuilding identical descriptors and
// commands on every decode step. Bound the cache per pipeline because input
// batch sizes and expert pairings can vary between requests.
const sagaDispatchLimit = 512

type sagaDispatchKey struct {
	buffers [5]VkBuffer
	args    [5]uint32
	grid    [3]uint32
}

func (d *Device) sagaDescriptors(p *ComputePipeline, bufs ...*Buffer) (VkDescriptorSet, error) {
	var set VkDescriptorSet
	a := VkDescriptorSetAllocateInfo{SType: VK_STRUCTURE_TYPE_DESCRIPTOR_SET_ALLOCATE_INFO, DescriptorPool: p.descriptorPool, DescriptorSetCount: 1, PSetLayouts: &p.descriptorLayout}
	if r := vkAllocateDescriptorSets(d.device, &a, &set); r != VK_SUCCESS {
		return 0, fmt.Errorf("SAGA descriptors: %d", r)
	}
	var writes [5]VkWriteDescriptorSet
	var buffers [5]VkDescriptorBufferInfo
	for i, buf := range bufs {
		buffers[i] = VkDescriptorBufferInfo{Buffer: buf.buffer, Range: VkDeviceSize(buf.size)}
		writes[i] = VkWriteDescriptorSet{SType: VK_STRUCTURE_TYPE_WRITE_DESCRIPTOR_SET, DstSet: set, DstBinding: uint32(i), DescriptorCount: 1, DescriptorType: VK_DESCRIPTOR_TYPE_STORAGE_BUFFER, PBufferInfo: &buffers[i]}
	}
	vkUpdateDescriptorSets(d.device, uint32(len(bufs)), &writes[0], 0, 0)
	return set, nil
}

func (t *Ternary) dispatch(kind PipelineType, bufs []*Buffer, args []uint32, x, y, z uint32) error {
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	key := sagaDispatchKey{grid: [3]uint32{x, y, z}}
	copy(key.args[:], args)
	for i, buf := range bufs {
		key.buffers[i] = buf.buffer
	}
	cache := t.dispatches[kind]
	if cache == nil {
		cache = make(map[sagaDispatchKey]VkCommandBuffer)
		t.dispatches[kind] = cache
	}
	cmd := cache[key]
	if cmd == 0 {
		p := t.context.pipelines[kind]
		if len(cache) == sagaDispatchLimit {
			d.freeSAGADispatches(cache)
			if r := vkResetDescriptorPool(d.device, p.descriptorPool, 0); r != VK_SUCCESS {
				return fmt.Errorf("SAGA descriptor reset: %d", r)
			}
		}
		var err error
		cmd, err = d.recordSAGADispatch(p, bufs, args, key.grid)
		if err != nil {
			d.freeSAGADispatches(cache)
			if r := vkResetDescriptorPool(d.device, p.descriptorPool, 0); r != VK_SUCCESS {
				return fmt.Errorf("%w; SAGA descriptor reset: %d", err, r)
			}
			return err
		}
		cache[key] = cmd
	}
	return t.submit([]VkCommandBuffer{cmd})
}

// submit waits for this stream's work rather than idling the entire queue.
// The caller holds the Vulkan device lock across submission and readback.
func (t *Ternary) submit(commands []VkCommandBuffer) error {
	d := t.context.device
	if r := vkResetFences(d.device, 1, &t.fence); r != VK_SUCCESS {
		return fmt.Errorf("SAGA fence reset: %d", r)
	}
	submit := VkSubmitInfo{SType: VK_STRUCTURE_TYPE_SUBMIT_INFO, CommandBufferCount: uint32(len(commands)), PCommandBuffers: &commands[0]}
	if r := vkQueueSubmit(d.computeQueue, 1, &submit, t.fence); r != VK_SUCCESS {
		return fmt.Errorf("SAGA submit: %d", r)
	}
	if r := vkWaitForFences(d.device, 1, &t.fence, 1, ^uint64(0)); r != VK_SUCCESS {
		return fmt.Errorf("SAGA fence wait: %d", r)
	}
	return nil
}

func (d *Device) recordSAGADispatch(p *ComputePipeline, bufs []*Buffer, args []uint32, grid [3]uint32) (cmd VkCommandBuffer, err error) {
	a := VkCommandBufferAllocateInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO, CommandPool: d.commandPool, Level: VK_COMMAND_BUFFER_LEVEL_PRIMARY, CommandBufferCount: 1}
	if r := vkAllocateCommandBuffers(d.device, &a, &cmd); r != VK_SUCCESS {
		return 0, fmt.Errorf("SAGA projection command allocation: %d", r)
	}
	defer func(allocated VkCommandBuffer) {
		if err != nil {
			vkFreeCommandBuffers(d.device, d.commandPool, 1, &allocated)
		}
	}(cmd)
	begin := VkCommandBufferBeginInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO}
	if r := vkBeginCommandBuffer(cmd, &begin); r != VK_SUCCESS {
		return 0, fmt.Errorf("SAGA projection command begin: %d", r)
	}
	set, err := d.sagaDescriptors(p, bufs...)
	if err != nil {
		return 0, err
	}
	vkCmdBindPipeline(cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipeline)
	vkCmdBindDescriptorSets(cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipelineLayout, 0, 1, &set, 0, 0)
	if len(args) != 0 {
		vkCmdPushConstants(cmd, p.pipelineLayout, VK_SHADER_STAGE_COMPUTE_BIT, 0, uint32(4*len(args)), unsafe.Pointer(&args[0]))
	}
	vkCmdDispatch(cmd, grid[0], grid[1], grid[2])
	const hostStage, hostReadAccess = 0x4000, 0x2000
	hostRead := VkMemoryBarrier{SType: VK_STRUCTURE_TYPE_MEMORY_BARRIER, SrcAccessMask: VK_ACCESS_SHADER_WRITE_BIT, DstAccessMask: hostReadAccess}
	vkCmdPipelineBarrier(cmd, VK_PIPELINE_STAGE_COMPUTE_SHADER_BIT, hostStage, 0, 1, &hostRead, 0, 0, 0, 0)
	if r := vkEndCommandBuffer(cmd); r != VK_SUCCESS {
		return 0, fmt.Errorf("SAGA projection command end: %d", r)
	}
	return cmd, nil
}

func (d *Device) freeSAGADispatches(cache map[sagaDispatchKey]VkCommandBuffer) {
	for _, cmd := range cache {
		vkFreeCommandBuffers(d.device, d.commandPool, 1, &cmd)
	}
	clear(cache)
}
