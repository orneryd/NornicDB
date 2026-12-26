//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"unsafe"
)

//go:generate glslangValidator -V shaders/ternary.comp -o shaders/ternary.spv
//go:embed shaders/ternary.spv
var ternarySPV []byte

//go:generate glslangValidator -V -DRECURRENT_GROUP shaders/ternary.comp -o shaders/saga_recurrent_inputs.spv
//go:embed shaders/saga_recurrent_inputs.spv
var sagaRecurrentInputsSPV []byte

//go:generate glslangValidator -V -DHYBRID_PAIR shaders/ternary.comp -o shaders/saga_hybrid_pair.spv
//go:embed shaders/saga_hybrid_pair.spv
var sagaHybridPairSPV []byte

type bufferCopy struct{ SrcOffset, DstOffset, Size VkDeviceSize }

var vkCmdCopyBuffer func(VkCommandBuffer, VkBuffer, VkBuffer, uint32, *bufferCopy)

// Keep the immutable weights on the compute device. Scratch buffers stay
// host-visible. The transfer and all later dispatches use the same queue.
func (d *Device) copyWeight(src, dst *Buffer) error {
	return d.copyWeightAt(src, dst, 0)
}

func (d *Device) copyWeightAt(src, dst *Buffer, offset uint64) error {
	if offset > dst.size || src.size > dst.size-offset {
		return errors.New("weight copy out of range")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	const (
		transferStage     = 0x1000
		transferWrite     = 0x1000
		memoryBarrierType = 46 // VkStructureType::VK_STRUCTURE_TYPE_MEMORY_BARRIER
	)
	var cmd VkCommandBuffer
	info := VkCommandBufferAllocateInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO, CommandPool: d.commandPool, Level: VK_COMMAND_BUFFER_LEVEL_PRIMARY, CommandBufferCount: 1}
	if r := vkAllocateCommandBuffers(d.device, &info, &cmd); r != VK_SUCCESS {
		return fmt.Errorf("weight copy allocate: %d", r)
	}
	defer vkFreeCommandBuffers(d.device, d.commandPool, 1, &cmd)
	begin := VkCommandBufferBeginInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO, Flags: VK_COMMAND_BUFFER_USAGE_ONE_TIME_SUBMIT_BIT}
	if r := vkBeginCommandBuffer(cmd, &begin); r != VK_SUCCESS {
		return fmt.Errorf("weight copy begin: %d", r)
	}
	vkCmdCopyBuffer(cmd, src.buffer, dst.buffer, 1, &bufferCopy{DstOffset: VkDeviceSize(offset), Size: VkDeviceSize(src.size)})
	barrier := VkMemoryBarrier{SType: memoryBarrierType, SrcAccessMask: transferWrite, DstAccessMask: VK_ACCESS_SHADER_READ_BIT}
	vkCmdPipelineBarrier(cmd, transferStage, VK_PIPELINE_STAGE_COMPUTE_SHADER_BIT, 0, 1, &barrier, 0, 0, 0, 0)
	if r := vkEndCommandBuffer(cmd); r != VK_SUCCESS {
		return fmt.Errorf("weight copy end: %d", r)
	}
	submit := VkSubmitInfo{SType: VK_STRUCTURE_TYPE_SUBMIT_INFO, CommandBufferCount: 1, PCommandBuffers: &cmd}
	if r := vkQueueSubmit(d.computeQueue, 1, &submit, 0); r != VK_SUCCESS {
		return fmt.Errorf("weight copy submit: %d", r)
	}
	if r := vkQueueWaitIdle(d.computeQueue); r != VK_SUCCESS {
		return fmt.Errorf("weight copy wait: %d", r)
	}
	return nil
}

// Ternary holds reusable resources for one serial T64 inference stream.
type Ternary struct {
	token                                *tokenGraph
	context                              *ComputeContext
	fence                                VkFence
	x, y                                 *Buffer
	headX, headY                         *Buffer
	input, output, headInput, headOutput []float32
	weights                              map[string]*Buffer
	dispatches                           map[PipelineType]map[sagaDispatchKey]VkCommandBuffer
	// full is an optional explicit copy for callers of StoreFull.
	// Both generic and fused kernels can read compact SAGA weights directly.
	full      map[string]*Buffer
	fullScale map[string][2]byte
	compact   map[string]bool
}

// NewTernary allocates a dedicated compute pipeline and scratch buffers.
func (d *Device) NewTernary(cols, rows uint32) (*Ternary, error) {
	if cols == 0 || cols%64 != 0 || rows == 0 {
		return nil, errors.New("invalid T64 dimensions")
	}
	ensureComputeFunctions()
	pipeline, err := d.createPipelineWithSets(ternarySPV, 3, 12, sagaDispatchLimit)
	if err != nil {
		return nil, err
	}
	t := &Ternary{
		context: &ComputeContext{
			device:    d,
			pipelines: map[PipelineType]*ComputePipeline{PipelineTernary: pipeline},
		},
		weights:    make(map[string]*Buffer),
		dispatches: make(map[PipelineType]map[sagaDispatchKey]VkCommandBuffer),
		full:       make(map[string]*Buffer),
		fullScale:  make(map[string][2]byte),
		compact:    make(map[string]bool),
	}
	t.x, err = d.NewEmptyBuffer(uint64(cols))
	if err == nil {
		t.y, err = d.newReadback(uint64(rows))
	}
	if err == nil {
		t.input, err = d.mapSAGAScratch(t.x)
	}
	if err == nil {
		t.output, err = d.mapSAGAScratch(t.y)
	}
	if err == nil {
		d.mu.Lock()
		info := vkFenceCreateInfo{sType: 8}
		if r := vkCreateFence(d.device, &info, 0, &t.fence); r != VK_SUCCESS {
			err = fmt.Errorf("SAGA fence creation: %d", r)
		}
		d.mu.Unlock()
	}
	if err != nil {
		t.Release()
		return nil, err
	}
	return t, nil
}

func (d *Device) mapSAGAScratch(b *Buffer) ([]float32, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	var ptr unsafe.Pointer
	if r := vkMapMemory(d.device, b.memory, 0, VkDeviceSize(b.size), 0, &ptr); r != VK_SUCCESS {
		return nil, fmt.Errorf("SAGA scratch mapping: %d", r)
	}
	return unsafe.Slice((*float32)(ptr), int(b.size/4)), nil
}

// Prefer cacheable system memory for CPU reads. A coherent BAR allocation
// can be very slow to read sequentially on discrete GPUs.
func (d *Device) newReadback(count uint64) (*Buffer, error) {
	const hostCached = 0x8
	b, err := d.newStorageBuffer(count, VK_MEMORY_PROPERTY_HOST_VISIBLE_BIT|VK_MEMORY_PROPERTY_HOST_COHERENT_BIT|hostCached)
	if err != nil {
		return d.NewEmptyBuffer(count)
	}
	return b, nil
}

// Upload copies packed weights into a named storage buffer without changing bits.
func (t *Ternary) Upload(key string, data []byte) error {
	if len(data) == 0 || len(data)%36 != 0 || t.weights[key] != nil {
		return errors.New("invalid T64 buffer")
	}
	return t.uploadWords(key, data)
}

func (t *Ternary) uploadWords(key string, data []byte) error {
	words := unsafe.Slice((*float32)(unsafe.Pointer(&data[0])), len(data)/4)
	d := t.context.device
	b, err := d.NewBuffer(words)
	if err != nil {
		return err
	}
	const deviceLocal = 1
	local, err := d.newStorageBuffer(uint64(len(words)), deviceLocal)
	if err != nil {
		// Keep the original host allocation on devices with limited VRAM.
		t.weights[key] = b
		return nil
	}
	defer b.Release()
	if err = d.copyWeight(b, local); err != nil {
		local.Release()
		return err
	}
	t.weights[key] = local
	return nil
}

// StoreFull keeps one original 18-byte-per-64 T64 copy alongside the
// stripped fused-kernel copy. Blockwise recurrent loops use it through the
// generic projection pipeline; single-pass inference never reads it.
func (t *Ternary) StoreFull(key string, data []byte) error {
	if len(data) == 0 || len(data)%36 != 0 || t.full[key] != nil || t.weights[key] == nil {
		return errors.New("invalid full T64 buffer")
	}
	words := unsafe.Slice((*float32)(unsafe.Pointer(&data[0])), len(data)/4)
	d := t.context.device
	b, err := d.NewBuffer(words)
	if err != nil {
		return err
	}
	const deviceLocal = 1
	local, err := d.newStorageBuffer(uint64(len(words)), deviceLocal)
	if err != nil {
		// Keep the original host allocation on devices with limited VRAM.
		t.full[key] = b
		t.fullScale[key] = [2]byte{data[0], data[1]}
		return nil
	}
	if err = d.copyWeight(b, local); err != nil {
		b.Release()
		local.Release()
		return err
	}
	b.Release()
	t.full[key] = local
	t.fullScale[key] = [2]byte{data[0], data[1]}
	return nil
}

// Multiply applies a resident matrix to integral, per-token quantized activations.
func (t *Ternary) Multiply(key string, x []float32, rows int) ([]float32, error) {
	return t.multiply(key, x, len(x), rows, 0)
}

// MultiplyFixed applies the shared binary16 scale once after accumulating
// integral activations. The uploaded T64 matrix must use one scale.
func (t *Ternary) MultiplyFixed(key string, x []float32, rows int) ([]float32, error) {
	return t.multiply(key, x, len(x), rows, 1)
}

// MultiplyFixedBatch projects concatenated fixed-scale input rows in one
// command. The batch must fit in the input and output scratch buffers.
func (t *Ternary) MultiplyFixedBatch(key string, x []float32, cols, rows int) ([]float32, error) {
	return t.multiply(key, x, cols, rows, 1)
}

func (t *Ternary) prepareProjection(kind PipelineType, shader []byte, buffers int, push uint32) error {
	if t.context.pipelines[kind] != nil {
		return nil
	}
	p, err := t.context.device.createPipelineWithSets(shader, buffers, push, sagaDispatchLimit)
	if err != nil {
		return err
	}
	t.context.pipelines[kind] = p
	return nil
}

// MultiplyRecurrentInputs evaluates forget, input and gate in one dispatch.
// Each group uses its own fixed-scale T64 matrix and normalized activations.
func (t *Ternary) MultiplyRecurrentInputs(names [3]string, x []float32, count int) ([]float32, error) {
	if count < 1 || count > 4 || len(x) != 3*count*sagaDim ||
		uint64(len(x)*4) > t.x.size || uint64(len(x)*4) > t.y.size {
		return nil, errors.New("invalid Vulkan recurrent input batch")
	}
	var weights [3]*Buffer
	for i, name := range names {
		w := t.weights[name]
		if w == nil || !t.compact[name] || w.size != 16+sagaDim*sagaDim/4 {
			return nil, errors.New("invalid Vulkan recurrent input weights")
		}
		weights[i] = w
	}
	shader, grid := sagaRecurrentInputsSPV, uint32(sagaDim)
	args := []uint32{sagaDim / 64, 2, sagaDim}
	subgroup := t.context.device.sagaSubgroup
	if subgroup != 0 {
		shader, grid = sagaRecurrentBits, sagaGroups(sagaDim, subgroup)
		args = []uint32{sagaDim / 32, sagaDim, 0, 0}
	}
	if err := t.prepareProjection(PipelineSAGARecurrentInputs, shader, 5, uint32(4*len(args))); err != nil {
		return nil, err
	}
	t.writeSAGAInput(x, subgroup != 0)
	if err := t.dispatch(PipelineSAGARecurrentInputs,
		[]*Buffer{weights[0], t.x, t.y, weights[1], weights[2]}, args, grid, uint32(count), 3); err != nil {
		return nil, err
	}
	return slices.Clone(t.output[:len(x)]), nil
}

// MultiplyPair submits two compact projections with either a shared input
// or two consecutive activation vectors of the same width.
func (t *Ternary) MultiplyPair(names [2]string, x []float32, rows [2]int, shared bool) ([]float32, error) {
	cols := len(x)
	var share uint32
	if shared {
		share = 1
	} else if cols%2 == 0 {
		cols /= 2
	} else {
		return nil, errors.New("invalid Vulkan paired activation shape")
	}
	if cols < 64 || cols%64 != 0 || uint64(len(x))*4 > t.x.size {
		return nil, errors.New("invalid Vulkan paired activation shape")
	}
	var weights [2]*Buffer
	for i, name := range names {
		w := t.weights[name]
		if rows[i] < 1 || rows[i] > 65535 || w == nil || !t.compact[name] || w.size != uint64(16+rows[i]*cols/4) {
			return nil, errors.New("invalid Vulkan paired projection weights")
		}
		weights[i] = w
	}
	if count := rows[0] + rows[1]; uint64(count)*4 > t.y.size {
		return nil, errors.New("Vulkan paired projections exceed the readback buffer")
	}
	shader, grid := sagaHybridPairSPV, uint32(max(rows[0], rows[1]))
	blocks := cols / 64
	subgroup := t.context.device.sagaSubgroup
	if subgroup != 0 {
		shader, grid = sagaHybridBits, sagaGroups(grid, subgroup)
		blocks = cols / 32
	}
	if err := t.prepareProjection(PipelineSAGAHybridPair, shader, 4, 16); err != nil {
		return nil, err
	}
	t.writeSAGAInput(x, subgroup != 0)
	args := []uint32{uint32(blocks), uint32(rows[0]), uint32(rows[1]), share}
	if err := t.dispatch(PipelineSAGAHybridPair, []*Buffer{weights[0], t.x, t.y, weights[1]}, args, grid, 1, 2); err != nil {
		return nil, err
	}
	return slices.Clone(t.output[:rows[0]+rows[1]]), nil
}

func (t *Ternary) multiply(key string, x []float32, cols, rows int, layout uint32) ([]float32, error) {
	if cols <= 0 || cols%64 != 0 || len(x) == 0 || len(x)%cols != 0 || rows <= 0 || rows > 65535 {
		return nil, errors.New("T64 projection shape mismatch")
	}
	w := t.weights[key]
	blocks, count := cols/64, len(x)/cols
	size := rows * blocks * 18
	if f := t.full[key]; f != nil {
		w = f
	} else if t.compact[key] {
		layout = 2
		size = 16 + rows*blocks*16
	}
	if w == nil || count > 65535 || uint64(len(x)*4) > t.x.size ||
		uint64(rows)*uint64(count)*4 > t.y.size || uint64(size) != w.size {
		return nil, errors.New("T64 projection shape mismatch")
	}
	kind, grid := PipelineTernary, uint32(rows)
	args := []uint32{uint32(blocks), layout, uint32(rows)}
	subgroup := t.context.device.sagaSubgroup
	bitplanes := subgroup != 0 && layout == 2
	if bitplanes {
		kind, grid = PipelineSAGABitplanes, sagaGroups(grid, subgroup)
		args = []uint32{uint32(cols / 32), uint32(rows), 0, 0}
		if err := t.prepareProjection(kind, sagaBitplanes, 3, 16); err != nil {
			return nil, err
		}
	}
	t.writeSAGAInput(x, bitplanes)
	err := t.dispatch(kind, []*Buffer{w, t.x, t.y}, args, grid, uint32(count), 1)
	if err != nil {
		return nil, err
	}
	return slices.Clone(t.output[:rows*count]), nil
}

func (t *Ternary) writeSAGAInput(x []float32, bitplanes bool) {
	if bitplanes {
		packSAGAInput(t.input, x)
	} else {
		copy(t.input, x)
	}
}

// Release frees all resident weights, scratch buffers and the pipeline.
func (t *Ternary) Release() {
	d := t.context.device
	d.mu.Lock()
	for _, cache := range t.dispatches {
		d.freeSAGADispatches(cache)
	}
	clear(t.dispatches)
	for _, mapped := range []struct {
		data []float32
		buf  *Buffer
	}{{t.input, t.x}, {t.output, t.y}, {t.headInput, t.headX}, {t.headOutput, t.headY}} {
		if mapped.data != nil {
			vkUnmapMemory(d.device, mapped.buf.memory)
		}
	}
	t.input, t.output, t.headInput, t.headOutput = nil, nil, nil, nil
	if t.fence != 0 {
		vkDestroyFence(d.device, t.fence, 0)
		t.fence = 0
	}
	d.mu.Unlock()
	if t.token != nil {
		t.token.release(t.context.device)
		t.token = nil
	}
	for _, b := range t.weights {
		b.Release()
	}
	for _, b := range t.full {
		b.Release()
	}
	clear(t.full)
	clear(t.fullScale)
	clear(t.compact)
	if t.x != nil {
		t.x.Release()
	}
	if t.y != nil {
		t.y.Release()
	}
	if t.headX != nil {
		t.headX.Release()
	}
	if t.headY != nil {
		t.headY.Release()
	}
	t.context.Release()
}
