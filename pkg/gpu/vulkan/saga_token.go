//go:build !cgovulkan

package vulkan

import (
	_ "embed"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"unsafe"
)

//go:generate glslangValidator -V shaders/saga_quant.comp -o shaders/saga_quant.spv
//go:generate glslangValidator -V shaders/saga_project.comp -o shaders/saga_project.spv
//go:embed shaders/saga_quant.spv
var sagaQuant []byte

//go:generate glslangValidator -V -DPROMPT shaders/saga_quant.comp -o shaders/saga_prompt.spv
//go:embed shaders/saga_prompt.spv
var sagaPrompt []byte

//go:embed shaders/saga_project.spv
var sagaProject []byte

//go:generate glslangValidator -V shaders/saga_head.comp -o shaders/saga_head.spv
//go:embed shaders/saga_head.spv
var sagaHead []byte

// PrepareSAGAHead stores an index followed by signed byte adapter rows.
func (t *Ternary) PrepareSAGAHead(ids []int, weights []byte) error {
	d := t.context.device
	shader, size := sagaHead, uint64(32000*sagaDim/64*18)
	if d.sagaSubgroup != 0 {
		shader, size = sagaHeadBits, 16+32000*sagaDim/4
	}
	head := t.weights["lm_head"]
	if len(weights) != len(ids)*sagaDim || len(ids) > 32000 || head == nil || head.size != size || t.weights["saga_adapter"] != nil {
		return errors.New("invalid SAGA head")
	}
	data := make([]byte, 32000*4+len(weights))
	for i, id := range ids {
		if id < 0 || id >= 32000 || binary.LittleEndian.Uint32(data[id*4:]) != 0 {
			return errors.New("invalid SAGA vocabulary index")
		}
		binary.LittleEndian.PutUint32(data[id*4:], uint32(i+1))
	}
	copy(data[32000*4:], weights)
	if err := t.uploadWords("saga_adapter", data); err != nil {
		return err
	}
	var err error
	t.headX, err = d.NewEmptyBuffer(sagaHeadBatch * sagaHeadStride)
	if err != nil {
		return err
	}
	t.headY, err = d.newReadback(sagaHeadBatch * 32000)
	if err != nil {
		return err
	}
	t.headInput, err = d.mapSAGAScratch(t.headX)
	if err != nil {
		return err
	}
	t.headOutput, err = d.mapSAGAScratch(t.headY)
	if err != nil {
		return err
	}
	p, err := d.createPipelineWithSets(shader, 4, 0, sagaDispatchLimit)
	if err != nil {
		return err
	}
	t.context.pipelines[PipelineSAGAHead] = p
	return nil
}

const (
	sagaHeadBatch  = 4
	sagaHeadStride = 2*sagaDim + 2
)

func (t *Ternary) SAGALogits(a, z []float32, scale, delta float32) ([]float32, error) {
	if len(a) != sagaDim || len(z) != sagaDim {
		return nil, errors.New("invalid SAGA activations")
	}
	var inputs [sagaHeadStride]float32
	copy(inputs[:], a)
	copy(inputs[sagaDim:], z)
	inputs[2*sagaDim], inputs[2*sagaDim+1] = scale, delta
	return t.SAGALogitsBatch(inputs[:])
}

// SAGALogitsBatch projects up to four packed (input, adapter, scale, delta)
// rows in one submission. Each output row has 32,000 scores.
func (t *Ternary) SAGALogitsBatch(input []float32) ([]float32, error) {
	out, err := t.sagaLogits(input)
	return slices.Clone(out), err
}

// SAGALogitsView returns a single writable scratch row, invalidated by the
// stream's next vocabulary projection or release.
func (t *Ternary) SAGALogitsView(input []float32) ([]float32, error) {
	if len(input) != sagaHeadStride {
		return nil, errors.New("invalid SAGA vocabulary input")
	}
	return t.sagaLogits(input)
}

func (t *Ternary) sagaLogits(input []float32) ([]float32, error) {
	n := len(input) / sagaHeadStride
	if n < 1 || n > sagaHeadBatch || len(input)%sagaHeadStride != 0 || t.headInput == nil || t.headOutput == nil {
		return nil, errors.New("invalid SAGA vocabulary batch")
	}
	groups := uint32(32000)
	if subgroup := t.context.device.sagaSubgroup; subgroup != 0 {
		const packedStride = sagaDim/4 + sagaDim + 2
		groups = sagaGroups(groups, subgroup)
		for i := range n {
			row := input[i*sagaHeadStride : (i+1)*sagaHeadStride]
			packed := t.headInput[i*packedStride : (i+1)*packedStride]
			packSAGAInput(packed[:sagaDim/4], row[:sagaDim])
			copy(packed[sagaDim/4:], row[sagaDim:])
		}
	} else {
		copy(t.headInput, input)
	}
	if err := t.dispatch(PipelineSAGAHead, []*Buffer{t.weights["lm_head"], t.headX, t.headY, t.weights["saga_adapter"]}, nil, groups, uint32(n), 1); err != nil {
		return nil, err
	}
	size := n * 32000
	return t.headOutput[:size:size], nil
}

// UploadSAGAHead keeps the legacy packed matrix on devices without subgroup
// support. The fast vocabulary projection uses the same layout as the backbone.
func (t *Ternary) UploadSAGAHead(key string, data []byte) error {
	if t.context.device.sagaSubgroup != 0 {
		return t.UploadSAGA(key, data)
	}
	return t.Upload(key, data)
}

const (
	sagaDim       = 2560
	sagaLayers    = 32
	SAGAMaxBatch  = 16
	sagaStride    = 33540
	sagaState     = sagaStride * SAGAMaxBatch
	sagaInputs    = sagaDim * SAGAMaxBatch
	sagaStateSize = sagaLayers * sagaDim
)

// tokenGraph owns a recording per prompt length for one serialized T64
// decoder. Slot count and stride match the std430 layout in both shaders.
type tokenGraph struct {
	quant, project, prompt *ComputePipeline
	scratch, io, norms     *Buffer
	cmd                    [SAGAMaxBatch]VkCommandBuffer
	exactProjection        [sagaLayers][6]VkDescriptorSet
	exactQuant             *ComputePipeline
	mlpCmd                 [sagaLayers]VkCommandBuffer
	mlpInputCmd            [sagaLayers]VkCommandBuffer
	recurrentCmd           [sagaLayers]VkCommandBuffer
	recurrentInputCmd      [sagaLayers]VkCommandBuffer
	ordinary               *ComputePipeline
	ordinaryCmd            map[SAGAOrdinarySpan]VkCommandBuffer
	ordinaryIO             *Buffer
	ordinaryMapped         []float32
	exactNorms             VkDescriptorSet
	load, save             VkCommandBuffer
	ready                  bool
}

func (g *tokenGraph) release(d *Device) {
	d.mu.Lock()
	for _, cmd := range append(g.cmd[:], g.load, g.save) {
		if cmd != 0 {
			vkFreeCommandBuffers(d.device, d.commandPool, 1, &cmd)
		}
	}
	for _, cmds := range [...]*[sagaLayers]VkCommandBuffer{&g.mlpCmd, &g.mlpInputCmd, &g.recurrentCmd, &g.recurrentInputCmd} {
		for _, cmd := range cmds {
			if cmd != 0 {
				vkFreeCommandBuffers(d.device, d.commandPool, 1, &cmd)
			}
		}
	}
	for _, cmd := range g.ordinaryCmd {
		if cmd != 0 {
			vkFreeCommandBuffers(d.device, d.commandPool, 1, &cmd)
		}
	}
	if g.ordinaryMapped != nil {
		vkUnmapMemory(d.device, g.ordinaryIO.memory)
	}
	d.mu.Unlock()
	for _, p := range []*ComputePipeline{g.quant, g.project, g.prompt, g.exactQuant, g.ordinary} {
		if p != nil {
			p.Release()
		}
	}
	for _, b := range []*Buffer{g.scratch, g.io, g.norms, g.ordinaryIO} {
		if b != nil {
			b.Release()
		}
	}
}

// UploadSAGA strips repeated half scales from a fixed-scale matrix.
// The 16-byte header keeps all rows aligned for vector loads.
func (t *Ternary) UploadSAGA(key string, data []byte) error {
	if len(data) == 0 || len(data)%18 != 0 || t.weights[key] != nil {
		return errors.New("invalid SAGA upload")
	}
	packed := make([]byte, 16+len(data)/18*16)
	copy(packed, data[:2])
	bitplanes := t.context.device.sagaSubgroup != 0
	for i, j := 0, 16; i < len(data); i, j = i+18, j+16 {
		if data[i] != packed[0] || data[i+1] != packed[1] {
			return errors.New("SAGA matrix has varying scales")
		}
		if bitplanes {
			sagaPackWeightBlock(packed[j:j+16], data[i+2:i+18])
		} else {
			copy(packed[j:j+16], data[i+2:i+18])
		}
	}
	if err := t.uploadWords(key, packed); err != nil {
		return err
	}
	t.compact[key] = true
	return nil
}

// PrepareSAGA records the fixed, verified 32-layer SAGA model's token step.
// Each layer supplies its forget, input, gate, output and two MLP matrix names.
func (t *Ternary) PrepareSAGA(norms []float32, names [sagaLayers][6]string) (err error) {
	if t.token != nil || len(norms) != sagaLayers*(9*sagaDim+6912) {
		return errors.New("invalid SAGA layer layout")
	}
	for _, layer := range names {
		for op, key := range layer {
			w := t.weights[key]
			size := sagaDim * sagaDim
			if op == 4 {
				size = sagaDim * 13824
			} else if op == 5 {
				size = sagaDim * 6912
			}
			if w == nil || w.size != uint64(size/4+16) {
				return fmt.Errorf("invalid SAGA matrix %s", key)
			}
		}
	}
	d := t.context.device
	g := new(tokenGraph)
	quantCode, promptCode, projectCode := sagaQuant, sagaPrompt, sagaProject
	if d.sagaSubgroup != 0 {
		quantCode, promptCode, projectCode = sagaQuantBits, sagaPromptBits, sagaProjectBits
	}
	defer func() {
		if err != nil {
			g.release(d)
		}
	}()
	if g.quant, err = d.createPipeline(quantCode, 2, 8); err != nil {
		return err
	}
	if g.prompt, err = d.createPipeline(promptCode, 2, 8); err != nil {
		return err
	}
	if g.project, err = d.createPipelineWithSets(projectCode, 2, 8, 192); err != nil {
		return err
	}
	if g.scratch, err = d.newStorageBuffer(sagaState+sagaStateSize, 1); err != nil {
		return err
	}
	if g.io, err = d.newReadback(sagaInputs + sagaStateSize); err != nil {
		return err
	}
	staging, err := d.NewBuffer(norms)
	if err != nil {
		return err
	}
	defer staging.Release()
	if g.norms, err = d.newStorageBuffer(uint64(len(norms)), 1); err != nil {
		return err
	}
	if err = d.copyWeight(staging, g.norms); err != nil {
		return err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	info := VkCommandBufferAllocateInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_ALLOCATE_INFO, CommandPool: d.commandPool, Level: VK_COMMAND_BUFFER_LEVEL_PRIMARY, CommandBufferCount: 1}
	begin := VkCommandBufferBeginInfo{SType: VK_STRUCTURE_TYPE_COMMAND_BUFFER_BEGIN_INFO}
	const transfer, read, write, compute = 0x1000, 0x800, 0x1000, VK_PIPELINE_STAGE_COMPUTE_SHADER_BIT
	const rw = VK_ACCESS_SHADER_READ_BIT | VK_ACCESS_SHADER_WRITE_BIT
	var cmd VkCommandBuffer
	barrier := func(from, to, src, dst uint32) {
		b := VkMemoryBarrier{SType: VK_STRUCTURE_TYPE_MEMORY_BARRIER, SrcAccessMask: src, DstAccessMask: dst}
		vkCmdPipelineBarrier(cmd, from, to, 0, 1, &b, 0, 0, 0, 0)
	}
	var in, out [SAGAMaxBatch]bufferCopy
	for i := range in {
		host, device := VkDeviceSize(i*sagaDim*4), VkDeviceSize(i*sagaStride*4)
		in[i] = bufferCopy{SrcOffset: host, DstOffset: device, Size: sagaDim * 4}
		out[i] = bufferCopy{SrcOffset: device, DstOffset: host, Size: sagaDim * 4}
	}
	bind := func(p *ComputePipeline, b *Buffer) (VkDescriptorSet, error) {
		var set VkDescriptorSet
		a := VkDescriptorSetAllocateInfo{SType: VK_STRUCTURE_TYPE_DESCRIPTOR_SET_ALLOCATE_INFO, DescriptorPool: p.descriptorPool, DescriptorSetCount: 1, PSetLayouts: &p.descriptorLayout}
		if r := vkAllocateDescriptorSets(d.device, &a, &set); r != VK_SUCCESS {
			return 0, fmt.Errorf("SAGA descriptors: %d", r)
		}
		var writes [2]VkWriteDescriptorSet
		var buffers [2]VkDescriptorBufferInfo
		for i, buf := range []*Buffer{g.scratch, b} {
			buffers[i] = VkDescriptorBufferInfo{Buffer: buf.buffer, Range: VkDeviceSize(buf.size)}
			writes[i] = VkWriteDescriptorSet{SType: VK_STRUCTURE_TYPE_WRITE_DESCRIPTOR_SET, DstSet: set, DstBinding: uint32(i), DescriptorCount: 1, DescriptorType: VK_DESCRIPTOR_TYPE_STORAGE_BUFFER, PBufferInfo: &buffers[i]}
		}
		vkUpdateDescriptorSets(d.device, 2, &writes[0], 0, 0)
		return set, nil
	}
	normSet, err := bind(g.quant, g.norms)
	if err != nil {
		return err
	}
	dispatch := func(p *ComputePipeline, set VkDescriptorSet, i, op int, rows, count uint32) {
		args := [2]uint32{uint32(i), uint32(op)}
		vkCmdBindPipeline(cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipeline)
		vkCmdBindDescriptorSets(cmd, VK_PIPELINE_BIND_POINT_COMPUTE, p.pipelineLayout, 0, 1, &set, 0, 0)
		vkCmdPushConstants(cmd, p.pipelineLayout, VK_SHADER_STAGE_COMPUTE_BIT, 0, 8, unsafe.Pointer(&args[0]))
		vkCmdDispatch(cmd, rows, count, 1)
		if p != g.project || op >= 2 {
			barrier(compute, compute, VK_ACCESS_SHADER_WRITE_BIT, rw)
		}
	}
	var sets [sagaLayers][6]VkDescriptorSet
	for i, layer := range names {
		for op, key := range layer {
			sets[i][op], err = bind(g.project, t.weights[key])
			if err != nil {
				return err
			}
		}
	}
	g.exactProjection = sets
	for index := range g.cmd {
		count := uint32(index + 1)
		quant := g.quant
		if count > 1 {
			quant = g.prompt
		}
		if r := vkAllocateCommandBuffers(d.device, &info, &g.cmd[index]); r != VK_SUCCESS {
			return fmt.Errorf("SAGA command allocation: %d", r)
		}
		cmd = g.cmd[index]
		if r := vkBeginCommandBuffer(cmd, &begin); r != VK_SUCCESS {
			return fmt.Errorf("SAGA command begin: %d", r)
		}
		vkCmdCopyBuffer(cmd, g.io.buffer, g.scratch.buffer, count, &in[0])
		barrier(transfer, compute, write, rw)
		for i, layer := range sets {
			for op, set := range layer {
				rows := uint32(sagaDim)
				if op == 4 {
					rows = 13824
				}
				// The first three projections share the residual; their outputs
				// are disjoint and first consumed together by the recurrent gate.
				if op == 0 {
					dispatch(quant, normSet, i, op, 3, count)
				} else if op >= 3 {
					if op == 3 && count > 1 {
						// Stage six advances all channels, with token count
						// encoded above the five layer bits.
						dispatch(quant, normSet, i+int(count)*sagaLayers, 6, sagaDim/128, 1)
					}
					dispatch(quant, normSet, i, op, 1, count)
				}
				if d.sagaSubgroup != 0 {
					rows = sagaGroups(rows, d.sagaSubgroup)
				}
				dispatch(g.project, set, i, op, rows, count)
			}
		}
		barrier(compute, transfer, VK_ACCESS_SHADER_WRITE_BIT, read)
		vkCmdCopyBuffer(cmd, g.scratch.buffer, g.io.buffer, count, &out[0])
		barrier(transfer, 0x4000, write, 0x2000) // host read
		if r := vkEndCommandBuffer(cmd); r != VK_SUCCESS {
			return fmt.Errorf("SAGA recording: %d", r)
		}
	}
	// State copies are separate recordings so a serialized continuation
	// only transfers its input and output vectors.
	for _, cmd := range []*VkCommandBuffer{&g.load, &g.save} {
		if r := vkAllocateCommandBuffers(d.device, &info, cmd); r != VK_SUCCESS {
			return fmt.Errorf("SAGA state allocation: %d", r)
		}
		if r := vkBeginCommandBuffer(*cmd, &begin); r != VK_SUCCESS {
			return fmt.Errorf("SAGA state begin: %d", r)
		}
		if cmd == &g.load {
			vkCmdCopyBuffer(*cmd, g.io.buffer, g.scratch.buffer, 1, &bufferCopy{SrcOffset: sagaInputs * 4, DstOffset: sagaState * 4, Size: sagaStateSize * 4})
		} else {
			vkCmdCopyBuffer(*cmd, g.scratch.buffer, g.io.buffer, 1, &bufferCopy{SrcOffset: sagaState * 4, DstOffset: sagaInputs * 4, Size: sagaStateSize * 4})
			b := VkMemoryBarrier{SType: VK_STRUCTURE_TYPE_MEMORY_BARRIER, SrcAccessMask: write, DstAccessMask: 0x2000}
			vkCmdPipelineBarrier(*cmd, transfer, 0x4000, 0, 1, &b, 0, 0, 0, 0)
		}
		if r := vkEndCommandBuffer(*cmd); r != VK_SUCCESS {
			return fmt.Errorf("SAGA state end: %d", r)
		}
	}
	t.token = g
	return nil
}

// SetSAGAExpert keeps the recorded descriptors and original scale intact.
// Caller holds exclusive sequence admission across swap, use and restore.
func (t *Ternary) SetSAGAExpert(codes []byte, norms []float32) error {
	w := t.weights["model.layers.31.mlp.down_proj"]
	if t.token == nil || w == nil || len(codes) != sagaDim*6912/4 || w.size != 16+uint64(len(codes)) || len(norms) != 9*sagaDim+6912 {
		return errors.New("invalid SAGA expert")
	}
	d := t.context.device
	t.token.ready = false
	upload := func(v []float32, dst *Buffer, offset uint64) error {
		src, e := d.NewBuffer(v)
		if e != nil {
			return e
		}
		defer src.Release()
		return d.copyWeightAt(src, dst, offset)
	}
	packed := codes
	if d.sagaSubgroup != 0 {
		packed = make([]byte, len(codes))
		for offset := 0; offset < len(codes); offset += 16 {
			sagaPackWeightBlock(packed[offset:offset+16], codes[offset:offset+16])
		}
	}
	if e := upload(unsafe.Slice((*float32)(unsafe.Pointer(&packed[0])), len(packed)/4), w, 16); e != nil {
		return e
	}
	if full := t.full["model.layers.31.mlp.down_proj"]; full != nil {
		layout := make([]byte, len(codes)/16*18)
		scale := t.fullScale["model.layers.31.mlp.down_proj"]
		copy(layout[:2], scale[:])
		for i, j := 0, 2; i < len(codes); i, j = i+16, j+18 {
			copy(layout[j:j+16], codes[i:i+16])
		}
		if uint64(len(layout)) != full.size {
			return errors.New("invalid SAGA expert full layout")
		}
		if e := upload(unsafe.Slice((*float32)(unsafe.Pointer(&layout[0])), len(layout)/4), full, 0); e != nil {
			return e
		}
	}
	return upload(norms, t.token.norms, uint64((sagaLayers-1)*len(norms)*4))
}

// SAGAStep replaces one to SAGAMaxBatch consecutive embedding vectors with
// their residuals in token order. Only an uninterrupted continuation
// of the same stream may pass nil to leave the state resident on the device.
func (t *Ternary) SAGAStep(x, state []float32) error {
	g := t.token
	if g == nil || len(x) == 0 || len(x) > sagaInputs || len(x)%sagaDim != 0 || (len(state) != sagaStateSize && !(state == nil && g.ready)) {
		return errors.New("invalid SAGA sequence")
	}
	d := t.context.device
	d.mu.Lock()
	defer d.mu.Unlock()
	g.ready = false
	var ptr unsafe.Pointer
	if r := vkMapMemory(d.device, g.io.memory, 0, VkDeviceSize(g.io.size), 0, &ptr); r != VK_SUCCESS {
		return fmt.Errorf("SAGA map: %d", r)
	}
	defer vkUnmapMemory(d.device, g.io.memory)
	data := unsafe.Slice((*float32)(ptr), sagaInputs+sagaStateSize)
	copy(data, x)
	copy(data[sagaInputs:], state)
	cmds := [3]VkCommandBuffer{g.load, g.cmd[len(x)/sagaDim-1], g.save}
	commands := cmds[:]
	if state == nil {
		commands = cmds[1:2]
	}
	if err := t.submit(commands); err != nil {
		return err
	}
	copy(x, data)
	copy(state, data[sagaInputs:])
	g.ready = true
	return nil
}
