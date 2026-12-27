//go:build darwin && cgo

package saga

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#cgo LDFLAGS: -framework Metal -framework Foundation -framework Accelerate
#include <stdlib.h>
void *saga_start(const char *source);
void saga_expert(void *,const void *,const void *);
void *saga_upload(void *device,const void *data,size_t bytes);
void *saga_upload_floats(void *device,const void *data,size_t bytes);
int saga_mul(void *device,void *weights,const void *x,void *y,unsigned cols,unsigned rows,unsigned count);
int saga_mul_recurrent(void *device,void *forget,void *input,void *gate,const void *x,void *y,unsigned count);
int saga_mul_pair(void *device,void *first,void *second,const void *x,void *y,unsigned cols,unsigned firstRows,unsigned secondRows,int shared);
void saga_drop(void *object);
void saga_profile(void *device,int enable,double *gpu,double *wait);
int saga_layer(void *,void *,void *,void *,void *,void *,void *,const void *);
int saga_token(void *,void *,void *,unsigned);
int saga_block(void *,void *,void *,unsigned,unsigned,unsigned,void *,void *);
int saga_sublayer(void *,void *,const void *,void *,unsigned);
int saga_hybrid_attention(void *,void *,const void *,void *,unsigned,void *,void *,unsigned,unsigned,const float *,float *);
void saga_beta(float *,const float *,const float *);
int saga_cpu_experts_available(void);
void saga_cpu_expert(const void *,const void *,void *,unsigned,unsigned,float);
int saga_head(void *,void *,void *,unsigned);
void *saga_logits(void *,void *,const void *,unsigned);
*/
import "C"
import (
	_ "embed"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unsafe"

	"github.com/x448/float16"
)

//go:embed t64.metal
var metalSource string

type metalWeight struct {
	ptr    unsafe.Pointer
	size   int
	expert []byte
	scale  float32
}
type metalProjector struct {
	device     unsafe.Pointer
	weights    map[string]metalWeight
	film       unsafe.Pointer
	conditions map[*elrPass]unsafe.Pointer
	cpuExperts bool
}

// Freeze buffer bindings once. Each layer has six packed matrices and
// nine width-sized vectors followed by the 6912-element down norm.
func (p *metalProjector) prepareToken(m *model) error {
	for i := range layers {
		b := fmt.Sprintf("model.layers.%d.", i)
		data, err := m.layerData(i)
		if err != nil {
			return err
		}
		w := func(k string) unsafe.Pointer { return p.weights[b+k].ptr }
		if C.saga_layer(p.device, w("attn.f_proj"), w("attn.i_proj"), w("attn.g_proj"), w("attn.o_proj"), w("mlp.gate_proj"), w("mlp.down_proj"), unsafe.Pointer(&data[0])) == 0 {
			return errors.New("Metal layer setup failed")
		}
	}
	m.promptBatch = 32
	m.tokenStep = func(x []float32, state *[layers][width]float32) error {
		count := C.uint(len(x) / width)
		var ok C.int
		if state == nil {
			ok = C.saga_token(p.device, unsafe.Pointer(&x[0]), nil, count)
		} else {
			ok = C.saga_token(p.device, unsafe.Pointer(&x[0]), unsafe.Pointer(&state[0][0]), count)
		}
		if ok == 0 {
			return errors.New("Metal token execution failed")
		}
		return nil
	}
	index := make([]int32, vocabSize)
	for i, id := range m.heads.ids {
		index[id] = int32(i + 1)
	}
	if C.saga_head(p.device, unsafe.Pointer(&m.heads.residual.weights[0]), unsafe.Pointer(&index[0]), C.uint(len(m.heads.ids))) == 0 {
		return errors.New("Metal dialogue head setup failed")
	}
	logits := func(input []float32, count int) ([]float32, error) {
		if count == 0 {
			return nil, errors.New("Metal vocabulary projection failed")
		}
		out := C.saga_logits(p.device, p.weights["lm_head"].ptr, unsafe.Pointer(&input[0]), C.uint(count))
		if out == nil {
			return nil, errors.New("Metal vocabulary projection failed")
		}
		return unsafe.Slice((*float32)(out), vocabSize*count), nil
	}
	headInput := make([]float32, headInputStride)
	m.transientHead = func(x []float32) ([]float32, error) {
		m.packHeadInput(headInput, x)
		return logits(headInput, 1)
	}
	m.outputHead = func(x []float32) ([]float32, error) {
		out, err := m.transientHead(x)
		return slices.Clone(out), err
	}
	m.batchHead = func(xs [][]float32) ([][]float32, error) {
		input := make([]float32, len(xs)*headInputStride)
		for i, x := range xs {
			m.packHeadInput(input[i*headInputStride:(i+1)*headInputStride], x)
		}
		out, err := logits(input, len(xs))
		if err != nil {
			return nil, err
		}
		return logitRows(slices.Clone(out), len(xs)), nil
	}
	return nil
}

func (p *metalProjector) prepareELR(m *model, _ bool) error {
	upload := func(data []float32) unsafe.Pointer {
		return C.saga_upload_floats(p.device, unsafe.Pointer(&data[0]), C.size_t(4*len(data)))
	}
	weights := make([]float32, 0, elrLayers*4*width*elrRank)
	for _, layer := range m.elr.passes[0][0].layers {
		for _, film := range layer {
			weights = append(weights, film.down...)
			weights = append(weights, film.up...)
		}
	}
	p.film = upload(weights)
	if p.film == nil {
		return errors.New("Metal ELR adapter allocation failed")
	}
	p.conditions = make(map[*elrPass]unsafe.Pointer, m.loops+1)
	data := make([]float32, elrLayers*2*(3*width+elrRank))
	for _, budget := range []int{1, m.loops} {
		for turn := range budget {
			pass := &m.elr.passes[budget-1][turn]
			if p.conditions[pass] != nil {
				continue
			}
			clear(data)
			for i, layer := range pass.layers {
				for j, film := range layer {
					if film.scale == nil {
						continue
					}
					row := data[(2*i+j)*(3*width+elrRank):]
					for k := range width {
						row[k], row[2*width+k] = 1+film.scale[k], 1+film.residual[k]
					}
					copy(row[width:2*width], film.shift)
					copy(row[3*width:], film.gate)
				}
			}
			p.conditions[pass] = upload(data)
			if p.conditions[pass] == nil {
				return errors.New("Metal ELR conditioning allocation failed")
			}
		}
	}
	// Generation serializes access to the backend, so both graph entry
	// points can reuse these pointer-free staging vectors.
	scratch := make([]float32, 4*width)
	m.layerInput = make([]float32, width)
	// A backbone sublayer's output is merged before another backbone
	// sublayer runs. The intervening expert matvecs use their own output.
	sublayerOut := make([]float32, width)
	attentionOut := make([]float32, hybridQueryWidth(0)+latentWidth)
	m.blockStep = func(start, end int, xs [][]float32, state *[layers][width]float32, pass *elrPass) error {
		condition := p.conditions[pass]
		if state == nil || (pass != nil && condition == nil) {
			return errors.New("Metal recurrent block has no state or conditioning")
		}
		data := xs[0]
		if len(xs) > 1 {
			if len(xs) > len(scratch)/width {
				return errors.New("Metal recurrent block batch exceeds its staging buffer")
			}
			data = scratch[:len(xs)*width]
			for i, x := range xs {
				copy(data[i*width:], x)
			}
		}
		if C.saga_block(p.device, unsafe.Pointer(&data[0]), unsafe.Pointer(&state[0][0]), C.uint(len(xs)),
			C.uint(start), C.uint(end), p.film, condition) == 0 {
			return errors.New("Metal recurrent block execution failed")
		}
		if len(xs) > 1 {
			for i, x := range xs {
				copy(x, data[i*width:(i+1)*width])
			}
		}
		return nil
	}
	m.sublayerStep = func(layer int, z []float32, state *[width]float32) ([]float32, error) {
		var staging unsafe.Pointer
		if state != nil {
			// A channel vector may be a field of a sequence containing Go
			// pointers. Pass independent, pointer-free storage to cgo.
			copy(scratch, state[:])
			staging = unsafe.Pointer(&scratch[0])
		}
		if C.saga_sublayer(p.device, unsafe.Pointer(&sublayerOut[0]), unsafe.Pointer(&z[0]), staging, C.uint(layer)) == 0 {
			return nil, errors.New("Metal hybrid backbone sublayer execution failed")
		}
		if state != nil {
			copy(state[:], scratch)
		}
		return sublayerOut, nil
	}
	m.hybridAttentionStep = func(layer int, z []float32, state *[width]float32, hybrid hybridLayer, rows [2]int) ([]float32, [2][]float32, error) {
		names := [2]string{hybrid.query, hybrid.kv}
		a, scale, err := m.quantizedHybridInput(names[0], z)
		if err != nil {
			return nil, [2][]float32{}, err
		}
		projections := attentionOut[:rows[0]+rows[1]]
		if a == nil {
			clear(projections)
			out, err := m.sublayerStep(layer, z, state)
			return out, splitHybridPair(projections, rows[0]), err
		}
		copy(scratch, state[:])
		if C.saga_hybrid_attention(p.device, unsafe.Pointer(&sublayerOut[0]), unsafe.Pointer(&z[0]), unsafe.Pointer(&scratch[0]), C.uint(layer),
			p.weights[names[0]].ptr, p.weights[names[1]].ptr, C.uint(rows[0]), C.uint(rows[1]), (*C.float)(&a[0]), (*C.float)(&projections[0])) == 0 {
			return nil, [2][]float32{}, errors.New("Metal hybrid attention execution failed")
		}
		copy(state[:], scratch)
		pair, err := rescaleHybridPair(names, projections, rows[0], [2]float32{scale, scale})
		return sublayerOut, pair, err
	}
	m.elr.betaMul = func(y, weights, x []float32) error {
		C.saga_beta((*C.float)(&y[0]), (*C.float)(&weights[0]), (*C.float)(&x[0]))
		return nil
	}
	return nil
}

func (m *metalProjector) SetSAGAExpert(codes []byte, norms []float32) error {
	if len(codes) != codeBytes || len(norms) != 9*width+6912 {
		return errRound
	}
	C.saga_expert(m.device, unsafe.Pointer(&codes[0]), unsafe.Pointer(&norms[0]))
	return nil
}

func openMetal() (projector, error) {
	src := C.CString(metalSource)
	defer C.free(unsafe.Pointer(src))
	d := C.saga_start(src)
	if d == nil {
		return nil, errors.New("SAGA Metal initialization failed")
	}
	return &metalProjector{device: d, weights: make(map[string]metalWeight), cpuExperts: C.saga_cpu_experts_available() != 0}, nil
}
func (m *metalProjector) Upload(key string, data []byte) error {
	if m.device == nil || len(data) == 0 || len(data)%18 != 0 || m.weights[key].ptr != nil {
		return errors.New("invalid Metal T64 upload")
	}
	b := C.saga_upload(m.device, unsafe.Pointer(&data[0]), C.size_t(len(data)))
	if b == nil {
		return errors.New("Metal T64 allocation failed")
	}
	weight := metalWeight{ptr: b, size: len(data)}
	if m.cpuExperts && strings.HasPrefix(key, "hybrid.") && strings.Contains(key, ".expert.") {
		weight.scale = float16.Frombits(le.Uint16(data)).Float32()
		weight.expert = make([]byte, len(data)/18*64)
		for i, j := 0, 0; i < len(data); i, j = i+18, j+64 {
			for k, packed := range data[i+2 : i+18] {
				for digit := range 4 {
					// Codes 0 and 1 represent -1 and 0; either larger code is +1.
					code := min((packed>>(2*digit))&3, 2)
					weight.expert[j+16*digit+k] = code - 1
				}
			}
		}
	}
	m.weights[key] = weight
	return nil
}
func (m *metalProjector) Multiply(key string, x []float32, rows int) ([]float32, error) {
	return m.MultiplyFixedBatch(key, x, len(x), rows)
}

func (m *metalProjector) MultiplyPair(names [2]string, x []float32, rows [2]int, shared bool) ([]float32, error) {
	cols := len(x)
	var share C.int
	if shared {
		share = 1
	} else if cols%2 == 0 {
		cols /= 2
	} else {
		return nil, errors.New("invalid Metal paired projection input")
	}
	if cols < 64 || cols > 6912 || cols%64 != 0 {
		return nil, errors.New("invalid Metal paired projection input")
	}
	var weights [2]metalWeight
	for i, name := range names {
		b := m.weights[name]
		if rows[i] < 1 || rows[i] > vocabSize || b.ptr == nil || b.size != rows[i]*cols/64*18 {
			return nil, errors.New("invalid Metal paired projection weights")
		}
		weights[i] = b
	}
	y := make([]float32, rows[0]+rows[1])
	if m.cpuExperts && cols <= width && len(weights[0].expert) != 0 && len(weights[1].expert) != 0 {
		second := x
		if !shared {
			second = x[cols:]
		}
		weights[0].projectExpert(x[:cols], y[:rows[0]])
		weights[1].projectExpert(second[:cols], y[rows[0]:])
		return y, nil
	}
	if C.saga_mul_pair(m.device, weights[0].ptr, weights[1].ptr, unsafe.Pointer(&x[0]), unsafe.Pointer(&y[0]),
		C.uint(cols), C.uint(rows[0]), C.uint(rows[1]), share) == 0 {
		return nil, errors.New("Metal paired projection failed")
	}
	return y, nil
}

func (m *metalProjector) MultiplyRecurrentInputs(names [3]string, x []float32, count int) ([]float32, error) {
	if count < 1 || count > 4 || len(x) != 3*count*width {
		return nil, errors.New("invalid Metal recurrent input batch")
	}
	var weights [3]unsafe.Pointer
	for i, name := range names {
		b := m.weights[name]
		if b.ptr == nil || b.size != width*width/64*18 {
			return nil, errors.New("invalid Metal recurrent input weights")
		}
		weights[i] = b.ptr
	}
	y := make([]float32, len(x))
	if C.saga_mul_recurrent(m.device, weights[0], weights[1], weights[2], unsafe.Pointer(&x[0]), unsafe.Pointer(&y[0]), C.uint(count)) == 0 {
		return nil, errors.New("Metal recurrent input projection failed")
	}
	return y, nil
}

func (m *metalProjector) MultiplyFixedBatch(key string, x []float32, cols, rows int) ([]float32, error) {
	b := m.weights[key]
	if b.ptr == nil || rows < 1 || rows > vocabSize || cols <= 0 || cols > 6912 || cols%64 != 0 ||
		len(x) == 0 || len(x)%cols != 0 || len(x)/cols > 4 || b.size != rows*cols/64*18 {
		return nil, errors.New("invalid Metal T64 dimensions")
	}
	count := len(x) / cols
	y := make([]float32, rows*count)
	if m.cpuExperts && cols <= width && count == 1 && len(b.expert) != 0 {
		b.projectExpert(x, y)
		return y, nil
	}
	if C.saga_mul(m.device, b.ptr, unsafe.Pointer(&x[0]), unsafe.Pointer(&y[0]), C.uint(cols), C.uint(rows), C.uint(count)) == 0 {
		return nil, errors.New("Metal projection failed")
	}
	return y, nil
}

func (w metalWeight) projectExpert(x, y []float32) {
	C.saga_cpu_expert(unsafe.Pointer(&w.expert[0]), unsafe.Pointer(&x[0]), unsafe.Pointer(&y[0]),
		C.uint(len(x)), C.uint(len(y)), C.float(w.scale))
}
func (m *metalProjector) Release() {
	for _, condition := range m.conditions {
		if condition != nil {
			C.saga_drop(condition)
		}
	}
	clear(m.conditions)
	if m.film != nil {
		C.saga_drop(m.film)
		m.film = nil
	}
	for _, b := range m.weights {
		C.saga_drop(b.ptr)
	}
	clear(m.weights)
	if m.device != nil {
		C.saga_drop(m.device)
		m.device = nil
	}
}

func (m *metalProjector) profile(enable bool) (float64, float64) {
	var gpu, wait C.double
	var on C.int
	if enable {
		on = 1
	}
	C.saga_profile(m.device, on, &gpu, &wait)
	return float64(gpu), float64(wait)
}
