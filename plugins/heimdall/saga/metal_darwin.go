//go:build darwin && cgo

package saga

/*
#cgo CFLAGS: -x objective-c -fobjc-arc
#cgo LDFLAGS: -framework Metal -framework Foundation
#include <stdlib.h>
void *saga_start(const char *source);
void saga_expert(void *,const void *,const void *);
void *saga_upload(void *device,const void *data,size_t bytes);
int saga_mul(void *device,void *weights,const void *x,void *y,unsigned cols,unsigned rows,unsigned count);
int saga_mul_recurrent(void *device,void *forget,void *input,void *gate,const void *x,void *y,unsigned count);
int saga_mul_pair(void *device,void *first,void *second,const void *x,void *y,unsigned cols,unsigned firstRows,unsigned secondRows);
void saga_drop(void *object);
void saga_profile(void *device,int enable,double *gpu,double *wait);
int saga_layer(void *,void *,void *,void *,void *,void *,void *,const void *);
int saga_token(void *,void *,void *,unsigned);
int saga_head(void *,void *,void *,unsigned);
int saga_logits(void *,void *,const void *,unsigned,void *);
*/
import "C"
import (
	_ "embed"
	"errors"
	"fmt"
	"unsafe"
)

//go:embed t64.metal
var metalSource string

type metalWeight struct {
	ptr  unsafe.Pointer
	size int
}
type metalProjector struct {
	device  unsafe.Pointer
	weights map[string]metalWeight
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
	m.batchHead = func(xs [][]float32) ([][]float32, error) {
		const stride = 2*width + 4
		input := make([]float32, len(xs)*stride)
		for i, x := range xs {
			a, scale := quantizedInput(x, m.norms["lm_head.norm"])
			z, d := m.heads.residual.centered(x)
			packed := input[i*stride : (i+1)*stride]
			var bias float32
			for j, v := range a {
				plane := (j >> 4) & 3
				packed[(j&^63)+4*(j&15)+plane] = v / float32(uint32(1)<<uint(2*plane))
				bias += v
			}
			copy(packed[width:], z)
			packed[2*width], packed[2*width+1], packed[2*width+2] = bias, scale, m.heads.scale/d
		}
		y := make([]float32, vocabSize*len(xs))
		if C.saga_logits(p.device, p.weights["lm_head"].ptr, unsafe.Pointer(&input[0]), C.uint(len(xs)), unsafe.Pointer(&y[0])) == 0 {
			return nil, errors.New("Metal vocabulary projection failed")
		}
		return logitRows(y, len(xs)), nil
	}
	m.outputHead = func(x []float32) ([]float32, error) {
		out, err := m.batchHead([][]float32{x})
		if err != nil {
			return nil, err
		}
		return out[0], nil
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
	return &metalProjector{d, make(map[string]metalWeight)}, nil
}
func (m *metalProjector) Upload(key string, data []byte) error {
	if m.device == nil || len(data) == 0 || len(data)%18 != 0 || m.weights[key].ptr != nil {
		return errors.New("invalid Metal T64 upload")
	}
	b := C.saga_upload(m.device, unsafe.Pointer(&data[0]), C.size_t(len(data)))
	if b == nil {
		return errors.New("Metal T64 allocation failed")
	}
	m.weights[key] = metalWeight{b, len(data)}
	return nil
}
func (m *metalProjector) Multiply(key string, x []float32, rows int) ([]float32, error) {
	return m.MultiplyFixedBatch(key, x, len(x), rows)
}

func (m *metalProjector) MultiplySharedPair(names [2]string, x []float32, rows [2]int) ([]float32, error) {
	cols := len(x)
	if cols < 64 || cols > 6912 || cols%64 != 0 {
		return nil, errors.New("invalid Metal paired projection input")
	}
	var weights [2]unsafe.Pointer
	for i, name := range names {
		b := m.weights[name]
		if rows[i] < 1 || rows[i] > vocabSize || b.ptr == nil || b.size != rows[i]*cols/64*18 {
			return nil, errors.New("invalid Metal paired projection weights")
		}
		weights[i] = b.ptr
	}
	y := make([]float32, rows[0]+rows[1])
	if C.saga_mul_pair(m.device, weights[0], weights[1], unsafe.Pointer(&x[0]), unsafe.Pointer(&y[0]),
		C.uint(cols), C.uint(rows[0]), C.uint(rows[1])) == 0 {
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
	if C.saga_mul(m.device, b.ptr, unsafe.Pointer(&x[0]), unsafe.Pointer(&y[0]), C.uint(cols), C.uint(rows), C.uint(count)) == 0 {
		return nil, errors.New("Metal projection failed")
	}
	return y, nil
}
func (m *metalProjector) Release() {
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
