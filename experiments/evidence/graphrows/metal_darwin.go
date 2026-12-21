//go:build graphmetal && cgo

package graphrows

/*
#cgo LDFLAGS: -framework Metal -framework Foundation
#include <stdlib.h>
typedef struct GRBackend GRBackend;
GRBackend *grOpen(const char*,const void*,size_t,char*);
void grClose(GRBackend*);
const char *grName(GRBackend*);
int grRun(GRBackend*,unsigned*,unsigned,float*,float*,char*);
*/
import "C"

import (
	"context"
	_ "embed"
	"fmt"
	"sync"
	"unsafe"
)

//go:embed graphrows.metal
var source string

type metalBackend struct {
	mu     sync.RWMutex
	device *C.GRBackend
}

func init() {
	openAccelerator = func(m *model) (accelerator, error) { return newMetal(m) }
}

func newMetal(m *model) (*metalBackend, error) {
	code := C.CString(source)
	defer C.free(unsafe.Pointer(code))
	var reason [2048]C.char
	p := C.grOpen(code, unsafe.Pointer(&m.packed[0]), C.size_t(len(m.packed)), &reason[0])
	if p == nil {
		return nil, fmt.Errorf("open Metal: %s", C.GoString(&reason[0]))
	}
	return &metalBackend{device: p}, nil
}
func (b *metalBackend) name() string {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.device == nil {
		return ""
	}
	n := C.grName(b.device)
	defer C.free(unsafe.Pointer(n))
	return C.GoString(n)
}
func (b *metalBackend) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.device != nil {
		C.grClose(b.device)
		b.device = nil
	}
}
func (b *metalBackend) run(ctx context.Context, ids []int, history *state) ([]float32, error) {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.device == nil || len(ids) == 0 || len(ids) > 512 {
		return nil, fmt.Errorf("closed device or invalid Metal prompt")
	}
	tokens := make([]C.uint, len(ids))
	for j, id := range ids {
		if id < 0 || id >= classes {
			return nil, fmt.Errorf("invalid token")
		}
		tokens[j] = C.uint(id)
	}
	var h *C.float
	if history != nil {
		h = (*C.float)(unsafe.Pointer(&history[0][0]))
	}
	var reason [2048]C.char
	scores := make([]float32, classes)
	if C.grRun(b.device, &tokens[0], C.uint(len(tokens)), h, (*C.float)(unsafe.Pointer(&scores[0])), &reason[0]) == 0 {
		return nil, fmt.Errorf("Metal execution failed: %s", C.GoString(&reason[0]))
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return scores, nil
}
