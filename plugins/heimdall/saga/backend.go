package saga

import (
	"math"
	"runtime"
	"sync"
)

// The backbone uses one FP16 absmean scale per projection, repeated in
// each T64 block. CPU and GPU both accumulate the scaled 64-element sums.
type cpu map[string][]byte

func (c cpu) Upload(name string, data []byte) error { c[name] = data; return nil }
func (c cpu) Release()                              { clear(c) }
func (c cpu) Multiply(name string, x []float32, rows int) ([]float32, error) {
	data := c[name]
	half := le.Uint16(data)
	scale := float32(math.Ldexp(float64(1024+half&1023), int(half>>10)-25))
	out := make([]float32, rows)
	stride := len(x) / 64 * 18
	workers := min(runtime.GOMAXPROCS(0), rows)
	var wg sync.WaitGroup
	for worker := range workers {
		wg.Go(func() {
			for row := worker * rows / workers; row < (worker+1)*rows/workers; row++ {
				p := row * stride
				var sum float32
				for i := 0; i < len(x); i += 64 {
					var dot float32
					for j, b := range data[p+2 : p+18] {
						dot += float32(int(b&3)-1)*x[i+j] + float32(int((b>>2)&3)-1)*x[i+j+16] + float32(int((b>>4)&3)-1)*x[i+j+32] + float32(int(b>>6)-1)*x[i+j+48]
					}
					sum += dot * scale
					p += 18
				}
				out[row] = sum
			}
		})
	}
	wg.Wait()
	return out, nil
}
