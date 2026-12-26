//go:build !cgovulkan

package vulkan

import (
	"encoding/binary"
	"slices"
	"testing"
)

func TestSAGAVulkanPairedProjection(t *testing.T) {
	if !IsAvailable() {
		t.Skip("Vulkan not available")
	}
	d, err := NewDevice(0)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Release()
	const cols = 128
	type testMode struct {
		name     string
		subgroup uint32
	}
	modes := []testMode{{"portable", 0}}
	if d.sagaSubgroup != 0 {
		modes = append(modes, testMode{"subgroup", d.sagaSubgroup})
	}
	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			d.sagaSubgroup = mode.subgroup
			projection, err := d.NewTernary(2*cols, 8)
			if err != nil {
				t.Fatal(err)
			}
			defer projection.Release()
			names, rows := [2]string{"first", "second"}, [2]int{3, 5}
			var x [2 * cols]float32
			for i := range x {
				x[i] = float32((i*53+i/cols*17)%256 - 128)
			}
			expected := [2][]float32{make([]float32, 8), make([]float32, 8)}
			for i, name := range names {
				weights := make([]byte, rows[i]*cols/64*18)
				for row := range rows[i] {
					for block := range cols / 64 {
						offset := (row*cols/64 + block) * 18
						binary.LittleEndian.PutUint16(weights[offset:], 0x3800) // scale 1/2
						for j := range 64 {
							col := block*64 + j
							ternary := (row*7+col*5+col/7+i)%3 - 1
							weights[offset+2+j%16] |= byte(ternary+1) << (2 * (j / 16))
							outRow := row + i*rows[0]
							expected[0][outRow] += float32(ternary) * x[col] * 0.5
							expected[1][outRow] += float32(ternary) * x[i*cols+col] * 0.5
						}
					}
				}
				if err := projection.UploadSAGA(name, weights); err != nil {
					t.Fatal(err)
				}
			}
			for i, input := range [][]float32{x[:cols], x[:], x[:cols], x[:]} {
				got, err := projection.MultiplyPair(names, input, rows, i%2 == 0)
				if err != nil || !slices.Equal(got, expected[i%2]) {
					t.Fatalf("pair %d: got %v, want %v, error %v", i, got, expected[i%2], err)
				}
			}
		})
	}
}
