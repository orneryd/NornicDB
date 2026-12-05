//go:build darwin && cgo && !nometal

package search

import (
	"context"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"testing"

	"github.com/orneryd/nornicdb/pkg/math/vector"
)

func TestMetalQueryBufferReuseLifecycle(t *testing.T) {
	gpu, err := NewMetalHNSWBuildAccelerator()
	if err != nil {
		t.Skipf("Metal unavailable: %v", err)
	}
	defer gpu.Close()
	rng := rand.New(rand.NewSource(81))
	for _, dim := range []int{128, 1024, 128} {
		frontier := make([][]float32, 256)
		for i := range frontier {
			v := make([]float32, dim)
			for j := range v {
				v[j] = rng.Float32()*2 - 1
			}
			frontier[i] = vector.Normalize(v)
		}
		if err := gpu.Prepare(dim, 256); err != nil {
			t.Fatal(err)
		}
		if err := gpu.AppendInserted(frontier); err != nil {
			t.Fatal(err)
		}
		cpu := NewCPUHNSWBuildAccelerator()
		if err := cpu.Prepare(dim, 256); err != nil {
			t.Fatal(err)
		}
		var saved [][]uint32
		var snapshot [][]uint32
		for _, qn := range []int{1, 128, 32, 128, 1} {
			want, wd, err := cpu.CandidateSearch(context.Background(), frontier[:qn], frontier, 10)
			if err != nil {
				t.Fatal(err)
			}
			got, gd, err := gpu.CandidateSearchInserted(context.Background(), frontier[:qn], 10)
			if err != nil {
				t.Fatal(err)
			}
			if saved != nil && !reflect.DeepEqual(saved, snapshot) {
				t.Fatal("prior results mutated")
			}
			for q := range want {
				for k := range want[q] {
					if uint32(want[q][k]) != got[q][k] || math.Abs(float64(wd[q][k]-gd[q][k])) > 1e-5 {
						t.Fatal("candidate mismatch")
					}
				}
			}
			saved = got
			snapshot = make([][]uint32, len(got))
			for i := range got {
				snapshot[i] = append([]uint32(nil), got[i]...)
			}
		}
		cpu.Close()
	}
}

// BenchmarkMetalResidentQueryBuffer measures repeated query packing and scoring
// against resident vectors, excluding device setup and the frontier upload.
func BenchmarkMetalResidentQueryBuffer(b *testing.B) {
	for _, dim := range []int{128, 1024} {
		for _, queries := range []int{32, 128} {
			b.Run(fmt.Sprintf("dimensions=%d/queries=%d", dim, queries), func(b *testing.B) {
				gpu, err := NewMetalHNSWBuildAccelerator()
				if err != nil {
					b.Skipf("Metal unavailable: %v", err)
				}
				defer gpu.Close()
				if err := gpu.Prepare(dim, 2048); err != nil {
					b.Fatal(err)
				}
				frontier := make([][]float32, 2048)
				rng := rand.New(rand.NewSource(42))
				for i := range frontier {
					v := make([]float32, dim)
					for j := range v {
						v[j] = rng.Float32()*2 - 1
					}
					frontier[i] = vector.Normalize(v)
				}
				if err := gpu.AppendInserted(frontier); err != nil {
					b.Fatal(err)
				}
				if _, _, err := gpu.CandidateSearchInserted(context.Background(), frontier[:queries], 10); err != nil {
					b.Fatal(err)
				}
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					ids, _, err := gpu.CandidateSearchInserted(context.Background(), frontier[:queries], 10)
					if err != nil {
						b.Fatal(err)
					}
					if len(ids) != queries || len(ids[0]) != 10 {
						b.Fatal("incomplete candidate result")
					}
				}
			})
		}
	}
}
