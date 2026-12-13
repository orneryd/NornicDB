package util

import "testing"

func TestReadCacheListOwnership(t *testing.T) {
	for _, list := range []any{make([]bool, 32), make([]float32, 8), make([]float64, 4), make([]int64, 4)} {
		value := map[string]any{"k": []any{list}}
		const containers = 48 + 32 + 1 + 24 + 16
		if got := EstimateCacheValueBytes(value); got != containers+24+32 {
			t.Errorf("cache cost for nested %T = %d, want %d", list, got, containers+24+32)
		}
		if got := EstimateValueBytes(value); got != containers+16 {
			t.Errorf("default cost for nested %T = %d, want %d", list, got, containers+16)
		}
	}
	for _, value := range []any{nil, int64(1), "str", []byte{1, 2}, []string{"a", "bc"}} {
		if EstimateCacheValueBytes(value) != EstimateValueBytes(value) {
			t.Errorf("unexpected cache-only charge for %T", value)
		}
	}
}
