package cypher

import (
	"fmt"
	"math"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type v155EqualitySigned int64
type v155EqualityUnsigned uint64

func v155EqualityCases() []struct {
	name         string
	left, right  any
	equal, known bool
} {
	return []struct {
		name         string
		left, right  any
		equal, known bool
	}{
		{"signed_equal", int64(7), int64(7), true, true},
		{"signed_adjacent_above_float_precision", int64(9007199254740993), int64(9007199254740992), false, true},
		{"unsigned_equal", uint64(math.MaxUint64), uint64(math.MaxUint64), true, true},
		{"mixed_sign", int64(-1), uint64(math.MaxUint64), false, true},
		{"mixed_integer_equal", int32(7), uint64(7), true, true},
		{"named_signed", v155EqualitySigned(math.MinInt64), int64(math.MinInt64), true, true},
		{"named_unsigned", v155EqualityUnsigned(math.MaxUint64), uint64(math.MaxUint64), true, true},
		{"integer_float_boundary", int64(9007199254740993), float64(9007199254740992), false, true},
		{"float_equal", float32(1.25), float64(1.25), true, true},
		{"nan", math.NaN(), math.NaN(), false, true},
		{"infinity", math.Inf(1), math.Inf(1), true, true},
		{"signed_zero", 0.0, math.Copysign(0, -1), true, true},
		{"numeric_text", int64(1), "1", false, true},
		{"text", "same", "same", false, false},
		{"null", nil, nil, false, false},
	}
}

func TestV155NumericEqualityReuseContract(t *testing.T) {
	for _, tc := range v155EqualityCases() {
		t.Run(tc.name, func(t *testing.T) {
			equal, known := cypherNumericEquality(tc.left, tc.right)
			require.Equal(t, tc.equal, equal)
			require.Equal(t, tc.known, known)
			// Symmetry includes which mixed inputs the numeric owner handles.
			equal, known = cypherNumericEquality(tc.right, tc.left)
			require.Equal(t, tc.equal, equal)
			require.Equal(t, tc.known, known)
		})
	}
}

func BenchmarkV155EqualityOwner(b *testing.B) {
	for _, tc := range v155EqualityCases() {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				equal, known := cypherNumericEquality(tc.left, tc.right)
				if equal != tc.equal || known != tc.known {
					b.Fatalf("equality=(%v,%v), want=(%v,%v)", equal, known, tc.equal, tc.known)
				}
			}
		})
	}
}

func v155EqualityPublicInput(kind string) ([]any, [][]any) {
	const size = 512
	pairs := make([]any, size)
	want := make([][]any, size)
	for i := range pairs {
		equal := i%3 == 0
		var left, right any
		switch kind {
		case "float":
			left, right = float64(i%257)+0.5, float64(i%257)+0.75
		case "mixed":
			integer := int64(9007199254740992 + i%256)
			left, right = integer, float64(integer)
			equal = integer%2 == 0
		case "text":
			left, right = fmt.Sprintf("v%03d", i%257), "different"
		default:
			left, right = int64(i%257), int64(i%257+1)
		}
		if equal && kind != "mixed" {
			right = left
		}
		pairs[i] = map[string]any{"left": left, "right": right}
		want[i] = []any{equal}
	}
	return pairs, want
}

const v155EqualityPublicQuery = "UNWIND $pairs AS pair RETURN pair.left = pair.right AS equal"

func TestV155EqualityPublicControls(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "equality"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, kind := range []string{"integer", "float", "mixed", "text"} {
		t.Run(kind, func(t *testing.T) {
			pairs, want := v155EqualityPublicInput(kind)
			result, err := exec.Execute(t.Context(), v155EqualityPublicQuery, map[string]any{"pairs": pairs})
			require.NoError(t, err)
			require.Equal(t, []string{"equal"}, result.Columns)
			require.Equal(t, want, result.Rows)
		})
	}
}

func BenchmarkV155EqualityPublic(b *testing.B) {
	for _, kind := range []string{"integer", "float", "mixed", "text"} {
		b.Run(kind, func(b *testing.B) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "equality"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
			pairs, want := v155EqualityPublicInput(kind)
			params := map[string]any{"pairs": pairs}
			run := func() {
				result, err := exec.Execute(b.Context(), v155EqualityPublicQuery, params)
				if err != nil {
					b.Fatal(err)
				}
				if len(result.Rows) != len(want) {
					b.Fatalf("rows=%d want=%d", len(result.Rows), len(want))
				}
				for i, row := range result.Rows {
					if len(row) != 1 || row[0] != want[i][0] {
						b.Fatalf("row %d: %#v want %#v", i, row, want[i])
					}
				}
			}
			run()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				run()
			}
			b.StopTimer()
			run()
		})
	}
}
