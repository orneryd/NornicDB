package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The oracle constructs output from the input permutation's integer domain,
// independently of the database's comparison implementation.
func v155OrderDispatchInput(kind string) ([]interface{}, [][]interface{}) {
	const size = 1024
	value := func(i int) interface{} {
		switch kind {
		case "float":
			return float64(i) + 0.5
		case "string":
			return fmt.Sprintf("v%04d", i)
		default:
			return int64(i)
		}
	}
	input := make([]interface{}, size)
	for i := range input {
		input[i] = value((i * 73) % size)
	}
	want := make([][]interface{}, 10)
	for i := range want {
		want[i] = []interface{}{value(i + 2)}
	}
	return input, want
}

func TestV155OrderDispatchPublicControls(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, kind := range []string{"int64", "float", "string"} {
		t.Run(kind, func(t *testing.T) {
			input, want := v155OrderDispatchInput(kind)
			r, err := exec.Execute(t.Context(), "UNWIND $values AS item RETURN item ORDER BY item SKIP 2 LIMIT 10", map[string]interface{}{"values": input})
			require.NoError(t, err)
			require.Equal(t, want, r.Rows)
		})
	}
	input := []interface{}{int64(9007199254740993), int64(9007199254740992), int64(-9223372036854775808), int64(9223372036854775807), nil, int64(0), int64(0)}
	want := [][]interface{}{{int64(-9223372036854775808)}, {int64(0)}, {int64(0)}, {int64(9007199254740992)}, {int64(9007199254740993)}, {int64(9223372036854775807)}, {nil}}
	r, err := exec.Execute(t.Context(), "UNWIND $values AS item RETURN item ORDER BY item", map[string]interface{}{"values": input})
	require.NoError(t, err)
	require.Equal(t, want, r.Rows)
	// Equal values keep scan order through the full ordering and its window.
	r, err = exec.Execute(t.Context(), "UNWIND [{k:1,id:'a'},{k:0,id:'x'},{k:1,id:'b'},{k:1,id:'c'}] AS item RETURN item.id AS id ORDER BY item.k SKIP 1 LIMIT 2", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}, {"b"}}, r.Rows)
}

func BenchmarkV155OrderDispatchPublic(b *testing.B) {
	for _, kind := range []string{"int64", "float", "string"} {
		b.Run(kind, func(b *testing.B) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(b), "test"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
			input, want := v155OrderDispatchInput(kind)
			params := map[string]interface{}{"values": input}
			run := func() {
				r, err := exec.Execute(b.Context(), "UNWIND $values AS item RETURN item ORDER BY item SKIP 2 LIMIT 10", params)
				if err != nil || len(r.Rows) != 10 {
					b.Fatalf("bad result: %v %+v", err, r)
				}
				for i, row := range r.Rows {
					if row[0] != want[i][0] {
						b.Fatalf("row %d: %v != %v", i, row, want[i])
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

func TestV155NativeScalarDispatchBoundaries(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "native-dispatch"), QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, tc := range []struct {
		name  string
		input []interface{}
		want  [][]interface{}
	}{
		{"unicode_empty_prefix_and_nul", []interface{}{"é", "e", "", "🙂", "ea", "中", "\x00", "e"}, [][]interface{}{{""}, {"\x00"}, {"e"}, {"e"}, {"ea"}, {"é"}, {"中"}, {"🙂"}}},
		{"numeric_text_stays_text", []interface{}{"10", "9", "2", "02", "a"}, [][]interface{}{{"02"}, {"10"}, {"2"}, {"9"}, {"a"}}},
		{"temporal_text_stays_text", []interface{}{"P1D", "2020-01-02", "plain", "2020-01-01"}, [][]interface{}{{"2020-01-01"}, {"2020-01-02"}, {"P1D"}, {"plain"}}},
		{"mixed_scalar_ranks", []interface{}{"s", int64(2), nil, false, int64(1), true}, [][]interface{}{{"s"}, {false}, {true}, {int64(1)}, {int64(2)}, {nil}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := exec.Execute(t.Context(), "UNWIND $values AS item RETURN item ORDER BY item", map[string]interface{}{"values": tc.input})
			require.NoError(t, err)
			require.Equal(t, []string{"item"}, r.Columns)
			require.Equal(t, tc.want, r.Rows)
		})
	}
}
