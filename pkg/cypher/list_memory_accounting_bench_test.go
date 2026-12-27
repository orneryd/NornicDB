package cypher

import (
	"fmt"
	"github.com/stretchr/testify/require"
	"runtime"
	"testing"
)

func BenchmarkListMemoryAccounting(b *testing.B) {
	resetTransactionMemory(b)
	data := make([]interface{}, 50)
	for i := range data {
		data[i] = map[string]interface{}{"text": "sample", "vector": make([]float64, 64)}
	}
	for _, tc := range []struct {
		name, query string
		want        int64
	}{
		{"scalar", "RETURN reduce(a=0,x IN range(1,100)|a+x)", 5050},
		{"small_list", "RETURN size([x IN range(1,100)|x])", 100},
		{"nested_parameters", "RETURN size([i IN range(0,49)|[j IN range(0,49)|$data[j]]])", 50},
	} {
		b.Run(tc.name, func(b *testing.B) {
			executor := newTransactionMemoryExecutor(b)
			var params map[string]interface{}
			if tc.name == "nested_parameters" {
				params = map[string]interface{}{"data": data}
			}
			result, err := executor.Execute(b.Context(), tc.query, params)
			require.NoError(b, err)
			require.Equal(b, [][]interface{}{{tc.want}}, result.Rows)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_, err := executor.Execute(b.Context(), tc.query, params)
				if err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// The input graph is caller-owned and built outside timing. B/op therefore
// measures the statement's additional identity metadata, including map growth.
func BenchmarkListParameterIdentityMetadata(b *testing.B) {
	for _, count := range []int{10000, 100000} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			values := make([]interface{}, count)
			for i := range values {
				values[i] = fmt.Sprintf("value-%d", i)
			}
			params := map[string]interface{}{"values": values}
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			owner := withQueryParams(b.Context(), params)
			index := parameterReferenceValues(owner)
			runtime.GC()
			runtime.ReadMemStats(&after)
			retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
			require.Positive(b, retained)
			runtime.KeepAlive(owner)
			entries := len(index.identities)
			require.Equal(b, count+3, entries)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				owner := withQueryParams(b.Context(), params)
				index := parameterReferenceValues(owner)
				// A second lookup shares the immutable graph. No repeated input walk.
				cached := parameterReferenceValues(owner)
				if index != cached {
					b.Fatal("lost borrowed identities")
				}
				runtime.KeepAlive(owner)
			}
			b.StopTimer()
			b.ReportMetric(float64(entries), "references")
			b.ReportMetric(float64(retained)/float64(entries), "retained_B/ref")
		})
	}
}
