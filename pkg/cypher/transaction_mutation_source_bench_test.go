package cypher

import (
	"context"
	"fmt"
	"testing"
)

func BenchmarkMutationSourceFreshCreateLineage(b *testing.B) {
	for _, count := range []int{32, 4096, 16384} {
		b.Run(fmt.Sprint(count), func(b *testing.B) {
			executor, _ := newTestExecutor(b)
			query := `UNWIND range(0,$last) AS i CREATE (n:SourceBench {x:i})
WITH n, n.x AS value SET n.copy=value RETURN count(*) AS made`
			params := map[string]any{"last": int64(count - 1)}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				result, err := executor.Execute(context.Background(), query, params)
				if err != nil {
					b.Fatal(err)
				}
				if len(result.Rows) != 1 || result.Rows[0][0] != int64(count) {
					b.Fatalf("unexpected result: %v", result.Rows)
				}
			}
		})
	}
}
