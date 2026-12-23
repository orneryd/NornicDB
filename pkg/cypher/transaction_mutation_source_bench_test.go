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

func BenchmarkMutationSourceReadOnlyGroups(b *testing.B) {
	executor, _ := newTestExecutor(b)
	query := "UNWIND range(1,4096) AS i WITH i AS key, count(*) AS n RETURN sum(n) AS total"
	if _, err := executor.Execute(context.Background(), query, map[string]any{"nonce": -1}); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := range b.N {
		result, err := executor.Execute(context.Background(), query, map[string]any{"nonce": i})
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 1 || result.Rows[0][0] != int64(4096) {
			b.Fatalf("unexpected result: %v", result.Rows)
		}
	}
}

func BenchmarkMutationSourceAggregateLineage(b *testing.B) {
	executor, _ := newTestExecutor(b)
	if _, err := executor.Execute(context.Background(), "UNWIND range(0,8191) AS i CREATE (:SourceAgg {x:i})", nil); err != nil {
		b.Fatal(err)
	}
	if _, err := executor.Execute(context.Background(), "CREATE (:SourceTarget {copy:-1})", nil); err != nil {
		b.Fatal(err)
	}
	query := "MATCH (n:SourceAgg), (t:SourceTarget) WITH t, sum(n.x) AS total SET t.copy=total RETURN t.copy"
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		result, err := executor.Execute(context.Background(), query, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 1 || result.Rows[0][0] != int64(8191*8192/2) {
			b.Fatalf("unexpected result: %v", result.Rows)
		}
	}
}
