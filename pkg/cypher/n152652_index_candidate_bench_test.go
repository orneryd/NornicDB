package cypher

import (
	"context"
	"strconv"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// BenchmarkN152652IndexedCandidateRoutes measures 100 public lookups over a
// population that exposes the three related index-candidate declines.
func BenchmarkN152652IndexedCandidateRoutes(b *testing.B) {
	for _, shape := range []string{"unique", "mixed-label", "transaction", "transaction-covering-write"} {
		b.Run(shape, func(b *testing.B) {
			store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "n152652-bench-"+shape)
			ctx := context.Background()
			for index := 0; index < 1000; index++ {
				id := "v" + strconv.Itoa(index)
				if _, err := store.CreateNode(ctx, &storage.Node{ID: storage.NodeID(id), Labels: []string{"L"}, Properties: map[string]interface{}{"p": id}}); err != nil {
					b.Fatal(err)
				}
			}
			if shape == "mixed-label" {
				for index := 0; index < 1000; index++ {
					id := "other" + strconv.Itoa(index)
					if _, err := store.CreateNode(ctx, &storage.Node{ID: storage.NodeID(id), Labels: []string{"Other"}, Properties: map[string]interface{}{"p": id}}); err != nil {
						b.Fatal(err)
					}
				}
			}
			exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
			ddl := "CREATE INDEX l_p FOR (n:L) ON (n.p)"
			if shape == "unique" {
				ddl = "CREATE CONSTRAINT l_p_unique FOR (n:L) REQUIRE n.p IS UNIQUE"
			}
			if _, err := exec.Execute(ctx, ddl, nil); err != nil {
				b.Fatal(err)
			}
			query := "MATCH (n) WHERE n.p = $p RETURN count(n) AS c"
			if shape == "mixed-label" {
				query = "MATCH (n) WHERE n.p = $p AND (n:L OR n:M) RETURN count(n) AS c"
			}
			if shape == "transaction" || shape == "transaction-covering-write" {
				if _, err := exec.Execute(ctx, "BEGIN", nil); err != nil {
					b.Fatal(err)
				}
				b.Cleanup(func() { _, _ = exec.Execute(ctx, "ROLLBACK", nil) })
				if shape == "transaction-covering-write" {
					if _, err := exec.Execute(ctx, "CREATE (:L {p: 'new'})", nil); err != nil {
						b.Fatal(err)
					}
				}
			}
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				for index := 0; index < 100; index++ {
					id := "v" + strconv.Itoa(index)
					result, err := exec.Execute(ctx, query, map[string]interface{}{"p": id})
					if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(1) {
						b.Fatalf("lookup %d: result=%v, err=%v", index, result, err)
					}
				}
			}
		})
	}
}
