package cypher

import (
	"fmt"
	"runtime"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func openRelationshipIndexStore(b testing.TB, dir string) (*storage.BadgerEngine, *storage.NamespacedEngine) {
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](b, storage.ErrStorageClosed)(storage.NewBadgerEngine(dir))
	require.NoError(b, err)
	b.Cleanup(func() { _ = base.Close() })
	return base, storage.NewNamespacedEngine(base, "pd")
}

// BenchmarkRelationshipIndexRestart measures declaration and first use after
// reopening the same population, then times repeated lookups. Run one benchmark
// process at a time with -benchtime=50x. Heap deltas include storage caches.
func BenchmarkRelationshipIndexRestart(b *testing.B) {
	b.Cleanup(relationshipEqualityParsers[0].setup())
	for _, copies := range []int{1, 3} {
		for _, explicit := range []bool{false, true} {
			for _, declared := range []bool{false, true} {
				b.Run(fmt.Sprintf("copies=%d/tx=%t/index=%t", copies, explicit, declared), func(b *testing.B) {
					dir := b.TempDir()
					base, store := openRelationshipIndexStore(b, dir)
					seed := populateRelationshipEqualityCountedFixture(b, store, 2048)
					ctx := b.Context()
					for n := 1; n < copies; n++ {
						require.NoError(b, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(fmt.Sprint("copy", n)), Type: "PD_RELATION", StartNode: "n73", EndNode: "n128561", Properties: map[string]interface{}{"id": "r289999"}}))
					}
					var build time.Duration
					if declared {
						start := time.Now()
						_, err := seed.exec.Execute(ctx, relationshipEqualityOrdinaryIndexDeclaration, nil)
						build = time.Since(start)
						require.NoError(b, err)
					}
					require.NoError(b, base.Close())
					_, store = openRelationshipIndexStore(b, dir)
					exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
					if explicit {
						ctx = beginRelationshipEqualityTransaction(b, exec)
					}
					params := map[string]interface{}{"id": "r289999"}
					read := func() {
						result, err := exec.Execute(ctx, "MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=$id RETURN r.id,a.id,b.id", params)
						if err != nil || len(result.Rows) != copies {
							b.Fatalf("read: %v, %v", result, err)
						}
						for _, row := range result.Rows {
							if len(row) != 3 || row[0] != "r289999" || row[1] != "n73" || row[2] != "n128561" {
								b.Fatalf("wrong row: %v", row)
							}
						}
					}
					heap := func() int64 {
						runtime.GC()
						var m runtime.MemStats
						runtime.ReadMemStats(&m)
						return int64(m.HeapAlloc)
					}
					before := heap()
					start := time.Now()
					read()
					cold := time.Since(start)
					b.ReportAllocs()
					b.ResetTimer()
					for i := 0; i < b.N; i++ {
						read()
					}
					b.StopTimer()
					retained := heap() - before
					runtime.KeepAlive(exec)
					b.ReportMetric(float64(retained)/1024, "KiB-retained")
					b.ReportMetric(float64(cold.Microseconds()), "us-cold")
					b.ReportMetric(float64(build.Microseconds()), "us-declare")
				})
			}
		}
	}
}

// A first MERGE after reopening must distinguish a cold index from a miss.
// Reopen again after updating both an existing and a new relationship to
// check the persisted population independently of the writer's caches.
func TestRelationshipIndexColdMerge(t *testing.T) {
	for _, parser := range relationshipEqualityParsers {
		t.Run(parser.name, func(t *testing.T) {
			t.Cleanup(parser.setup())
			for _, indexed := range []bool{false, true} {
				t.Run(fmt.Sprintf("indexed=%t", indexed), func(t *testing.T) {
					dir := t.TempDir()
					base, store := openRelationshipIndexStore(t, dir)
					var declarations []string
					if indexed {
						declarations = []string{relationshipEqualityOrdinaryIndexDeclaration}
					}
					populateRelationshipEqualityCountedFixture(t, store, 4096, declarations...)
					require.NoError(t, base.Close())
					base, store = openRelationshipIndexStore(t, dir)
					exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
					run := func(query, id string) [][]any {
						t.Helper()
						res, err := exec.Execute(t.Context(), query, map[string]any{"id": id})
						require.NoError(t, err)
						return res.Rows
					}
					const merge = "MATCH (a:PDGraphNode {id:'n73'}), (b:PDGraphNode {id:'n128561'}) MERGE (a)-[r:PD_RELATION {id:$id}]->(b) ON MATCH SET r.action='matched' ON CREATE SET r.action='created' RETURN r.action"
					require.Equal(t, [][]any{{"matched"}}, run(merge, "r289999"))
					require.Equal(t, [][]any{{"created"}}, run(merge, "new"))
					require.NoError(t, base.Close())
					_, store = openRelationshipIndexStore(t, dir)
					exec = NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
					const read = "MATCH (a)-[r:PD_RELATION]->(b) WHERE r.id=$id RETURN a.id,b.id,r.action"
					require.Equal(t, [][]any{{"n73", "n128561", "matched"}}, run(read, "r289999"))
					require.Equal(t, [][]any{{"n73", "n128561", "created"}}, run(read, "new"))
					require.Empty(t, run(read, "missing"))
					if indexed {
						lookup, _, _, err := declaredRelationshipEquality(t.Context(), store, "PD_RELATION", map[string]any{"id": "r289999"})
						require.NoError(t, err)
						require.NotNil(t, lookup)
					}
				})
			}
		})
	}
}
