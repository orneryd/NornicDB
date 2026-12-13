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
					open := func() (*storage.BadgerEngine, *storage.NamespacedEngine) {
						base, err := fixtureowner.TrackResult[*storage.BadgerEngine](b, storage.ErrStorageClosed)(storage.NewBadgerEngine(dir))
						require.NoError(b, err)
						b.Cleanup(func() { _ = base.Close() })
						return base, storage.NewNamespacedEngine(base, "pd")
					}
					base, store := open()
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
					_, store = open()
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
