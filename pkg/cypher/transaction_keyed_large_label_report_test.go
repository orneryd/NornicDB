package cypher

import (
	"fmt"
	"os"
	"runtime/pprof"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The December24 report: an open transaction over 200k keyed
// Things while another client creates 8k Load nodes and updates 40k Others.
// Every sample owns a fresh store/read cut, so caches from an earlier query do
// not hide the cost. Fixed one-iteration serial benchmark runs are intentional.
func BenchmarkReportedLargeLabelKeyedTransaction(b *testing.B) {
	for _, changed := range []int{40000} {
		for _, form := range []struct{ name, statement string }{
			{"read", "MATCH (t:Thing {id:i}) RETURN count(t)"},
			{"match_set", "MATCH (t:Thing {id:i}) SET t.n=coalesce(t.n,0)+1 RETURN count(t)"},
			{"merge_set", "MERGE (t:Thing {id:i}) SET t.n=coalesce(t.n,0)+1 RETURN count(t)"},
		} {
			b.Run(fmt.Sprintf("other=%d/%s", changed, form.name), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					b.StopTimer()
					ctx := b.Context()
					engine, err := fixtureowner.OwnResult[*storage.BadgerEngine](b, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true}))
					require.NoError(b, err)
					store := storage.NewNamespacedEngine(engine, "report")
					setup := NewStorageExecutor(store)
					exec := func(query string) { _, err := setup.Execute(ctx, query, nil); require.NoError(b, err, query) }
					exec("CREATE CONSTRAINT thing_id FOR (n:Thing) REQUIRE n.id IS UNIQUE")
					exec("UNWIND range(0,199999) AS id CREATE (:Thing {id:id,n:0})")
					exec("UNWIND range(0,39999) AS id CREATE (:Other {id:id,n:0})")
					writer := NewStorageExecutor(store)
					b.Cleanup(func() { _, _ = writer.Execute(ctx, "ROLLBACK", nil) })
					_, err = writer.Execute(ctx, "BEGIN", nil)
					require.NoError(b, err)
					// The BEGIN boundary is captured even before the transaction's first row.
					exec("UNWIND range(0,7999) AS id CREATE (:Load {id:id})")
					for from := 0; from < changed; from += 2000 {
						exec(fmt.Sprintf("MATCH (o:Other) WHERE o.id >= %d AND o.id < %d SET o.n=1", from, from+2000))
					}
					var profile *os.File
					if prefix := os.Getenv("NORNICDB_KEYED_PHASE_PROFILE"); prefix != "" {
						profile, err = os.Create(prefix + "-" + form.name + ".cpu")
						require.NoError(b, err)
						require.NoError(b, pprof.StartCPUProfile(profile))
					}
					b.StartTimer()
					started := time.Now()
					result, err := writer.Execute(ctx, "UNWIND range(300,599) AS i "+form.statement, nil)
					elapsed := time.Since(started)
					b.StopTimer()
					if profile != nil {
						pprof.StopCPUProfile()
						require.NoError(b, profile.Close())
					}
					require.NoError(b, err)
					require.NotEmpty(b, result.Rows)
					total := int64(0)
					for _, row := range result.Rows {
						v, ok := row[0].(int64)
						require.True(b, ok)
						total += v
					}
					require.Equal(b, int64(300), total, "all300 keyed targets must survive unrelated churn")
					b.ReportMetric(float64(elapsed.Milliseconds()), "statement-ms")
					// Read back the actual values outside the timed/profiled phase:
					// matching 300 rows alone would not prove SET/MERGE wrote them.
					verified, err := writer.Execute(ctx, "UNWIND range(300,599) AS i MATCH(t:Thing{id:i}) RETURN count(t),sum(t.n)", nil)
					require.NoError(b, err)
					wantSum := int64(300)
					if form.name == "read" {
						wantSum = 0
					}
					require.Equal(b, [][]interface{}{{int64(300), wantSum}}, verified.Rows)
					_, err = writer.Execute(ctx, "ROLLBACK", nil)
					require.NoError(b, err)
					require.NoError(b, engine.Close())
					b.StartTimer()
				}
			})
		}
	}
}
