package bolt

import (
	"fmt"
	"net"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/observability"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// BenchmarkBoltSmallAnswer times RUN and PULL of 1, 10 and 100 rows, in
// auto-commit and in an open explicit transaction, as a driver sends them,
// without and with an application memory limit.
func BenchmarkBoltSmallAnswer(b *testing.B) {
	store := storage.NewNamespacedEngine(fixtureowner.Own(b, fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	server, port := startBoltIntegrationServer(b, store, boltIntegrationExplicitTx)
	conn, err := net.Dial("tcp", boltIntegrationAddr(port))
	benchMust(b, err)
	b.Cleanup(func() { _ = conn.Close() })
	benchMust(b, PerformHandshake(conn))
	exchange := func(messages ...[]byte) {
		for _, message := range messages {
			benchMust(b, SendMessage(conn, message))
		}
		for range messages {
			benchReadUntilSummary(b, conn)
		}
	}
	exchange(BuildHelloMessage(nil))
	pull := BuildPullMessage(map[string]any{"n": int64(1000)})
	exchange(BuildRunMessage("UNWIND range(0, 99) AS i CREATE (:Item {k: i, name: 'item ' + toString(i)})", nil, nil), pull)
	policy := memory.NewPolicy(1<<30, 0, time.Hour, func() (memory.Sample, error) { return memory.Sample{Used: 1, Ceiling: 1 << 40}, nil }, time.Now)
	benchMust(b, policy.Refresh())
	for mode := range 4 {
		explicit, limited := mode%2 == 1, mode >= 2
		if mode == 2 {
			server.SetMemoryPolicy(policy)
		}
		for _, rows := range []int64{1, 10, 100} {
			kind := "auto-commit"
			if explicit {
				kind = "transaction"
			}
			if limited {
				kind += ", limited"
			}
			b.Run(fmt.Sprintf("%s/%d", kind, rows), func(b *testing.B) {
				if explicit {
					exchange(BuildBeginMessage(nil))
					defer exchange(BuildCommitMessage())
				}
				run := int64(0)
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					run++ // its own parameters, so the result cache does not answer
					exchange(BuildRunMessage("MATCH (n:Item) WHERE n.k < $n RETURN n.k AS k, n.name AS name, $run AS run", map[string]any{"n": rows, "run": run}, nil), pull)
				}
			})
		}
	}
}

// BenchmarkBoltCachedAnswer times the same question again and again, which the
// result cache answers, and questions with new parameters, whose answers it keeps.
// The cache's own counter of hits says which of the two it was.
func BenchmarkBoltCachedAnswer(b *testing.B) {
	store := storage.NewNamespacedEngine(fixtureowner.Own(b, fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	executor := cypher.NewStorageExecutor(store)
	metrics := observability.NewCacheMetrics(prometheus.NewRegistry())
	executor.SetCacheMetrics(metrics)
	hits := func() float64 { return testutil.ToFloat64(metrics.Hits.WithLabelValues("query_result")) }
	port := serveBoltIntegrationServer(b, New(&Config{MaxConnections: 4, ReadBufferSize: 8192, WriteBufferSize: 8192}, &cypherQueryExecutor{executor: executor}))
	conn, err := net.Dial("tcp", boltIntegrationAddr(port))
	benchMust(b, err)
	b.Cleanup(func() { _ = conn.Close() })
	benchMust(b, PerformHandshake(conn))
	exchange := func(messages ...[]byte) {
		for _, message := range messages {
			benchMust(b, SendMessage(conn, message))
		}
		for range messages {
			benchReadUntilSummary(b, conn)
		}
	}
	exchange(BuildHelloMessage(nil))
	pull := BuildPullMessage(map[string]any{"n": int64(1000)})
	exchange(BuildRunMessage("UNWIND range(0, 99) AS i CREATE (:Item {k: i, name: 'item ' + toString(i)})", nil, nil), pull)
	run := int64(0)
	for _, repeated := range []bool{true, false} {
		for _, rows := range []int64{1, 10, 100} {
			name := "kept"
			if repeated {
				name = "hit"
			}
			b.Run(fmt.Sprintf("%s/%d", name, rows), func(b *testing.B) {
				ask := func() {
					exchange(BuildRunMessage("MATCH (n:Item) WHERE n.k < $n RETURN n.k AS k, n.name AS name, $run AS run", map[string]any{"n": rows, "run": run}, nil), pull)
				}
				run++
				ask()
				before, asked := hits(), 0
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					if !repeated {
						run++
					}
					ask()
					asked++
				}
				b.StopTimer()
				want := 0
				if repeated {
					want = asked
				}
				if got := int(hits() - before); got != want {
					b.Fatalf("%d of %d answers came from the cache, want %d", got, asked, want)
				}
			})
		}
	}
}

// BenchmarkBoltSmallRead times RUN and PULL of the small reads that servers get
// most: by key, with a condition that every node or none meets, and a few groups.
// Without and with an application memory limit.
func BenchmarkBoltSmallRead(b *testing.B) {
	store := storage.NewNamespacedEngine(fixtureowner.Own(b, fixtureowner.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	server, port := startBoltIntegrationServer(b, store, boltIntegrationExplicitTx)
	conn, err := net.Dial("tcp", boltIntegrationAddr(port))
	benchMust(b, err)
	b.Cleanup(func() { _ = conn.Close() })
	benchMust(b, PerformHandshake(conn))
	exchange := func(messages ...[]byte) {
		for _, message := range messages {
			benchMust(b, SendMessage(conn, message))
		}
		for range messages {
			benchReadUntilSummary(b, conn)
		}
	}
	exchange(BuildHelloMessage(nil))
	pull := BuildPullMessage(map[string]any{"n": int64(1000)})
	exchange(BuildRunMessage("CREATE INDEX FOR (n:Item) ON (n.k)", nil, nil), pull)
	exchange(BuildRunMessage("UNWIND range(0, 499) AS i CREATE (:Item {k: i, g: i % 5, name: 'item ' + toString(i)})", nil, nil), pull)
	policy := memory.NewPolicy(1<<30, 0, time.Hour, func() (memory.Sample, error) { return memory.Sample{Used: 1, Ceiling: 1 << 40}, nil }, time.Now)
	benchMust(b, policy.Refresh())
	for _, limited := range []bool{false, true} {
		kind := "unlimited"
		if limited {
			server.SetMemoryPolicy(policy)
			kind = "limited"
		}
		for _, read := range []struct{ name, query string }{
			{"key", "MATCH (n:Item {k: $k}) RETURN n.name AS name, $run AS run"},
			{"key, WHERE", "MATCH (n:Item) WHERE n.k = $k RETURN n.name AS name, $run AS run"},
			{"100 rows by key", "MATCH (n:Item) WHERE n.k >= 100 AND n.k < 200 RETURN n.name AS name, $run AS run"},
			{"scan, all pass", "MATCH (n:Item) WHERE n.g >= 0 RETURN n.name AS name, $run AS run"},
			{"scan, none passes", "MATCH (n:Item) WHERE n.g > 5 RETURN n.name AS name, $run AS run"},
			{"groups", "MATCH (n:Item) RETURN n.g AS g, count(*) AS c, $run AS run"},
			{"collect", "MATCH (n:Item) WHERE n.g = 1 RETURN collect(n.name) AS names, $run AS run"},
		} {
			b.Run(kind+"/"+read.name, func(b *testing.B) {
				run := int64(0)
				b.ReportAllocs()
				b.ResetTimer()
				for b.Loop() {
					run++
					exchange(BuildRunMessage(read.query, map[string]any{"k": run % 500, "run": run}, nil), pull)
				}
			})
		}
	}
}
