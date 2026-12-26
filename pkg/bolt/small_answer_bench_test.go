package bolt

import (
	"fmt"
	"net"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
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
