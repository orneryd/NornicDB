package bolt

import (
	"context"
	"io"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	neo4jdriver "github.com/neo4j/neo4j-go-driver/v5/neo4j"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const mib = 1 << 20

// answerFixture is a server with a memory limit and what it holds: snapshots,
// reservations and goroutines.
type answerFixture struct {
	base     *storage.MemoryEngine
	server   *Server
	policy   *memory.Policy
	port     int
	readers  int64
	routines int
}

func newAnswerFixture(t *testing.T, limit int64, configure ...func(*Server)) *answerFixture {
	t.Helper()
	base := fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	manager := &mockDBManager{stores: map[string]storage.Engine{"nornic": storage.NewNamespacedEngine(base, "nornic")}, defaultDB: "nornic"}
	config := &Config{MaxConnections: 8, ReadBufferSize: 8192, WriteBufferSize: 8192}
	if len(configure) > 0 {
		config.RequireAuth, config.Authenticator = true, review1477BearerAuthenticator{}
	}
	f := &answerFixture{base: base, server: NewWithDatabaseManager(config, &mockExecutor{}, manager)}
	f.policy = memory.NewPolicy(limit, 0, time.Hour, func() (memory.Sample, error) {
		return memory.Sample{Used: 1, Ceiling: 1 << 40}, nil
	}, time.Now)
	require.NoError(t, f.policy.Refresh())
	f.server.SetMemoryPolicy(f.policy)
	for _, apply := range configure {
		apply(f.server)
	}
	f.port = serveBoltIntegrationServer(t, f.server)
	return f
}

// seed writes 3,000 items and records what the server holds at rest.
func (f *answerFixture) seed(t *testing.T) {
	t.Helper()
	for start := 0; start < 3000; start += 1000 {
		nodes := make([]*storage.Node, 1000)
		for index := range nodes {
			nodes[index] = &storage.Node{ID: storage.NodeID("nornic:" + time.Duration(start+index).String()), Labels: []string{"Item"},
				Properties: map[string]any{"k": int64(start + index)}}
		}
		require.NoError(t, f.base.BulkCreateNodes(context.Background(), nodes))
	}
	f.readers = f.base.ActiveReaders()
}

// rest runs a transaction whose answer ends within RUN, as every connection
// did before answers streamed, and records the goroutines that leaves.
func (f *answerFixture) rest(t *testing.T) {
	t.Helper()
	conn := openBoltTestConn(t, f.port)
	beginExplicitTransaction(t, conn, nil)
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "MATCH (n:Item) RETURN n.k AS k LIMIT 500"))
	require.Equal(t, "500 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
	require.NoError(t, conn.Close())
	for settled := 0; settled < 20; settled++ {
		time.Sleep(10 * time.Millisecond)
		if now := runtime.NumGoroutine(); now != f.routines {
			f.routines, settled = now, 0
		}
	}
}

func (f *answerFixture) requireNothingHeld(t *testing.T) {
	t.Helper()
	require.Eventually(t, func() bool { return f.base.ActiveReaders() == f.readers && f.policy.Reserved() == 0 }, 10*time.Second, 5*time.Millisecond,
		"snapshots %d, reserved %d", f.base.ActiveReaders(), f.policy.Reserved())
}

func (f *answerFixture) requireNoRoutineLeft(t *testing.T) {
	t.Helper()
	// Eventually's own goroutines count too, so the test polls itself.
	for deadline := time.Now().Add(10 * time.Second); runtime.NumGoroutine() > f.routines; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			stacks := make([]byte, mib)
			t.Fatalf("%d goroutines, %d at rest:\n%s", runtime.NumGoroutine(), f.routines, stacks[:runtime.Stack(stacks, true)])
		}
	}
}

const itemRead = "MATCH (n:Item) RETURN n.k AS k"

// openAnswerInTransaction begins a transaction, writes in it, and takes 10 rows
// of an answer of 3,001.
func openAnswerInTransaction(t *testing.T, conn net.Conn, metadata map[string]any) {
	t.Helper()
	beginExplicitTransaction(t, conn, metadata)
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "CREATE (:Item {k: -1})"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, itemRead))
	require.Equal(t, "10 SUCCESS more", openAnswerSay(t, conn, "PULL 10"))
}

// Whatever ends an open answer of an explicit transaction, its statement stops,
// and no snapshot, reservation or goroutine is left.
func TestInterruptedAnswerInATransaction(t *testing.T) {
	const items = "MATCH (n:Item) RETURN count(n) AS c"
	for _, tc := range []struct {
		name     string
		metadata map[string]any
		end      func(*testing.T, *answerFixture, net.Conn)
		count    int64
		closed   bool
	}{
		{name: "RESET", count: 3000, end: func(t *testing.T, _ *answerFixture, conn net.Conn) {
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
		}},
		{name: "ROLLBACK", count: 3000, end: func(t *testing.T, _ *answerFixture, conn net.Conn) {
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "ROLLBACK"))
		}},
		{name: "COMMIT", count: 3001, end: func(t *testing.T, _ *answerFixture, conn net.Conn) {
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
		}},
		{name: "a lost connection", count: 3000, closed: true, end: func(t *testing.T, _ *answerFixture, conn net.Conn) {
			require.NoError(t, conn.Close())
		}},
		{name: "a lost connection while rows are sent", count: 3000, closed: true, end: func(t *testing.T, _ *answerFixture, conn net.Conn) {
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "UNWIND range(1, 100000) AS i RETURN toString(i) + '"+strings.Repeat("x", 4000)+"' AS v"))
			require.NoError(t, SendPull(t, conn, map[string]any{"n": int64(-1)}))
			_, _, err := ReadMessage(conn)
			require.NoError(t, err)
			require.NoError(t, conn.Close())
		}},
		{name: "a timeout while the client is silent", metadata: map[string]any{"tx_timeout": int64(500)}, count: 3000, end: func(t *testing.T, f *answerFixture, conn net.Conn) {
			require.Eventually(t, func() bool { return f.base.ActiveReaders() == f.readers }, 10*time.Second, 5*time.Millisecond, "the snapshot waits for the client")
			require.Equal(t, "0 "+transactionTimedOutCode, openAnswerSay(t, conn, "PULL 10"))
			require.Equal(t, "0 IGNORED", openAnswerSay(t, conn, "PULL 10"))
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
		}},
		{name: "a timeout while the client does not read", metadata: map[string]any{"tx_timeout": int64(1500)}, count: 3000, end: func(t *testing.T, f *answerFixture, conn net.Conn) {
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "UNWIND range(1, 100000) AS i RETURN toString(i) + '"+strings.Repeat("x", 4000)+"' AS v"))
			require.NoError(t, SendPull(t, conn, map[string]any{"n": int64(-1)}))
			require.Eventually(t, func() bool { return f.base.ActiveReaders() == f.readers }, 10*time.Second, 5*time.Millisecond, "the snapshot waits for the client")
			records, _, failure := readBatch(t, conn)
			require.Equal(t, transactionTimedOutCode, failure)
			require.NotEmpty(t, records)
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
		}},
		{name: "TERMINATE TRANSACTIONS", count: 3000, end: func(t *testing.T, f *answerFixture, conn net.Conn) {
			other := openBoltTestConn(t, f.port)
			defer other.Close()
			var id string
			for _, row := range runBoltQueryWithParams(t, other, "SHOW TRANSACTIONS YIELD transactionId, currentQuery", nil) {
				if row[1] == itemRead {
					id = row[0].(string)
				}
			}
			require.NotEmpty(t, id, "the open answer's statement is listed")
			runBoltQueryWithParams(t, other, "TERMINATE TRANSACTIONS '"+id+"'", nil)
			require.Contains(t, openAnswerSay(t, conn, "PULL -1"), "Neo.ClientError.Transaction.Terminated")
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAnswerFixture(t, 1<<40)
			f.seed(t)
			f.rest(t)
			conn := openBoltTestConn(t, f.port)
			openAnswerInTransaction(t, conn, tc.metadata)
			require.Greater(t, f.base.ActiveReaders(), f.readers)
			tc.end(t, f, conn)
			f.requireNothingHeld(t)
			if tc.closed {
				conn = openBoltTestConn(t, f.port)
			}
			rows := runBoltQueryWithParams(t, conn, items, nil)
			require.Equal(t, tc.count, rows[0][0])
			require.NoError(t, conn.Close())
			f.requireNoRoutineLeft(t)
		})
	}
	t.Run("the server stops", func(t *testing.T) {
		f := newAnswerFixture(t, 1<<40)
		f.seed(t)
		conn := openBoltTestConn(t, f.port)
		openAnswerInTransaction(t, conn, nil)
		done := make(chan error, 1)
		go func() { done <- f.server.Close() }()
		select {
		case err := <-done:
			require.NoError(t, err)
		case <-time.After(20 * time.Second):
			t.Fatal("the server waits for the open answer")
		}
		f.requireNothingHeld(t)
	})
}

// A backup and other writers do not wait for a client that leaves its answer
// open, and the answer does not see what they write.
func TestOpenAnswerBesideBackupAndWriters(t *testing.T) {
	f := newAnswerFixture(t, 1<<40)
	f.seed(t)
	conn, other := openBoltTestConn(t, f.port), openBoltTestConn(t, f.port)
	beginExplicitTransaction(t, conn, nil)
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, itemRead))
	require.Equal(t, "10 SUCCESS more", openAnswerSay(t, conn, "PULL 10"))
	done := make(chan error, 1)
	go func() { done <- f.base.BackupTo(context.Background(), io.Discard) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(20 * time.Second):
		t.Fatal("the backup waits for the open answer")
	}
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, other, "UNWIND range(1, 100) AS i CREATE (:Item {k: -i})"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, other, "PULL -1"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, other, "MATCH (n:Item) WHERE n.k >= 2000 DELETE n"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, other, "PULL -1"))
	_, err := f.base.PruneMVCCVersions(context.Background(), storage.MVCCPruneOptions{})
	require.NoError(t, err)
	require.Equal(t, "2990 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))
	f.requireNothingHeld(t)
}

const largeRead = "UNWIND range(1, 20000) AS i RETURN toString(i) + $t AS v" // 200 MB with 10 KB

// A client that asks for a large answer and does not read on costs a few
// batches, in both kinds of transaction and for every fetch size.
func TestUnreadAnswerHoldsAFewBatches(t *testing.T) {
	params := map[string]any{"t": strings.Repeat("x", 10_000)}
	for _, explicit := range []bool{false, true} {
		for _, n := range []int64{-1, 10, 1000, 15000} {
			f := newAnswerFixture(t, 1<<40)
			conn := openBoltTestConn(t, f.port)
			before := heapInUse()
			if explicit {
				beginExplicitTransaction(t, conn, nil)
			}
			require.NoError(t, SendRun(t, conn, largeRead, params, nil))
			require.NoError(t, ReadSuccess(t, conn))
			require.NoError(t, SendPull(t, conn, map[string]any{"n": n}))
			for range 5 {
				kind, _, err := ReadMessage(conn)
				require.NoError(t, err)
				require.Equal(t, byte(MsgRecord), kind)
			}
			time.Sleep(200 * time.Millisecond)
			held := heapInUse() - before
			t.Logf("explicit %v, n=%d: %d KiB held", explicit, n, held>>10)
			require.Less(t, held, int64(24*mib))
			require.NoError(t, conn.Close())
			f.requireNothingHeld(t)
		}
	}
}

// heapInUse is what the process still refers to.
func heapInUse() int64 {
	var stats runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&stats)
	return int64(stats.HeapAlloc)
}

// The limit refuses an answer that is kept for the client, complete or as the rest of
// one that was being sent: the client gets the transient code, its transaction is rolled back, and nothing stays reserved.
func TestMemoryLimitRefusesAKeptAnswer(t *testing.T) {
	params := map[string]any{"t": strings.Repeat("x", 10_000)}
	const refused = "Neo.TransientError.General.MemoryPoolOutOfMemoryError"
	run := func(conn net.Conn, query string) string {
		require.NoError(t, SendRun(t, conn, query, params, nil))
		_, _, failure := readBatch(t, conn)
		return failure
	}
	f := newAnswerFixture(t, 16*mib)
	f.seed(t)
	conn := openBoltTestConn(t, f.port)

	// Rows that go out as they are made fit, whatever their number.
	beginExplicitTransaction(t, conn, nil)
	require.Empty(t, run(conn, largeRead))
	require.Equal(t, "20000 SUCCESS", openAnswerSay(t, conn, "PULL -1"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "COMMIT"))

	// One that is complete before its first row goes out does not.
	beginExplicitTransaction(t, conn, nil)
	require.Equal(t, refused, run(conn, "UNWIND range(1, 20000) AS i RETURN toString(i) + $t AS v ORDER BY v"))
	f.requireNothingHeld(t)
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))

	// The rest of an open answer has to fit when another statement follows.
	beginExplicitTransaction(t, conn, nil)
	require.Empty(t, run(conn, largeRead))
	require.Equal(t, "10 SUCCESS more", openAnswerSay(t, conn, "PULL 10"))
	require.Equal(t, refused, run(conn, "CREATE (:Item {k: -1})"))
	f.requireNothingHeld(t)
	require.Equal(t, "0 IGNORED", openAnswerSay(t, conn, "COMMIT"))
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
	require.Equal(t, int64(3000), runBoltQueryWithParams(t, conn, "MATCH (n:Item) RETURN count(n) AS c", nil)[0][0])
}

// A right that is withdrawn while rows go out ends the answer at the next
// batch, in one PULL as well as between two.
func TestRightWithdrawnWhileRowsGoOut(t *testing.T) {
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "db", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase, DatabaseID: "db-id"}},
			{ID: "traverse", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Item"}}},
			{ID: "read", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Types: []string{"Item"}, Properties: []string{"k"}}},
		},
		Assignments: map[string][]string{"reader": {"db", "traverse", "read"}},
	})
	require.NoError(t, err)
	const forbidden = "Neo.ClientError.Security.Forbidden"
	for _, explicit := range []bool{false, true} {
		var allowed atomic.Int64 // admissions that still see the first policy
		allowed.Store(1 << 40)
		f := newAnswerFixture(t, 1<<40, func(server *Server) {
			server.SetFineGrainedAdmission(func(context.Context, []string) (*auth.FineGrainedRequest, error) {
				fingerprint := "first"
				if allowed.Add(-1) < 0 {
					fingerprint = "second"
				}
				return &auth.FineGrainedRequest{Access: policy.ForRoles([]string{"reader"}), Fingerprint: fingerprint, HomeDatabaseName: "nornic", DatabaseID: func(string) string { return "db-id" }}, nil
			})
		})
		f.seed(t)
		conn := openBoltBearerTestConn(t, f.port)
		begin := func() {
			if explicit {
				beginExplicitTransaction(t, conn, nil)
			}
			require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, itemRead))
			require.Equal(t, "10 SUCCESS more", openAnswerSay(t, conn, "PULL 10"))
		}
		end := func() {
			f.requireNothingHeldAfter(t, conn)
			allowed.Store(1 << 40)
		}
		begin()
		allowed.Store(0)
		require.Equal(t, "0 "+forbidden, openAnswerSay(t, conn, "PULL 10"))
		end()

		begin()
		allowed.Store(2)
		require.NoError(t, SendPull(t, conn, map[string]any{"n": int64(-1)}))
		records, _, failure := readBatch(t, conn)
		require.Equal(t, forbidden, failure)
		require.NotEmpty(t, records)
		require.Less(t, len(records), 2990)
		end()
	}
}

func (f *answerFixture) requireNothingHeldAfter(t *testing.T, conn net.Conn) {
	t.Helper()
	require.Equal(t, "0 SUCCESS", openAnswerSay(t, conn, "RESET"))
	f.requireNothingHeld(t)
}

// The server's transaction timeout ends a transaction whose client leaves an
// answer open, as it ends an idle one.
func TestServerTransactionTimeoutEndsAnOpenAnswer(t *testing.T) {
	driver := startIdleEndBolt(t, time.Second)
	ctx := t.Context()
	_, err := idleEndRun(t, driver, "UNWIND range(1, 5000) AS i CREATE (:Item {k: i})", nil, time.Minute)
	require.NoError(t, err)
	session := driver.NewSession(ctx, neo4jdriver.SessionConfig{DatabaseName: "nornic", FetchSize: 10})
	defer session.Close(ctx)
	tx, err := session.BeginTransaction(ctx)
	require.NoError(t, err)
	_, err = tx.Run(ctx, "CREATE (:Doc {id: 'held'})", nil)
	require.NoError(t, err)
	result, err := tx.Run(ctx, itemRead, nil)
	require.NoError(t, err)
	require.True(t, result.Next(ctx))
	// Another client's write of the same key goes through once it has ended.
	for attempt := 0; ; attempt++ {
		if _, err = idleEndRun(t, driver, "MERGE (d:Doc {id: 'held'}) RETURN d.id", nil, 20*time.Second); err == nil {
			break
		}
		require.Less(t, attempt, 10, "the open answer holds the key: %v", err)
	}
	for result.Next(ctx) {
	}
	require.Error(t, result.Err())
	require.Contains(t, result.Err().Error(), "TransactionTimedOut")
}

// A client that keeps taking the rows of an answer is not idle, whether the
// rows are still being made or are all there, as after ORDER BY. Once it stops,
// the timeout ends the transaction.
func TestTakingRowsIsNotIdle(t *testing.T) {
	const timeout = time.Second
	driver := startIdleEndBolt(t, timeout)
	ctx := t.Context()
	_, err := idleEndRun(t, driver, "UNWIND range(1, 5000) AS i CREATE (:Item {k: i})", nil, time.Minute)
	require.NoError(t, err)
	for _, order := range []string{"", " ORDER BY k"} {
		read := func(rows int) (tx neo4jdriver.ExplicitTransaction, result neo4jdriver.ResultWithContext) {
			session := driver.NewSession(ctx, neo4jdriver.SessionConfig{DatabaseName: "nornic", FetchSize: 500})
			t.Cleanup(func() { _ = session.Close(ctx) })
			tx, err := session.BeginTransaction(ctx)
			require.NoError(t, err)
			_, err = tx.Run(ctx, "CREATE (:Read)", nil)
			require.NoError(t, err)
			result, err = tx.Run(ctx, "MATCH (n:Item) RETURN n.k AS k"+order, nil)
			require.NoError(t, err)
			for seen := 1; seen <= rows && result.Next(ctx); seen++ {
				if seen%500 == 0 {
					time.Sleep(timeout * 3 / 10)
				}
			}
			return tx, result
		}
		tx, result := read(5000)
		require.NoError(t, result.Err(), order)
		require.NoError(t, tx.Commit(ctx), "3 s of reading, never idle for the timeout of 1 s%s", order)

		tx, _ = read(500)
		time.Sleep(2 * timeout)
		require.ErrorContains(t, tx.Commit(ctx), "TransactionTimedOut", order)
	}
}
