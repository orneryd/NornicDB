package bolt

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/internal/auditcases"
	"github.com/orneryd/nornicdb/internal/auditdisk"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// lastAnswer notes what was on the disk when the latest answer left the server.
type lastAnswer struct {
	mu      sync.Mutex
	disk    *auditdisk.Disk
	durable string
}

type notedListener struct {
	net.Listener
	last *lastAnswer
}

type notedConn struct {
	net.Conn
	last *lastAnswer
}

func (l notedListener) Accept() (net.Conn, error) {
	conn, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return notedConn{conn, l.last}, nil
}

func (c notedConn) Write(p []byte) (int, error) {
	c.last.mu.Lock()
	c.last.durable = c.last.disk.Durable()
	c.last.mu.Unlock()
	return c.Conn.Write(p)
}

func (l *lastAnswer) seen() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.durable
}

// auditedServer serves executor over TCP. stop closes the client and the server.
func auditedServer(t *testing.T, logger *audit.Logger, disk *auditdisk.Disk, executor QueryExecutor) (conn net.Conn, last *lastAnswer, stop func()) {
	t.Helper()
	server := New(&Config{MaxConnections: 4, ReadBufferSize: 8192, WriteBufferSize: 8192, AuditLogger: logger}, executor)
	listener, err := net.Listen("tcp", boltIntegrationAddr(0))
	require.NoError(t, err)
	served := make(chan error, 1)
	last = &lastAnswer{disk: disk}
	go func() { served <- server.Serve(notedListener{listener, last}) }()
	conn = openBoltTestConn(t, listener.Addr().(*net.TCPAddr).Port)
	return conn, last, func() {
		_ = conn.Close() // again, if the client has left
		require.NoError(t, server.Close())
		require.NoError(t, <-served)
	}
}

// outcomes returns what the lines of query in the log say about its success.
func outcomes(t *testing.T, log, query string) (outcomes []bool) {
	t.Helper()
	sum := sha256.Sum256([]byte(query))
	hash := hex.EncodeToString(sum[:])
	for _, line := range strings.Split(log, "\n") {
		if strings.Contains(line, hash) {
			var event audit.Event
			require.NoError(t, json.Unmarshal([]byte(line), &event))
			outcomes = append(outcomes, event.Success)
		}
	}
	return outcomes
}

// A RUN has one line, it tells how the statement ended, and a line that has to be
// on the disk is there before the answer that tells the client the same.
func TestStatementOutcomeIsLoggedOnceWhenItIsKnown(t *testing.T) {
	kinds := []struct {
		name, call    string
		waits, alerts bool
	}{
		{name: "read"},
		{name: "read that raises an alert", waits: true, alerts: true},
		{name: "calls a procedure", call: "CALL dbms.components() YIELD name "},
	}
	results := []struct {
		name, tail   string
		large, fails bool
	}{
		{name: "small", tail: "RETURN i"},
		{name: "small, fails", tail: "RETURN 10 / (i - 5) AS x", fails: true},
		{name: "large", tail: "RETURN i", large: true},
		{name: "large, fails after rows were sent", tail: "RETURN 10 / (i - 2000) AS x", large: true, fails: true},
		{name: "large and whole", tail: "RETURN i ORDER BY i", large: true},
	}
	for _, kind := range kinds {
		for _, result := range results {
			for _, delivery := range []string{"pull", "pull in parts", "discard", "discard a part", "reset", "leave", "transaction"} {
				t.Run(kind.name+"/"+result.name+"/"+delivery, func(t *testing.T) {
					rows := 10
					if result.large {
						rows = 3000
					}
					query := fmt.Sprintf("UNWIND range(1, %d) AS i %s%s", rows, kind.call, result.tail)
					disk := auditdisk.New()
					config := audit.Config{Enabled: true, SyncWrites: true, LogPath: filepath.Join(t.TempDir(), "audit.log"),
						Logger: slog.New(slog.DiscardHandler), OpenFile: func(path string) (audit.File, error) { return disk.Open(path) }}
					if kind.alerts {
						config.AlertOnEvents = []audit.EventType{audit.EventDataRead}
					}
					logger, err := audit.NewLogger(config)
					require.NoError(t, err)
					alerts := 0
					logger.SetAlertCallback(func(audit.Event) { alerts++ })

					store := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
					var executor QueryExecutor = &cypherQueryExecutor{executor: cypher.NewStorageExecutor(store)}
					if delivery == "transaction" {
						executor = newTxCapableCypherQueryExecutor(store)
					}
					conn, last, stop := auditedServer(t, logger, disk, executor)

					atRun := ""
					succeeded := deliver(t, conn, query, delivery, func() { atRun = last.seen() })
					if kind.waits && (!result.large || strings.Contains(result.tail, "ORDER BY") || delivery == "transaction") {
						require.Equal(t, []bool{!result.fails}, outcomes(t, atRun, query), "the whole result is known at RUN: on the disk when its answer left")
					}
					// Whoever leaves in the middle of a large result ends the statement.
					if result.large && !strings.Contains(result.tail, "ORDER BY") && (delivery == "reset" || delivery == "leave") {
						succeeded = false
					}
					if kind.waits && delivery != "leave" {
						require.Equal(t, []bool{succeeded}, outcomes(t, last.seen(), query), "on the disk when the last answer left")
					}
					stop()
					require.NoError(t, logger.Close())
					require.Equal(t, []bool{succeeded}, outcomes(t, disk.Durable(), query))
					if kind.alerts {
						require.Equal(t, 1, alerts)
					}
				})
			}
		}
	}
}

// The statement can have finished while the client still has rows to fetch. What
// the client does then does not change how the statement ended.
func TestResultAbandonedAfterItsStatementFinished(t *testing.T) {
	const query = "UNWIND range(1, 1150) AS i RETURN i" // more than lazyResultThreshold
	for _, leave := range []bool{false, true} {
		disk := auditdisk.New()
		logger, err := audit.NewLogger(audit.Config{Enabled: true, SyncWrites: true, LogPath: filepath.Join(t.TempDir(), "audit.log"),
			Logger: slog.New(slog.DiscardHandler), OpenFile: func(path string) (audit.File, error) { return disk.Open(path) }})
		require.NoError(t, err)
		store := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
		conn, _, stop := auditedServer(t, logger, disk, &cypherQueryExecutor{executor: cypher.NewStorageExecutor(store)})
		requireNoError(t, SendRun(t, conn, query, nil, nil))
		_, _, failure := readBatch(t, conn)
		require.Empty(t, failure)
		// The server asks for one batch of 1,100 rows and gets the 149 that follow
		// the first 1,001 only when the statement has ended.
		_, success, failure := pullBatch(t, conn, map[string]any{"n": int64(1100)})
		require.Empty(t, failure)
		require.Equal(t, true, success["has_more"])
		if !leave {
			requireNoError(t, SendReset(t, conn))
			requireNoError(t, ReadSuccess(t, conn))
		}
		stop()
		require.NoError(t, logger.Close())
		require.Equal(t, []bool{true}, outcomes(t, disk.Durable(), query), "leave=%v", leave)
	}
}

// deliver runs query and reads its answers up to the one that ends the result. It
// returns whether the client was told that the statement succeeded. answered is
// called when RUN has its answer.
func deliver(t *testing.T, conn net.Conn, query, delivery string, answered func()) (succeeded bool) {
	t.Helper()
	if delivery == "transaction" {
		requireNoError(t, SendBegin(t, conn, nil))
		requireNoError(t, ReadSuccess(t, conn))
	}
	requireNoError(t, SendRun(t, conn, query, nil, nil))
	_, _, failure := readBatch(t, conn)
	answered()
	if failure != "" {
		return false
	}
	switch delivery {
	case "pull":
		_, _, failure = pullBatch(t, conn, map[string]any{"n": int64(-1)})
	case "pull in parts", "transaction":
		for more := true; more; {
			var success map[string]any
			_, success, failure = pullBatch(t, conn, map[string]any{"n": int64(700)})
			more = success["has_more"] == true
		}
	case "discard":
		sendDiscard(t, conn, -1)
		_, _, failure = readBatch(t, conn)
	case "discard a part":
		sendDiscard(t, conn, 5)
		var success map[string]any
		if _, success, failure = readBatch(t, conn); success["has_more"] == true {
			_, _, failure = pullBatch(t, conn, map[string]any{"n": int64(-1)})
		}
	case "reset":
		pullBatch(t, conn, map[string]any{"n": int64(5)})
		requireNoError(t, SendReset(t, conn))
		requireNoError(t, ReadSuccess(t, conn))
	case "leave":
		pullBatch(t, conn, map[string]any{"n": int64(5)})
		requireNoError(t, conn.Close())
	}
	return failure == ""
}

// The same rows as TestHTTPLinesSayWhatTheStoreSays. This server has no catalog,
// so most administration fails here, and changes nothing.
func TestBoltLinesSayWhatTheStoreSays(t *testing.T) {
	for _, strict := range []bool{false, true} {
		t.Run(fmt.Sprintf("strict=%v", strict), func(t *testing.T) {
			base := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			cypher.ClearUserProcedures()
			t.Cleanup(cypher.ClearUserProcedures)
			require.NoError(t, auditcases.RegisterProcedures(t.Context))
			executor := &cypherQueryExecutor{executor: cypher.NewStorageExecutor(storage.NewNamespacedEngine(base, "nornic"))}
			before, err := auditcases.ReadStored(t.Context(), base)
			require.NoError(t, err)
			seen := map[audit.Change]int{}
			for i, query := range auditcases.Statements {
				disk := auditdisk.New()
				logger, err := audit.NewLogger(audit.Config{Enabled: true, SyncWrites: true, SyncChanges: strict, LogPath: filepath.Join(t.TempDir(), "audit.log"),
					Logger: slog.New(slog.DiscardHandler), OpenFile: func(path string) (audit.File, error) { return disk.Open(path) }})
				require.NoError(t, err)
				conn, last, stop := auditedServer(t, logger, disk, executor)
				succeeded := deliver(t, conn, query, "pull", func() {})
				durable := last.seen()
				after, err := auditcases.ReadStored(t.Context(), base)
				require.NoError(t, err)
				change := before.Change(after)
				before = after
				seen[change]++
				stop()
				require.NoError(t, logger.Close())
				if auditcases.Waits(change, strict) {
					assert.Equal(t, []bool{succeeded}, outcomes(t, durable, query), "%d: %s: the answer came before the line was flushed", i, query)
				}
				assert.Equal(t, []bool{succeeded}, outcomes(t, disk.Durable(), query), "%d: %s", i, query)
				assert.Equal(t, change != audit.NoChange, strings.Contains(disk.Durable(), `"action":"statement_write"`), "%d: %s", i, query)
			}
			for _, change := range []audit.Change{audit.NoChange, audit.DataChange, audit.AdministrationChange} {
				require.NotZero(t, seen[change], "no statement with change %d", change)
			}
		})
	}
}
