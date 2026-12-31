package cypher

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Original report store and public queries; these are isolated native Badger
// databases, including the report's explicit write-behind variants.
func f4CurrentStore(t *testing.T, writeBehind bool, setup ...string) (storage.Engine, *StorageExecutor) {
	t.Helper()
	engine, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: writeBehind, WriteBehindInterval: 10 * time.Millisecond}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	store := storage.NewNamespacedEngine(engine, "test")
	exec := NewStorageExecutor(store)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	for _, q := range setup {
		_, err = exec.Execute(ctx, q, nil)
		require.NoError(t, err, q)
	}
	return store, exec
}

func f4CurrentRollback(exec *StorageExecutor) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, _ = exec.Execute(ctx, "ROLLBACK", nil)
}

// The existing native lock-wait hook covers the common schema lock registry,
// including entity locks. No sleep is used as evidence of a blocked writer.
func f4CurrentHeldWrite(t *testing.T, ctx context.Context, holder, writer *StorageExecutor, query string) error {
	t.Helper()
	waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 1)
	workCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	var writeErr error
	t.Cleanup(func() {
		cancel()
		f4CurrentRollback(holder)
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Error("writer did not finish after cancellation and holder rollback")
		}
	})
	go func() { defer close(done); _, writeErr = writer.Execute(workCtx, query, nil) }()
	select {
	case <-waits:
	case <-done:
		t.Fatalf("writer ended before reaching the held lock: %v", writeErr)
	case <-ctx.Done():
		t.Fatalf("waiting for actual native lock admission: %v", ctx.Err())
	}
	_, err := holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	select {
	case <-done:
		return writeErr
	case <-ctx.Done():
		t.Fatalf("writer did not finish after holder commit: %v", ctx.Err())
		return ctx.Err()
	}
}

func TestF4CurrentHolderRoutes(t *testing.T) {
	setup := []string{
		"CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE",
		"CREATE CONSTRAINT pair_key FOR (n:Pair) REQUIRE (n.a, n.b) IS NODE KEY",
		"CREATE (a:Doc {id:'n', x:0}), (m:Doc {id:'m', copy:-1}), (:Doc {id:'key', taken:0}), (:Free {id:'key', taken:0}), (:Pair {a:1, b:2, taken:0}), (a)-[:R {taken:0}]->(m)",
	}
	const count = "MATCH (m:Doc {id:'m'}) SET m.copy = COUNT { MATCH (:Counted {kind:'match'}) }"
	// All seven original routes remain: the four reported gaps and three
	// unique/node-key controls, each with all four async/wait configurations.
	for _, route := range []struct{ name, write, read string }{
		{"MERGE by a unique key", "MERGE (t:Doc {id:'key'}) SET t.taken = t.taken + 1", "MATCH (t:Doc {id:'key'}) RETURN t.taken"},
		{"MERGE by a unique key, ON MATCH SET", "MERGE (t:Doc {id:'key'}) ON MATCH SET t.taken = t.taken + 1", "MATCH (t:Doc {id:'key'}) RETURN t.taken"},
		{"MERGE by a node key of two properties", "MERGE (t:Pair {a:1, b:2}) SET t.taken = t.taken + 1", "MATCH (t:Pair) RETURN t.taken"},
		{"MERGE of a node without a unique key", "MERGE (t:Free {id:'key'}) SET t.taken = t.taken + 1", "MATCH (t:Free) RETURN t.taken"},
		{"MERGE of a relationship", "MATCH (a:Doc {id:'n'}), (b:Doc {id:'m'}) MERGE (a)-[r:R]->(b) SET r.taken = r.taken + 1", "MATCH ()-[r:R]->() RETURN r.taken"},
		{"MATCH and SET of a node", "MATCH (t:Doc {id:'key'}) SET t.taken = t.taken + 1", "MATCH (t:Doc {id:'key'}) RETURN t.taken"},
		{"MATCH and SET of a relationship", "MATCH ()-[r:R]->() SET r.taken = r.taken + 1", "MATCH ()-[r:R]->() RETURN r.taken"},
	} {
		for _, async := range []bool{false, true} {
			for _, waits := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/write-behind=%v/waits=%v", route.name, async, waits), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
					t.Cleanup(cancel)
					store, plain := f4CurrentStore(t, async, setup...)
					a := beginTransactionForStaleWriteTest(t, ctx, store, "a")
					_, err := a.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
					require.NoError(t, err)
					b := beginTransactionForStaleWriteTest(t, ctx, store, "b")
					for _, q := range []string{route.write, "CREATE (:Counted {kind:'match'})"} {
						_, err = b.Execute(ctx, q, nil)
						require.NoError(t, err, q)
					}
					var actionErr error
					if waits {
						actionErr = f4CurrentHeldWrite(t, ctx, b, a, route.write)
					} else {
						_, err = b.Execute(ctx, "COMMIT", nil)
						require.NoError(t, err)
						_, actionErr = a.Execute(ctx, route.write, nil)
					}
					stage := "write"
					if actionErr == nil {
						stage = "count"
						_, actionErr = a.Execute(ctx, count, nil)
					}
					// Always try COMMIT: ignoring a statement error must not publish its
					// earlier keyed write or a partially derived value.
					_, commitErr := a.Execute(ctx, "COMMIT", nil)
					copied, readErr := plain.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
					require.NoError(t, readErr)
					taken, readErr := plain.Execute(ctx, route.read, nil)
					require.NoError(t, readErr)
					t.Logf("stage=%s action=%v commit=%v copy=%v taken=%v", stage, actionErr, commitErr, copied.Rows, taken.Rows)
					if actionErr != nil || commitErr != nil {
						if actionErr != nil {
							require.ErrorIs(t, actionErr, storage.ErrConflict)
							require.Error(t, commitErr, "ignored write error must poison transaction")
						} else {
							require.True(t, errors.Is(commitErr, storage.ErrConflict), "%v", commitErr)
						}
						require.Equal(t, [][]any{{int64(-1)}}, copied.Rows)
						require.Equal(t, [][]any{{int64(1)}}, taken.Rows, "only peer's increment may publish")
						return
					}
					require.Equal(t, [][]any{{int64(1)}}, copied.Rows, "never commit an outdated count")
					require.Equal(t, [][]any{{int64(2)}}, taken.Rows, "both completed increments publish once")
				})
			}
		}
	}
}
