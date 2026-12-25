package cypher

import (
	"context"
	"testing"
	"time"

	testfixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-1039 / N152-1062 fail-first public Cypher regressions.
//
// A transaction that has already observed its snapshot is not allowed to
// silently write a value derived from a source that a peer committed after
// that snapshot. When the writer blocks on a MERGE key/relationship identity
// (or an entity write lock) and the peer's commit changes the source, the
// writer must fail with the retryable storage conflict instead of writing the
// stale derived value without error. Snapshot isolation for readers and
// parallel clients is preserved: only the writer that observed the stale
// source is rejected.

func beginTransactionForStaleWriteTest(t *testing.T, ctx context.Context, store storage.Engine, label string) *StorageExecutor {
	t.Helper()
	exec := NewStorageExecutor(store)
	_, err := exec.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err, label)
	t.Cleanup(func() { _, _ = exec.Execute(context.Background(), "ROLLBACK", nil) })
	return exec
}

// newStaleSourceWriterFixture seeds the graph, begins the holder and waiter
// transactions, and pins the waiter's snapshot by reading n.x = 0 before the
// holder changes it.
func newStaleSourceWriterFixture(t *testing.T, ctx context.Context, seed []string) (*StorageExecutor, *StorageExecutor, *StorageExecutor, <-chan struct{}) {
	t.Helper()
	store, setup := newMergeRaceStore(t)
	waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
	for _, statement := range seed {
		_, err := setup.Execute(ctx, statement, nil)
		require.NoError(t, err, statement)
	}
	drainMergeKeyWaits(waits)

	waiter := beginTransactionForStaleWriteTest(t, ctx, store, "waiter")
	result, err := waiter.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows, "the waiter must observe the pre-commit snapshot x=0")
	holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
	return setup, waiter, holder, waits
}

// runStaleSourceWriterWait makes the holder publish its commit only after the
// waiter has blocked on the lock the holder owns, then waits for the waiter's
// MERGE to catch up to that commit.
func runStaleSourceWriterWait(t *testing.T, ctx context.Context, holder, waiter *StorageExecutor, holderStatements []string, waiterBlock string, waits <-chan struct{}) {
	t.Helper()
	for _, statement := range holderStatements {
		_, err := holder.Execute(ctx, statement, nil)
		require.NoError(t, err, statement)
	}

	done := make(chan error, 1)
	go func() {
		_, err := waiter.Execute(ctx, waiterBlock, nil)
		done <- err
	}()

	waited := false
	select {
	case <-waits:
		waited = true
	case err := <-done:
		_, _ = holder.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err, "the waiter MERGE ended before waiting on the holder's lock")
	case <-time.After(5 * time.Second):
		_, _ = holder.Execute(ctx, "COMMIT", nil)
		t.Fatal("timed out waiting for the waiter to block on the holder's lock")
	}

	_, err := holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	require.True(t, waited, "the waiter must block on the holder's lock")
	require.NoError(t, <-done, "the waiter MERGE must catch up to the holder's commit")
}

// requireStaleSourceWriteRejected requires a writer that derived a value from
// its stale snapshot to fail retryably at its write or commit. A silent commit
// of the stale value is the reported defect and fails the test with the
// committed stale state.
func requireStaleSourceWriteRejected(t *testing.T, ctx context.Context, setup, writer *StorageExecutor, staleWrite, observeQuery string) {
	t.Helper()
	_, setErr := writer.Execute(ctx, staleWrite, nil)
	if setErr != nil {
		require.ErrorIs(t, setErr, storage.ErrConflict, "a write derived from a stale source must be a retryable conflict")
		_, _ = writer.Execute(ctx, "ROLLBACK", nil)
		return
	}
	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	if commitErr == nil {
		observed, queryErr := setup.Execute(ctx, observeQuery, nil)
		require.NoError(t, queryErr)
		t.Fatalf("write derived from a stale source committed with no error; committed state: %v", observed.Rows)
	}
	require.ErrorIs(t, commitErr, storage.ErrConflict, "a write derived from a stale source must be a retryable conflict")
	_, _ = writer.Execute(ctx, "ROLLBACK", nil)
}

func TestStaleSourceDerivedWriteAfterMergeWaitReturnsConflict(t *testing.T) {
	ctx := context.Background()
	seed := []string{
		"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1}), (:Doc {id:'a'}), (:Doc {id:'b'}), (:Doc {id:'target'})",
		"MATCH (m:Doc {id:'m'}), (t:Doc {id:'target'}) CREATE (m)-[:COPY {copy:-1}]->(t)",
	}
	const (
		nodeStaleWrite  = "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) SET m.copy = n.x"
		nodeObserve     = "MATCH (m:Doc {id:'m'}) RETURN m.copy"
		edgeStaleWrite  = "MATCH (n:Doc {id:'n'}), (:Doc {id:'m'})-[r:COPY]->() SET r.copy = n.x"
		edgeObserve     = "MATCH (:Doc {id:'m'})-[r:COPY]->() RETURN r.copy"
		holderSetsX     = "MATCH (n:Doc {id:'n'}) SET n.x = 1"
		holderCreatesNd = "CREATE (:Doc {id:'key'})"
		nodeBlock       = "MERGE (k:Doc {id:'key'}) ON MATCH SET k.w = 1"
		holderCreatesEd = "MATCH (a:Doc {id:'a'}), (b:Doc {id:'b'}) MERGE (a)-[:KEY {id:'key'}]->(b)"
		edgeBlock       = "MATCH (a:Doc {id:'a'}), (b:Doc {id:'b'}) MERGE (a)-[r:KEY {id:'key'}]->(b)"
	)
	for _, tc := range []struct {
		name             string
		holderStatements []string
		waiterBlock      string
		staleWrite       string
		observe          string
		preservedState   [][]interface{}
	}{
		{
			name:             "node_created_key/node_write_target",
			holderStatements: []string{holderSetsX, holderCreatesNd},
			waiterBlock:      nodeBlock,
			staleWrite:       nodeStaleWrite,
			observe:          nodeObserve,
			preservedState:   [][]interface{}{{int64(-1)}},
		},
		{
			name:             "node_created_key/edge_write_target",
			holderStatements: []string{holderSetsX, holderCreatesNd},
			waiterBlock:      nodeBlock,
			staleWrite:       edgeStaleWrite,
			observe:          edgeObserve,
			preservedState:   [][]interface{}{{int64(-1)}},
		},
		{
			name:             "edge_created_key/node_write_target",
			holderStatements: []string{holderSetsX, holderCreatesEd},
			waiterBlock:      edgeBlock,
			staleWrite:       nodeStaleWrite,
			observe:          nodeObserve,
			preservedState:   [][]interface{}{{int64(-1)}},
		},
		{
			name:             "edge_created_key/edge_write_target",
			holderStatements: []string{holderSetsX, holderCreatesEd},
			waiterBlock:      edgeBlock,
			staleWrite:       edgeStaleWrite,
			observe:          edgeObserve,
			preservedState:   [][]interface{}{{int64(-1)}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setup, waiter, holder, waits := newStaleSourceWriterFixture(t, ctx, seed)
			runStaleSourceWriterWait(t, ctx, holder, waiter, tc.holderStatements, tc.waiterBlock, waits)
			requireStaleSourceWriteRejected(t, ctx, setup, waiter, tc.staleWrite, tc.observe)
			preserved, err := setup.Execute(ctx, tc.observe, nil)
			require.NoError(t, err)
			require.Equal(t, tc.preservedState, preserved.Rows, "the rejected stale writer must leave committed state unchanged")
		})
	}
}

func TestSameEntityCounterReadModifyWriteReturnsConflict(t *testing.T) {
	ctx := context.Background()

	t.Run("node/two_transactions", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'c', v:0})", nil)
		require.NoError(t, err)
		drainMergeKeyWaits(waits)

		first := beginTransactionForStaleWriteTest(t, ctx, store, "first")
		second := beginTransactionForStaleWriteTest(t, ctx, store, "second")
		for _, exec := range []*StorageExecutor{first, second} {
			result, err := exec.Execute(ctx, "MATCH (c:Doc {id:'c'}) RETURN c.v", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)
		}
		const update = "MATCH (c:Doc {id:'c'}) WITH c, c.v AS before SET c.v = before + 1"
		_, err = first.Execute(ctx, update, nil)
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, err := second.Execute(ctx, update, nil)
			done <- err
		}()
		select {
		case <-waits:
		case err := <-done:
			_, _ = first.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "the second counter writer ended before waiting on the first")
		case <-time.After(5 * time.Second):
			_, _ = first.Execute(ctx, "COMMIT", nil)
			t.Fatal("timed out waiting for the second counter writer to block")
		}
		_, err = first.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
		setErr := <-done
		requireStaleCounterRejected(t, ctx, setup, second, setErr, "MATCH (c:Doc {id:'c'}) RETURN c.v", int64(1))
	})

	t.Run("node/after_merge_key_wait", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'c', v:0}), (:Doc {id:'key'})", nil)
		require.NoError(t, err)
		drainMergeKeyWaits(waits)

		waiter := beginTransactionForStaleWriteTest(t, ctx, store, "waiter")
		result, err := waiter.Execute(ctx, "MATCH (c:Doc {id:'c'}) RETURN c.v", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)
		holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
		runStaleSourceWriterWait(t, ctx, holder, waiter, []string{
			"MATCH (c:Doc {id:'c'}) SET c.v = c.v + 1",
			"MERGE (k:Doc {id:'key'}) ON MATCH SET k.held = 1",
		}, "MERGE (k:Doc {id:'key'}) ON MATCH SET k.w = 1", waits)

		_, setErr := waiter.Execute(ctx, "MATCH (c:Doc {id:'c'}) WITH c, c.v AS before SET c.v = before + 1", nil)
		requireStaleCounterRejected(t, ctx, setup, waiter, setErr, "MATCH (c:Doc {id:'c'}) RETURN c.v", int64(1))
	})

	t.Run("relationship/two_transactions", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'a'})-[:COUNT {v:0}]->(:Doc {id:'b'})", nil)
		require.NoError(t, err)
		drainMergeKeyWaits(waits)

		first := beginTransactionForStaleWriteTest(t, ctx, store, "first")
		second := beginTransactionForStaleWriteTest(t, ctx, store, "second")
		for _, exec := range []*StorageExecutor{first, second} {
			result, err := exec.Execute(ctx, "MATCH (:Doc {id:'a'})-[r:COUNT]->() RETURN r.v", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)
		}
		const update = "MATCH (:Doc {id:'a'})-[r:COUNT]->() WITH r, r.v AS before SET r.v = before + 1"
		_, err = first.Execute(ctx, update, nil)
		require.NoError(t, err)

		done := make(chan error, 1)
		go func() {
			_, err := second.Execute(ctx, update, nil)
			done <- err
		}()
		select {
		case <-waits:
		case err := <-done:
			_, _ = first.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "the second relationship counter writer ended before waiting on the first")
		case <-time.After(5 * time.Second):
			_, _ = first.Execute(ctx, "COMMIT", nil)
			t.Fatal("timed out waiting for the relationship counter writer to block")
		}
		_, err = first.Execute(ctx, "COMMIT", nil)
		require.NoError(t, err)
		setErr := <-done
		requireStaleCounterRejected(t, ctx, setup, second, setErr, "MATCH (:Doc {id:'a'})-[r:COUNT]->() RETURN r.v", int64(1))
	})

	t.Run("relationship/after_merge_key_wait", func(t *testing.T) {
		store, setup := newMergeRaceStore(t)
		waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
		_, err := setup.Execute(ctx, "CREATE (:Doc {id:'a'})-[:COUNT {v:0}]->(:Doc {id:'b'}), (:Doc {id:'key'})", nil)
		require.NoError(t, err)
		drainMergeKeyWaits(waits)

		waiter := beginTransactionForStaleWriteTest(t, ctx, store, "waiter")
		result, err := waiter.Execute(ctx, "MATCH (:Doc {id:'a'})-[r:COUNT]->() RETURN r.v", nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(0)}}, result.Rows)
		holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
		runStaleSourceWriterWait(t, ctx, holder, waiter, []string{
			"MATCH (:Doc {id:'a'})-[r:COUNT]->() SET r.v = r.v + 1",
			"MERGE (k:Doc {id:'key'}) ON MATCH SET k.held = 1",
		}, "MERGE (k:Doc {id:'key'}) ON MATCH SET k.w = 1", waits)

		_, setErr := waiter.Execute(ctx, "MATCH (:Doc {id:'a'})-[r:COUNT]->() WITH r, r.v AS before SET r.v = before + 1", nil)
		requireStaleCounterRejected(t, ctx, setup, waiter, setErr, "MATCH (:Doc {id:'a'})-[r:COUNT]->() RETURN r.v", int64(1))
	})
}

// requireStaleCounterRejected requires a read-modify-write counter transaction
// that read its source before a peer committed to fail retryably instead of
// committing a lost update without error. On rejection the peer's committed
// increment (preserved) remains.
func requireStaleCounterRejected(t *testing.T, ctx context.Context, setup, writer *StorageExecutor, setErr error, observeQuery string, preserved int64) {
	t.Helper()
	if setErr == nil {
		_, commitErr := writer.Execute(ctx, "COMMIT", nil)
		if commitErr == nil {
			observed, queryErr := setup.Execute(ctx, observeQuery, nil)
			require.NoError(t, queryErr)
			t.Fatalf("read-modify-write counter committed with no error after observing a stale source; lost update committed state: %v", observed.Rows)
		}
		setErr = commitErr
	}
	require.ErrorIs(t, setErr, storage.ErrConflict, "a stale counter read must fail with a retryable conflict")
	_, _ = writer.Execute(ctx, "ROLLBACK", nil)
	observed, err := setup.Execute(ctx, observeQuery, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{preserved}}, observed.Rows, "the rejected writer must not overwrite the committed increment")
}

// TestStaleMutationSourceChangedAfterEvaluationBeforeCommitReturnsConflict
// proves the source guard survives through publication: the writer evaluates
// its mutation and records the source observation, a peer then commits a
// change to that source, and the writer's later COMMIT is rejected retryably.
func TestStaleMutationSourceChangedAfterEvaluationBeforeCommitReturnsConflict(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})", nil)
	require.NoError(t, err)

	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	_, err = writer.Execute(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) SET m.copy = n.x", nil)
	require.NoError(t, err)

	holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
	_, err = holder.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
	require.NoError(t, err)
	_, err = holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)

	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, commitErr, storage.ErrConflict, "a source committed after evaluation must reject publication")
	_, _ = writer.Execute(ctx, "ROLLBACK", nil)

	observed, err := setup.Execute(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) RETURN n.x, m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1), int64(-1)}}, observed.Rows, "the rejected writer must leave committed state unchanged")
}

func TestMutationSourceDependenciesDoNotGuardUnrelatedOrLiteralWrites(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name      string
		statement string
	}{
		{name: "unrelated_entity_write", statement: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) SET m.copy = n.x"},
		{name: "literal_write_after_read", statement: "MATCH (m:Doc {id:'m'}) SET m.copy = 99"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1}), (:Doc {id:'u', y:0})", nil)
			require.NoError(t, err)

			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			// A historical read of an entity the mutation value does not use must
			// not create a blanket read dependency.
			_, err = writer.Execute(ctx, "MATCH (u:Doc {id:'u'}) RETURN u.y", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, tc.statement, nil)
			require.NoError(t, err)

			_, err = setup.Execute(ctx, "MATCH (u:Doc {id:'u'}) SET u.y = 1", nil)
			require.NoError(t, err)
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "an unrelated entity write must not conflict with the mutation")

			expectedCopy := int64(0)
			if tc.name == "literal_write_after_read" {
				expectedCopy = 99
			}
			observed, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}), (u:Doc {id:'u'}) RETURN m.copy, u.y", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{expectedCopy, int64(1)}}, observed.Rows)
		})
	}
}

func TestMutationSourceAliasLineageRejectsStaleSnapshot(t *testing.T) {
	ctx := context.Background()
	seed := []string{"CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})"}
	for _, tc := range []struct {
		name  string
		query string
	}{
		{name: "with_scalar_alias", query: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, n.x AS before SET m.copy = before + 1"},
		{name: "with_map_projection", query: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, {x: n.x} AS payload SET m.copy = payload.x"},
		{name: "with_collect_alias", query: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, collect(n.x) AS xs SET m.copy = xs[0]"},
		{name: "unwind_list_alias", query: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, [n.x] AS xs UNWIND xs AS before SET m.copy = before"},
		{name: "unwind_direct_expression", query: "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) UNWIND [n.x] AS before SET m.copy = before"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setup, waiter, holder, _ := newStaleSourceWriterFixture(t, ctx, seed)
			_, err := holder.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
			require.NoError(t, err)
			_, err = holder.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			requireStaleSourceWriteRejected(t, ctx, setup, waiter, tc.query, "MATCH (m:Doc {id:'m'}) RETURN m.copy")
			preserved, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(-1)}}, preserved.Rows)
		})
	}
}

func TestDirectCounterSerialUpdatesRemainAllowed(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name   string
		seed   string
		update string
		verify string
	}{
		{name: "node", seed: "CREATE (:Doc {id:'c', v:0})", update: "MATCH (c:Doc {id:'c'}) SET c.v = c.v + 1", verify: "MATCH (c:Doc {id:'c'}) RETURN c.v"},
		{name: "relationship", seed: "CREATE (:Doc {id:'a'})-[:COUNT {v:0}]->(:Doc {id:'b'})", update: "MATCH (:Doc {id:'a'})-[r:COUNT]->() SET r.v = r.v + 1", verify: "MATCH (:Doc {id:'a'})-[r:COUNT]->() RETURN r.v"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newMergeRaceStore(t)
			waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
			_, err := setup.Execute(ctx, tc.seed, nil)
			require.NoError(t, err)
			drainMergeKeyWaits(waits)

			first := beginTransactionForStaleWriteTest(t, ctx, store, "first")
			second := beginTransactionForStaleWriteTest(t, ctx, store, "second")
			_, err = first.Execute(ctx, tc.update, nil)
			require.NoError(t, err)

			done := make(chan error, 1)
			go func() {
				_, err := second.Execute(ctx, tc.update, nil)
				done <- err
			}()
			select {
			case <-waits:
			case err := <-done:
				_, _ = first.Execute(ctx, "COMMIT", nil)
				require.NoError(t, err, "the second direct counter ended before waiting on the first")
			case <-time.After(5 * time.Second):
				_, _ = first.Execute(ctx, "COMMIT", nil)
				t.Fatal("timed out waiting for the second direct counter to block")
			}
			_, err = first.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			require.NoError(t, <-done, "a direct counter reads its write-locked target's current image")
			_, err = second.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "a direct counter must serialize on its target lock instead of conflicting")

			observed, err := setup.Execute(ctx, tc.verify, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(2)}}, observed.Rows)
		})
	}
}

func TestStaleMutationSourceRollbackAndRetry(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})", nil)
	require.NoError(t, err)

	waiter := beginTransactionForStaleWriteTest(t, ctx, store, "waiter")
	_, err = waiter.Execute(ctx, "MATCH (n:Doc {id:'n'}) RETURN n.x", nil)
	require.NoError(t, err)
	holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
	_, err = holder.Execute(ctx, "MATCH (n:Doc {id:'n'}) SET n.x = 1", nil)
	require.NoError(t, err)
	_, err = holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)

	const staleWrite = "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH m, n.x AS before SET m.copy = before"
	_, err = waiter.Execute(ctx, staleWrite, nil)
	require.NoError(t, err)
	_, commitErr := waiter.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, commitErr, storage.ErrConflict)

	// The rejected commit released the failed transaction's target lock and
	// source guard before the client retries on a fresh snapshot.
	_, err = setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) SET m.copy = 50", nil)
	require.NoError(t, err)
	retry := beginTransactionForStaleWriteTest(t, ctx, store, "retry")
	_, err = retry.Execute(ctx, staleWrite, nil)
	require.NoError(t, err)
	_, err = retry.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err, "a retry on a fresh snapshot must observe the committed source")
	observed, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, observed.Rows)
}

func TestMutationSourceProvenanceDoesNotEscapeResults(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Doc {id:'n', x:0}), (:Doc {id:'m', copy:-1})", nil)
	require.NoError(t, err)

	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	result, err := writer.Execute(ctx, "MATCH (n:Doc {id:'n'}), (m:Doc {id:'m'}) WITH n, m, n.x AS before SET m.copy = before RETURN *", nil)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"before", "m", "n"}, result.Columns)
	require.Len(t, result.Rows, 1)
	for _, column := range result.Columns {
		require.NotContains(t, column, "mutation_sources")
		require.NotContains(t, column, "\x00")
	}
	for _, value := range result.Rows[0] {
		node, isNode := value.(*storage.Node)
		if !isNode || node == nil {
			continue
		}
		for property := range node.Properties {
			require.NotContains(t, property, "mutation_sources")
			require.NotContains(t, property, "\x00")
		}
	}
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
}
