package cypher

import (
	"context"
	"testing"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// S54 regressions: an explicit transaction admits a row through its BEGIN
// snapshot, a peer transaction commits the row's entity, and only then does
// the first transaction run its update. The write lock hands the update the
// peer's committed image (NOR-213). A row whose written entity was refreshed
// must then keep passing the admission that bound it, or be dropped: a
// statement that reads the committed image matches no such row.

// stagedOpenRevTransactions seeds one :OpenRev node at revision 1 and begins an
// explicit transaction for each of two executors over one store, as two
// sessions of one server hold them.
func stagedOpenRevTransactions(t *testing.T, namespace string) (context.Context, *StorageExecutor, *StorageExecutor) {
	t.Helper()
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, namespace)
	first := NewStorageExecutor(store)
	second := NewStorageExecutor(store)
	ctx := context.Background()
	_, err := first.Execute(ctx, "CREATE (:OpenRev {id: 'key', revision: 1, writers: 0})", nil)
	require.NoError(t, err)
	for _, executor := range []*StorageExecutor{first, second} {
		_, err = executor.Execute(ctx, "BEGIN", nil)
		require.NoError(t, err)
	}
	t.Cleanup(func() {
		for _, executor := range []*StorageExecutor{first, second} {
			if executor.txContext != nil && executor.txContext.active {
				_, _ = executor.handleRollback(context.Background(), nil)
			}
		}
	})
	return ctx, first, second
}

// commitFirstUpdate runs the first transaction's update and commits it, so the
// second transaction's statement runs only after that commit.
func commitFirstUpdate(t *testing.T, ctx context.Context, first *StorageExecutor, update string, params map[string]interface{}) {
	t.Helper()
	firstResult, err := first.Execute(ctx, update, params)
	require.NoError(t, err)
	require.Len(t, firstResult.Rows, 1, "the first transaction's updated row")
	_, err = first.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
}

// requireOpenRev asserts the committed revision and writers of the seeded node.
func requireOpenRev(t *testing.T, ctx context.Context, exec *StorageExecutor, revision, writers int64) {
	t.Helper()
	final, err := exec.Execute(ctx, "MATCH (n:OpenRev {id: 'key'}) RETURN n.revision, n.writers", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{revision, writers}}, final.Rows)
}

// TestGuardedRevisionAfterFirstCommit is the S54 case as reported: the second
// transaction's guarded update runs after the first one committed their shared
// node. Its BEGIN snapshot still shows revision 1, but the image its SET would
// be applied to is revision 2, so its guard admits no row: nothing is written
// and the statement returns none.
func TestGuardedRevisionAfterFirstCommit(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision")
	read, err := second.Execute(ctx, "MATCH (n:OpenRev {id: 'key'}) RETURN n.revision", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, read.Rows)
	update := "MATCH (n:OpenRev {id: 'key'}) WHERE n.revision = 1 SET n.revision = n.revision + 1, n.writers = n.writers + 1 RETURN n.revision"
	commitFirstUpdate(t, ctx, first, update, nil)

	secondResult, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	require.Empty(t, secondResult.Rows, "a stale guarded predicate must not apply after another commit")
	require.Zero(t, secondResult.Stats.PropertiesSet, "the refused row wrote nothing")
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 2, 1)
}

// TestGuardedRevisionAfterFirstCommitPatternGuard is the same interleaving with
// the guard in the node pattern instead of a WHERE. The pattern is the
// statement's admission too: after the peer's commit the pattern's revision no
// longer holds for the image the SET would write.
func TestGuardedRevisionAfterFirstCommitPatternGuard(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision_pattern")
	update := "MATCH (n:OpenRev {id: 'key', revision: 1}) SET n.revision = n.revision + 1, n.writers = n.writers + 1 RETURN n.revision"
	commitFirstUpdate(t, ctx, first, update, nil)

	secondResult, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	require.Empty(t, secondResult.Rows, "a stale pattern guard must not apply after another commit")
	require.Zero(t, secondResult.Stats.PropertiesSet)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 2, 1)
}

// TestGuardedRevisionAfterFirstCommitParameterGuard is the production shape:
// the guard and the new revision are statement parameters.
func TestGuardedRevisionAfterFirstCommitParameterGuard(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision_parameter")
	update := "MATCH (n:OpenRev {id: $key}) WHERE n.revision = $rev SET n.revision = $rev + 1, n.writers = n.writers + 1 RETURN n.revision"
	params := map[string]interface{}{"key": "key", "rev": int64(1)}
	commitFirstUpdate(t, ctx, first, update, params)

	secondResult, err := second.Execute(ctx, update, params)
	require.NoError(t, err)
	require.Empty(t, secondResult.Rows, "the parameter guard is the same admission as a literal one")
	require.Zero(t, secondResult.Stats.PropertiesSet)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 2, 1)
}

// TestGuardedRevisionAfterFirstCommitWithGuard keeps the guard on a WITH's
// WHERE: the clause filter is the admission the write must still satisfy.
func TestGuardedRevisionAfterFirstCommitWithGuard(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision_with")
	update := "MATCH (n:OpenRev {id: 'key'}) WITH n WHERE n.revision = 1 SET n.revision = n.revision + 1, n.writers = n.writers + 1 RETURN n.revision"
	commitFirstUpdate(t, ctx, first, update, nil)

	secondResult, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	require.Empty(t, secondResult.Rows, "a WITH's WHERE admits the rows the SET writes")
	require.Zero(t, secondResult.Stats.PropertiesSet)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 2, 1)
}

// WITH can drop a row value that an earlier guard read. The value is no
// longer available to re-evaluate after a stale write lock refresh, so the
// condition cannot be decided: the revision it read has changed, and the commit
// is refused with the retryable conflict instead of leaving the write out
// without a word (N152-1093).
func TestGuardedRevisionAfterFirstCommitWithDroppedGuardBinding(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision_with_dropped_binding")
	update := "UNWIND [1] AS expected MATCH (n:OpenRev {id: 'key'}) WHERE n.revision = expected WITH n SET n.revision = n.revision + 1, n.writers = n.writers + 1 RETURN n.revision"
	commitFirstUpdate(t, ctx, first, update, nil)

	_, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, err, storage.ErrConflict, "a dropped guard binding must not let a stale update through")
	requireOpenRev(t, ctx, first, 2, 1)
}

// TestGuardedRevisionAfterFirstCommitBatchGuard keeps the guard on a value the
// statement carries in its row (an UNWIND item), the shape a batched guarded
// update uses.
func TestGuardedRevisionAfterFirstCommitBatchGuard(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision_batch")
	update := "UNWIND [1] AS k MATCH (n:OpenRev {id: 'key'}) WHERE n.revision = k SET n.revision = k + 1, n.writers = n.writers + 1 RETURN n.revision"
	commitFirstUpdate(t, ctx, first, update, nil)

	secondResult, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	require.Empty(t, secondResult.Rows, "a guard reading the row's own value still admits no row")
	require.Zero(t, secondResult.Stats.PropertiesSet)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 2, 1)
}

// TestGuardedRevisionAfterFirstCommitAdmitsWhenGuardHolds is the control that
// the correction withholds nothing a committed image still admits: the guard
// reads a property the peer did not change, so the second update applies on the
// peer's image.
func TestGuardedRevisionAfterFirstCommitAdmitsWhenGuardHolds(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "guarded_revision_holds")
	update := "MATCH (n:OpenRev {id: 'key'}) WHERE n.id = 'key' SET n.writers = n.writers + 1 RETURN n.writers"
	commitFirstUpdate(t, ctx, first, update, nil)

	secondResult, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(2)}}, secondResult.Rows, "the guard still holds on the committed image")
	require.EqualValues(t, 1, secondResult.Stats.PropertiesSet)
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 1, 2)
}

// TestUnguardedConcurrentUpdateAfterFirstCommit is the control that NOR-213's
// unguarded concurrent update is unchanged: the second transaction's write
// applies on top of the peer's committed image instead of overwriting it.
func TestUnguardedConcurrentUpdateAfterFirstCommit(t *testing.T) {
	ctx, first, second := stagedOpenRevTransactions(t, "unguarded_concurrent")
	update := "MATCH (n:OpenRev {id: 'key'}) SET n.writers = n.writers + 1 RETURN n.writers"
	commitFirstUpdate(t, ctx, first, update, nil)

	secondResult, err := second.Execute(ctx, update, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(2)}}, secondResult.Rows, "an unguarded update applies on the committed image")
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, first, 1, 2)
}

// A storage decorator can support entity write locks without exposing the
// transaction's snapshot probe. The guard fallback must still take its lock
// and refresh the row; skipping the lock would lose write serialization.
type guardedLockerWithoutSnapshotProbe struct {
	storage.Engine
	node  *storage.Node
	calls int
}

func (s *guardedLockerWithoutSnapshotProbe) LockNodeForWrite(_ context.Context, _ storage.NodeID) (*storage.Node, error) {
	s.calls++
	return s.node, nil
}

func (s *guardedLockerWithoutSnapshotProbe) LockEdgeForWrite(context.Context, storage.EdgeID) (*storage.Edge, error) {
	return nil, nil
}

func TestGuardedWriteLockerWithoutSnapshotProbeStillLocks(t *testing.T) {
	store := &guardedLockerWithoutSnapshotProbe{node: &storage.Node{ID: "n", Properties: map[string]any{"revision": int64(2)}}}
	row := &storage.Node{ID: "n", Properties: map[string]any{"revision": int64(1)}}
	state, err := lockNodeForWrite(context.Background(), store, row, true)
	require.NoError(t, err)
	require.Equal(t, 1, store.calls)
	require.True(t, state.refreshed)
	require.True(t, state.staleBefore, "unknown staleness must conservatively recheck a refreshed guard")
	require.Equal(t, int64(2), row.Properties["revision"])
}

// TestGuardedRevisionWaitedWriterAppliesAfterCommit is the other order: the
// second transaction's guarded statement starts while the first transaction
// still holds the node, so its row was current when it admitted it, and it
// applies its change on top of the commit it waited for, as Neo4j's lock wait
// does (both guarded updates apply). The write lock reports that the commit
// was published after the request, which is what keeps this order distinct
// from the stale read above.
func TestGuardedRevisionWaitedWriterAppliesAfterCommit(t *testing.T) {
	store, setup := newMergeRaceStore(t)
	waits := runtimeFixtureOwner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
	ctx := context.Background()
	_, err := setup.Execute(ctx, "CREATE (:OpenRev {id: 'key', revision: 1, writers: 0})", nil)
	require.NoError(t, err)
	drainMergeKeyWaits(waits)
	update := "MATCH (n:OpenRev {id: 'key'}) WHERE n.revision = 1 SET n.revision = n.revision + 1, n.writers = n.writers + 1 RETURN n.revision"

	second := NewStorageExecutor(store)
	_, err = second.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = second.Execute(context.Background(), "ROLLBACK", nil) })
	first := NewStorageExecutor(store)
	_, err = first.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = first.Execute(context.Background(), "ROLLBACK", nil) })
	_, err = first.Execute(ctx, update, nil)
	require.NoError(t, err)

	var secondResult *ExecuteResult
	done := make(chan error, 1)
	go func() {
		var err error
		secondResult, err = second.Execute(ctx, update, nil)
		done <- err
	}()
	secondErr := awaitSecondWriterWaits(t, waits, done, func() error {
		_, err := first.Execute(ctx, "COMMIT", nil)
		return err
	}, update)
	require.NoError(t, secondErr, update)
	require.NotNil(t, secondResult)
	require.Equal(t, [][]interface{}{{int64(3)}}, secondResult.Rows, "a waited writer applies on top of the commit it waited for")
	_, err = second.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	requireOpenRev(t, ctx, setup, 3, 2)
}
