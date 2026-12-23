package storage

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	testfixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func beginMutationSourceTransaction(t *testing.T, engine *BadgerEngine) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	return tx
}

// TestMutationSourceSharedAuthorityExcludesPeerWriterThroughPublication pins
// the source authority boundary: two commits observing one mutation source
// hold shared identity authority together, while a peer writer of that source
// is excluded until the committing reader releases authority after publication.
func TestMutationSourceSharedAuthorityExcludesPeerWriterThroughPublication(t *testing.T) {
	engine := newTestEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err := engine.CreateNode(ctx, &Node{ID: "test:source", Labels: []string{"Doc"}, Properties: map[string]any{"x": int64(0)}})
	require.NoError(t, err)

	first := beginMutationSourceTransaction(t, engine)
	second := beginMutationSourceTransaction(t, engine)
	writer := beginMutationSourceTransaction(t, engine)
	for _, tx := range []*BadgerTransaction{first, second} {
		require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", false))
	}
	_, err = first.CreateNode(ctx, &Node{ID: "test:t1", Labels: []string{"Target"}})
	require.NoError(t, err)
	_, err = second.CreateNode(ctx, &Node{ID: "test:t2", Labels: []string{"Target"}})
	require.NoError(t, err)
	require.NoError(t, writer.UpdateGraphNode(ctx, NodeUpdateRequest{
		After:  &Node{ID: "test:source", Labels: []string{"Doc"}, Properties: map[string]any{"x": int64(1)}},
		Policy: ClientNodeEdits,
	}))

	entered := make(chan struct{})
	release := make(chan struct{})
	var firstTail, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	defer unblock()
	held := WithPublicationDecision(ctx, func(scope context.Context, _ PublicationIdentity, action func() error) error {
		block := false
		firstTail.Do(func() { block = true })
		if block {
			close(entered)
			select {
			case <-release:
			case <-scope.Done():
				return scope.Err()
			}
		}
		return action()
	})
	firstDone := make(chan error, 1)
	go func() { firstDone <- first.PublishCommit(held, CommitPublication{}) }()
	select {
	case <-entered:
	case err := <-firstDone:
		t.Fatalf("first commit returned before publication hold: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("first commit did not reach publication hold")
	}

	schema := engine.GetSchemaForNamespace("test")
	sourceKey := uniqueConstraintLockKey{entityKind: 1, entityID: "test:source"}
	require.Equal(t, entityAuthorityHold{shared: 1}, entityAuthoritySnapshot(schema)[sourceKey],
		"a source observation holds shared identity authority, not exclusive authority")

	// A second observer must acquire shared source authority. It may still
	// await the earlier physical publication watermark before returning;
	// completing COMMIT is not the shared-lock admission boundary.
	secondDone := make(chan error, 1)
	go func() { secondDone <- second.PublishCommit(ctx, CommitPublication{}) }()
	secondReturned := false
	tick := time.NewTicker(time.Millisecond)
	defer tick.Stop()
sharedAdmission:
	for {
		select {
		case err := <-secondDone:
			require.NoError(t, err)
			secondReturned = true
			break sharedAdmission
		case <-tick.C:
			if entityAuthoritySnapshot(schema)[sourceKey].shared >= 2 {
				break sharedAdmission
			}
		case <-ctx.Done():
			t.Fatal("second observer failed to share source authority: ", ctx.Err())
		}
	}
	select {
	case err := <-firstDone:
		t.Fatalf("first commit finished before publication was released: %v", err)
	default:
	}

	// A peer writer of the observed source waits for exclusive identity
	// authority until the committing observer releases after publication.
	waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 8)
	writerDone := make(chan error, 1)
	go func() { writerDone <- writer.PublishCommit(ctx, CommitPublication{}) }()
	select {
	case <-waits:
	case err := <-writerDone:
		t.Fatalf("source writer completed while shared source authority was held: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("source writer did not wait for shared source authority")
	}
	select {
	case err := <-writerDone:
		t.Fatalf("source writer completed before publication hold was released: %v", err)
	case <-time.After(50 * time.Millisecond):
	}

	unblock()
	require.NoError(t, <-firstDone)
	if !secondReturned {
		require.NoError(t, <-secondDone)
	}
	require.NoError(t, <-writerDone)
	source, err := engine.GetNode(ctx, "test:source")
	require.NoError(t, err)
	require.Equal(t, int64(1), source.Properties["x"])
	for _, id := range []NodeID{"test:t1", "test:t2"} {
		_, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
	}
}

// TestDeletedExternalMutationSourceWithMissingHeadRejectsStaleWrite is the
// deterministic source-deletion guard for the absent-current-head branch: the
// source existed when the transaction observed it, was deleted by a peer, and
// its reclaimed head is absent. A stale-derived write must still conflict
// retryably instead of being admitted because the current head is not found.
func TestDeletedExternalMutationSourceWithMissingHeadRejectsStaleWrite(t *testing.T) {
	engine := newTestEngine(t)
	ctx := context.Background()
	_, err := engine.CreateNode(ctx, &Node{ID: "test:source", Labels: []string{"Doc"}, Properties: map[string]any{"x": int64(0)}})
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &Node{ID: "test:target", Labels: []string{"Doc"}, Properties: map[string]any{"copy": int64(-1)}})
	require.NoError(t, err)

	headKey := engine.mvccNodeHeadKeyStringLookup("test:source")
	require.NotNil(t, headKey)

	tx := beginMutationSourceTransaction(t, engine)
	require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", false))
	require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{
		After:  &Node{ID: "test:target", Labels: []string{"Doc"}, Properties: map[string]any{"copy": int64(0)}},
		Policy: ClientNodeEdits,
	}))
	require.NoError(t, engine.DeleteNode(ctx, "test:source"))
	require.NoError(t, engine.withUpdate(ctx, updateRequest{}, func(txn *badger.Txn) error {
		return txn.Delete(headKey)
	}))

	require.ErrorIs(t, tx.Commit(), ErrConflict)
	target, err := engine.GetNode(ctx, "test:target")
	require.NoError(t, err)
	require.Equal(t, int64(-1), target.Properties["copy"])
	_, err = engine.GetNode(ctx, "test:source")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestMutationSourceDependenciesReleaseWhenTransactionCloses(t *testing.T) {
	for _, commit := range []bool{false, true} {
		name := "rollback"
		if commit {
			name = "commit"
		}
		t.Run(name, func(t *testing.T) {
			engine := newTestEngine(t)
			ctx := t.Context()
			_, err := engine.CreateNode(ctx, &Node{ID: "test:source"})
			require.NoError(t, err)
			tx := beginMutationSourceTransaction(t, engine)
			require.NoError(t, tx.RecordMutationReadNode(ctx, "test:source", false))
			require.Len(t, tx.mutationSources.entries, 1)
			if commit {
				_, err = tx.CreateNode(ctx, &Node{ID: "test:target"})
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
			} else {
				require.NoError(t, tx.Rollback())
			}
			require.Nil(t, tx.mutationSources.entries, "a retained closed transaction must not keep source dependencies")
		})
	}
}
