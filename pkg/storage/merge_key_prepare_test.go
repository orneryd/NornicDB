package storage

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// newMergeKeyTestEngine returns an engine with a complete UNIQUE constraint
// on (:U {k}) in namespace "test".
func newMergeKeyTestEngine(t *testing.T) (*BadgerEngine, *SchemaManager) {
	t.Helper()
	engine := createTestBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("test")
	require.NoError(t, schema.AddConstraint(Constraint{Name: "u_k", Type: ConstraintUnique, Label: "U", Properties: []string{"k"}}))
	require.NoError(t, RefreshUniqueConstraintValuesForEngine(context.Background(), NewNamespacedEngine(engine, "test"), schema))
	return engine, schema
}

func beginMergeKeyTx(t *testing.T, engine *BadgerEngine) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	return tx
}

func createKeyNode(t *testing.T, engine *BadgerEngine, id string, k int64) NodeID {
	t.Helper()
	tx := beginMergeKeyTx(t, engine)
	nodeID := NodeID(prefixTestID(id))
	_, err := tx.CreateNode(t.Context(), &Node{ID: nodeID, Labels: []string{"U"}, Properties: map[string]interface{}{"k": k}})
	require.NoError(t, err)
	require.NoError(t, tx.Commit())
	return nodeID
}

// TestPrepareMergeKeyMovesSnapshotToCommittedNode: a transaction that has
// observed nothing sees a key's node committed after it began once a MERGE
// prepares that key, and can write it; one that has read keeps its snapshot
// and fails with ErrConflict, so its MERGE doesn't create the key again
// (#961).
func TestPrepareMergeKeyMovesSnapshotToCommittedNode(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	ctx := context.Background()

	fresh := beginMergeKeyTx(t, engine)
	reader := beginMergeKeyTx(t, engine)
	_, _ = reader.GetNodesByLabel(ctx, "U") // reads its snapshot
	nodeID := createKeyNode(t, engine, "n1", 1)

	require.NoError(t, fresh.PrepareMergeKey(ctx, "U", "k", int64(1)))
	node, err := fresh.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, int64(1), node.Properties["k"])
	node.Properties["seen"] = true
	require.NoError(t, fresh.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	require.NoError(t, fresh.Commit())

	require.ErrorIs(t, reader.PrepareMergeKey(ctx, "U", "k", int64(1)), ErrConflict)
	_, err = reader.GetNode(t.Context(), nodeID)
	require.ErrorIs(t, err, ErrNotFound)
	require.NoError(t, reader.Rollback())

	// A key without a constraint, a closed transaction and an
	// already-visible node change nothing.
	visible := beginMergeKeyTx(t, engine)
	require.NoError(t, visible.PrepareMergeKey(ctx, "U", "other", int64(1)))
	require.NoError(t, visible.PrepareMergeKey(ctx, "U", "k", int64(1)))
	_, err = visible.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.NoError(t, visible.Rollback())
	require.NoError(t, visible.PrepareMergeKey(ctx, "U", "k", int64(2)))
}

// TestPrepareMergeKeyWaitsForCreator: a MERGE of a key with no node locks it
// until its transaction ends; a concurrent MERGE of the key waits, then sees
// the committed node. A rolled-back creator lets the waiter take the key.
func TestPrepareMergeKeyWaitsForCreator(t *testing.T) {
	engine, schema := newMergeKeyTestEngine(t)
	ctx := context.Background()

	creator := beginMergeKeyTx(t, engine)
	require.NoError(t, creator.PrepareMergeKey(ctx, "U", "k", int64(5)))
	waiter := beginMergeKeyTx(t, engine)
	done := make(chan error, 1)
	go func() { done <- waiter.PrepareMergeKey(ctx, "U", "k", int64(5)) }()
	select {
	case err := <-done:
		t.Fatalf("waiter didn't wait for the key's creator: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	nodeID := NodeID(prefixTestID("n5"))
	_, err := creator.CreateNode(t.Context(), &Node{ID: nodeID, Labels: []string{"U"}, Properties: map[string]interface{}{"k": int64(5)}})
	require.NoError(t, err)
	require.NoError(t, creator.Commit())
	require.NoError(t, <-done)
	node, err := waiter.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, int64(5), node.Properties["k"])
	require.NoError(t, waiter.Commit())

	rolledBack := beginMergeKeyTx(t, engine)
	require.NoError(t, rolledBack.PrepareMergeKey(ctx, "U", "k", int64(6)))
	next := beginMergeKeyTx(t, engine)
	go func() { done <- next.PrepareMergeKey(ctx, "U", "k", int64(6)) }()
	require.NoError(t, rolledBack.Rollback())
	require.NoError(t, <-done)
	require.NoError(t, next.Rollback())

	// A cancelled wait returns the context's error.
	holder := beginMergeKeyTx(t, engine)
	require.NoError(t, holder.PrepareMergeKey(ctx, "U", "k", int64(7)))
	cancelled, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	other := beginMergeKeyTx(t, engine)
	require.ErrorIs(t, other.PrepareMergeKey(cancelled, "U", "k", int64(7)), context.DeadlineExceeded)
	require.NoError(t, other.Rollback())
	require.NoError(t, holder.Rollback())

	schema.uniqueConstraintCommitLocksMu.Lock()
	require.Empty(t, schema.uniqueConstraintCommitLocks)
	schema.uniqueConstraintCommitLocksMu.Unlock()
}

// TestPrepareMergeKeyAfterWrites: a transaction that has already written
// still locks a MERGE key with no node, and every key it MERGEs, so a
// concurrent MERGE of the key waits for it. The waiter, which has written
// too, can't move its snapshot to the node committed meanwhile: it fails
// with ErrConflict, and its retry matches the node.
func TestPrepareMergeKeyAfterWrites(t *testing.T) {
	engine, schema := newMergeKeyTestEngine(t)
	ctx := context.Background()
	write := func(tx *BadgerTransaction, id string) {
		t.Helper()
		_, err := tx.CreateNode(t.Context(), &Node{ID: NodeID(prefixTestID(id)), Labels: []string{"Source"}})
		require.NoError(t, err)
	}

	creator := beginMergeKeyTx(t, engine)
	write(creator, "src1")
	require.NoError(t, creator.PrepareMergeKey(ctx, "U", "k", int64(30)))
	require.NoError(t, creator.PrepareMergeKey(ctx, "U", "k", int64(31)))
	require.NoError(t, creator.PrepareMergeKey(ctx, "U", "k", int64(30)), "a key it already holds")
	waiter := beginMergeKeyTx(t, engine)
	write(waiter, "src2")
	done := make(chan error, 1)
	go func() { done <- waiter.PrepareMergeKey(ctx, "U", "k", int64(31)) }()
	select {
	case err := <-done:
		t.Fatalf("waiter didn't wait for the key's creator: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	nodeID := NodeID(prefixTestID("n31"))
	_, err := creator.CreateNode(t.Context(), &Node{ID: nodeID, Labels: []string{"U"}, Properties: map[string]interface{}{"k": int64(31)}})
	require.NoError(t, err)
	require.NoError(t, creator.Commit())
	require.ErrorIs(t, <-done, ErrConflict)
	require.NoError(t, waiter.Rollback())

	retry := beginMergeKeyTx(t, engine)
	write(retry, "src2")
	require.NoError(t, retry.PrepareMergeKey(ctx, "U", "k", int64(31)), "the node is in the retry's snapshot")
	node, err := retry.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, int64(31), node.Properties["k"])
	require.NoError(t, retry.Commit())

	schema.uniqueConstraintCommitLocksMu.Lock()
	require.Empty(t, schema.uniqueConstraintCommitLocks, "every key lock is released")
	schema.uniqueConstraintCommitLocksMu.Unlock()
}

// TestReleaseMergeKeysLetsWaitersProceed: a transaction whose MERGE keys are
// released (a statement failed in it) no longer keeps another transaction's
// MERGE of the key waiting, though it is still open.
func TestReleaseMergeKeysLetsWaitersProceed(t *testing.T) {
	engine, schema := newMergeKeyTestEngine(t)
	ctx := context.Background()
	failed := beginMergeKeyTx(t, engine)
	_, _ = failed.GetNodesByLabel(ctx, "U") // observed: the lock applies after reads too
	require.NoError(t, failed.PrepareMergeKey(ctx, "U", "k", int64(40)))
	waiter := beginMergeKeyTx(t, engine)
	done := make(chan error, 1)
	go func() { done <- waiter.PrepareMergeKey(ctx, "U", "k", int64(40)) }()
	select {
	case err := <-done:
		t.Fatalf("waiter didn't wait for the key's holder: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
	failed.ReleaseMergeKeys()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("the waiter still waits after the holder released its MERGE keys")
	}
	failed.ReleaseMergeKeys() // idempotent
	require.NoError(t, failed.Rollback())
	require.NoError(t, waiter.Rollback())
	schema.uniqueConstraintCommitLocksMu.Lock()
	require.Empty(t, schema.uniqueConstraintCommitLocks)
	schema.uniqueConstraintCommitLocksMu.Unlock()
}

// TestPrepareMergeKeyDeadlockAtCommit: two transactions holding each other's
// MERGE key and creating the other's key wait for each other at commit; one
// fails with ErrDeadlock, the other commits.
func TestPrepareMergeKeyDeadlockAtCommit(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	ctx := context.Background()
	first := beginMergeKeyTx(t, engine)
	second := beginMergeKeyTx(t, engine)
	require.NoError(t, first.PrepareMergeKey(ctx, "U", "k", int64(1)))
	require.NoError(t, second.PrepareMergeKey(ctx, "U", "k", int64(2)))
	_, err := first.CreateNode(t.Context(), &Node{ID: NodeID(prefixTestID("a")), Labels: []string{"U"}, Properties: map[string]interface{}{"k": int64(2)}})
	require.NoError(t, err)
	_, err = second.CreateNode(t.Context(), &Node{ID: NodeID(prefixTestID("b")), Labels: []string{"U"}, Properties: map[string]interface{}{"k": int64(1)}})
	require.NoError(t, err)

	results := make(chan error, 2)
	go func() { results <- first.Commit() }()
	go func() { results <- second.Commit() }()
	var deadlocks, committed int
	for i := 0; i < 2; i++ {
		select {
		case err := <-results:
			switch {
			case err == nil:
				committed++
			case errors.Is(err, ErrDeadlock):
				require.ErrorContains(t, err, "lock cycle")
				deadlocks++
			default:
				t.Fatalf("unexpected commit error: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("commits never finished")
		}
	}
	require.Equal(t, 1, deadlocks)
	require.Equal(t, 1, committed)
}

// TestPrepareMergeKeyEdgeBranches covers PrepareMergeKey's rarer paths: a
// transaction closed while it waited for the key, a stale cache entry whose
// node has no head, a transaction that observed its snapshot between the
// checks with the node in its snapshot, and a storage error reading the
// node's head.
// A MERGE of a transaction that has read before is refused when it would not find
// the key's node in its snapshot, and only then: what others changed of the node
// beside the labels and properties of the pattern does not matter.
func TestPreparedMergeFindsANodeThatOthersOnlyChanged(t *testing.T) {
	for _, tc := range []struct {
		name          string
		before, after *Node
		refused       bool
	}{
		{"nothing", &Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}}, nil, false},
		{"another property and label", &Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}},
			&Node{Labels: []string{"New", "T", "U"}, Properties: map[string]any{"k": int64(1), "x": int64(1), "seen": int64(1)}}, false},
		{"got the property of the pattern", &Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(0)}},
			&Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}}, true},
		{"got the label of the pattern", &Node{Labels: []string{"U"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}},
			&Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}}, true},
		{"got the key", &Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(2), "x": int64(1)}},
			&Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}}, true},
		{"was created", nil, &Node{Labels: []string{"U", "T"}, Properties: map[string]any{"k": int64(1), "x": int64(1)}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine, _ := newMergeKeyTestEngine(t)
			ctx := t.Context()
			node := func(state *Node) *Node {
				state = CopyNode(state)
				state.ID = NodeID(prefixTestID("n"))
				return state
			}
			seed := beginMergeKeyTx(t, engine)
			_, err := seed.CreateNode(ctx, &Node{ID: NodeID(prefixTestID("other")), Labels: []string{"O"}})
			require.NoError(t, err)
			if tc.before != nil {
				_, err = seed.CreateNode(ctx, node(tc.before))
				require.NoError(t, err)
			}
			require.NoError(t, seed.Commit())
			tx := beginMergeKeyTx(t, engine)
			_, err = tx.GetNode(ctx, NodeID(prefixTestID("other")))
			require.NoError(t, err)
			if tc.after != nil {
				peer := beginMergeKeyTx(t, engine)
				if tc.before == nil {
					_, err = peer.CreateNode(ctx, node(tc.after))
				} else {
					err = peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node(tc.after), Policy: ClientNodeEdits})
				}
				require.NoError(t, err)
				require.NoError(t, peer.Commit())
			}
			err = tx.PrepareMergeNode(ctx, []string{"U", "T"}, map[string]any{"k": int64(1), "x": int64(1)})
			if tc.refused {
				require.ErrorIs(t, err, ErrConflict)
				return
			}
			require.NoError(t, err)
			require.NoError(t, tx.Rollback())
		})
	}
}

func TestPrepareMergeKeyEdgeBranches(t *testing.T) {
	engine, schema := newMergeKeyTestEngine(t)
	ctx := context.Background()

	holder := beginMergeKeyTx(t, engine)
	require.NoError(t, holder.PrepareMergeKey(ctx, "U", "k", int64(9)))
	waiter := beginMergeKeyTx(t, engine)
	done := make(chan error, 1)
	go func() { done <- waiter.PrepareMergeKey(ctx, "U", "k", int64(9)) }()
	require.Eventually(t, func() bool {
		schema.uniqueConstraintCommitLocksMu.Lock()
		defer schema.uniqueConstraintCommitLocksMu.Unlock()
		return schema.uniqueConstraintLockWaits[waiter.ID] != nil
	}, 5*time.Second, time.Millisecond)
	require.NoError(t, waiter.Rollback())
	require.NoError(t, holder.Rollback())
	require.NoError(t, <-done)
	schema.uniqueConstraintCommitLocksMu.Lock()
	require.Empty(t, schema.uniqueConstraintCommitLocks)
	schema.uniqueConstraintCommitLocksMu.Unlock()

	schema.ApplyUniqueValue(context.Background(), "U", "k", int64(10), NodeID(prefixTestID("ghost")), ValidatedUniqueClaim)
	stale := beginMergeKeyTx(t, engine)
	require.NoError(t, stale.PrepareMergeKey(ctx, "U", "k", int64(10)))
	require.NoError(t, stale.Rollback())

	nodeID := createKeyNode(t, engine, "n11", 11)
	observed := beginMergeKeyTx(t, engine)
	_, _ = observed.GetNodesByLabel(ctx, "U")
	require.NoError(t, observed.catchUpToNode(context.Background(), nodeID, nil), "the node is in its snapshot")
	require.NoError(t, observed.Rollback())

	closing := beginMergeKeyTx(t, engine)
	createKeyNode(t, engine, "n12", 12)
	require.NoError(t, engine.Close())
	require.Error(t, closing.PrepareMergeKey(ctx, "U", "k", int64(12)))
}

// TestEngineWriteLockFailureIsReturned: a direct engine write whose key
// locks can't be taken (a deadlock) fails without writing.
func TestEngineWriteLockFailureIsReturned(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	previous := lockEngineWriteKeys
	lockEngineWriteKeys = func(context.Context, *SchemaManager, *Node, string) (func(), error) { return nil, ErrDeadlock }
	t.Cleanup(func() { lockEngineWriteKeys = previous })
	node := &Node{ID: NodeID(prefixTestID("direct")), Labels: []string{"U"}, Properties: map[string]interface{}{"k": int64(20)}}
	_, err := engine.CreateNode(t.Context(), node)
	require.ErrorIs(t, err, ErrDeadlock)
	require.ErrorIs(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: node}), ErrDeadlock)
	lockEngineWriteKeys = previous
	_, err = engine.GetNode(t.Context(), node.ID)
	require.ErrorIs(t, err, ErrNotFound)
}
