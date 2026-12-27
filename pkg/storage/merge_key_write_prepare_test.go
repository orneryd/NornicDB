package storage

import (
	"context"
	"fmt"
	"testing"
	"time"

	testfixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// TestPrepareMergeNodeForWriteSerializesWritersOfOneNode (NOR-117): a MERGE
// that will write the node it matches holds the node's key, so a second one
// waits for it, then catches up to its commit and writes on top of it; a
// MERGE that only reads the node matches without waiting.
func TestPrepareMergeNodeForWriteSerializesWritersOfOneNode(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	ctx := context.Background()
	nodeID := createKeyNode(t, engine, "w1", 1)
	waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 8)
	key := map[string]interface{}{"k": int64(1)}

	first := beginMergeKeyTx(t, engine)
	require.NoError(t, first.PrepareMergeNodeForWrite(ctx, []string{"U"}, key))
	require.Len(t, first.mergeKeyReleases, 1, "the writer holds the existing node's key")
	node, err := first.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	node.Properties["w"] = int64(1)
	require.NoError(t, first.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))

	reader := beginMergeKeyTx(t, engine)
	require.NoError(t, reader.PrepareMergeNode(ctx, []string{"U"}, key), "a reader doesn't wait")
	require.Empty(t, reader.mergeKeyReleases)
	require.Empty(t, waits)
	require.NoError(t, reader.Rollback())

	second := beginMergeKeyTx(t, engine)
	done := make(chan error, 1)
	go func() { done <- second.PrepareMergeNodeForWrite(ctx, []string{"U"}, key) }()
	<-waits
	require.NoError(t, first.Commit())
	require.NoError(t, <-done)
	node, err = second.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, int64(1), node.Properties["w"], "the second writer sees the first one's commit")
	node.Properties["w"] = int64(2)
	require.NoError(t, second.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	require.NoError(t, second.Commit())
	stored, err := engine.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, int64(2), stored.Properties["w"])
}

// TestPrepareMergeNodeForWriteLocksUntrustedHolder: a holder the values
// cache knows while it isn't complete is still caught up to, and a writer
// still takes its key.
func TestPrepareMergeNodeForWriteLocksUntrustedHolder(t *testing.T) {
	engine, schema := newMergeKeyTestEngine(t)
	ctx := context.Background()
	nodeID := createKeyNode(t, engine, "w2", 2)
	constraint := schema.uniqueConstraints[nodePropertyKey{label: "U", property: "k"}]
	constraint.index.mu.Lock()
	constraint.index.uniqueValuesComplete.Store(false)
	constraint.index.mu.Unlock()

	writer := beginMergeKeyTx(t, engine)
	require.NoError(t, writer.PrepareMergeNodeForWrite(ctx, []string{"U"}, map[string]interface{}{"k": int64(2)}))
	require.Len(t, writer.mergeKeyReleases, 1)
	node, err := writer.GetNode(t.Context(), nodeID)
	require.NoError(t, err)
	require.Equal(t, int64(2), node.Properties["k"])
	require.NoError(t, writer.Rollback())

	// An absent key with an incomplete cache admits nothing, as before.
	absent := beginMergeKeyTx(t, engine)
	require.NoError(t, absent.PrepareMergeNodeForWrite(ctx, []string{"U"}, map[string]interface{}{"k": int64(3)}))
	require.Empty(t, absent.mergeKeyReleases)
	require.NoError(t, absent.Rollback())
}

func TestSetUniqueKeyLockWaitHookForTestingRestores(t *testing.T) {
	require.Nil(t, uniqueKeyLockWaitHook.Load())
	restoreOuter := SetUniqueKeyLockWaitHookForTesting(func() {})
	outer := uniqueKeyLockWaitHook.Load()
	restoreInner := SetUniqueKeyLockWaitHookForTesting(func() {})
	require.NotSame(t, outer, uniqueKeyLockWaitHook.Load())
	restoreInner()
	require.Same(t, outer, uniqueKeyLockWaitHook.Load())
	restoreOuter()
	require.Nil(t, uniqueKeyLockWaitHook.Load())
}

// TestPrepareMergeNodeForWriteBufferedAdmission: with write-behind, an
// auto-commit write of the node is buffered when its key is released. The
// next MERGE writer lands it before catching up, so it reads and writes on
// top of it and commits, instead of losing to the later flush.
func TestPrepareMergeNodeForWriteBufferedAdmission(t *testing.T) {
	for _, tc := range []struct {
		name    string
		drained bool
	}{{"lands buffered commit", false}, {"after buffer drained", true}} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newWriteBehindTestEngine(t, time.Hour)
			schema := engine.GetSchemaForNamespace("test")
			require.NoError(t, schema.AddConstraint(Constraint{Name: "u_k", Type: ConstraintUnique, Label: "U", Properties: []string{"k"}}))
			require.NoError(t, RefreshUniqueConstraintValuesForEngine(context.Background(), NewNamespacedEngine(engine, "test"), schema))
			ctx := context.Background()
			name := "wb"
			if tc.drained {
				name = "drained"
			}
			nodeID := createKeyNode(t, engine, name, 1)
			if !tc.drained {
				require.NoError(t, engine.FlushWriteBehind(context.Background()))
			}
			key := map[string]interface{}{"k": int64(1)}
			buffered := beginMergeKeyTx(t, engine)
			require.NoError(t, buffered.SetImplicit(true))
			require.NoError(t, buffered.PrepareMergeNodeForWrite(ctx, []string{"U"}, key))
			node, err := buffered.GetNode(t.Context(), nodeID)
			require.NoError(t, err)
			node.Properties["w"] = int64(1)
			require.NoError(t, buffered.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
			require.NoError(t, buffered.Commit())
			_, pending, _ := engine.writeBehind.GetNode(nodeID)
			require.True(t, pending, "the auto-commit write is buffered")
			writer := beginMergeKeyTx(t, engine)
			// A frame born after ACK but before physical flush must catch up even
			// when the actual flush precedes its MERGE admission (NOR-117).
			if tc.drained {
				require.NoError(t, engine.FlushWriteBehind(context.Background()))
				_, pending, _ = engine.writeBehind.GetNode(nodeID)
				require.False(t, pending)
			}
			require.NoError(t, writer.PrepareMergeNodeForWrite(ctx, []string{"U"}, key))
			if !tc.drained {
				_, pending, _ = engine.writeBehind.GetNode(nodeID)
				require.False(t, pending, "the writer landed the buffered commit")
			}
			node, err = writer.GetNode(t.Context(), nodeID)
			require.NoError(t, err)
			require.Equal(t, int64(1), node.Properties["w"])
			node.Properties["w"] = int64(2)
			require.NoError(t, writer.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
			require.NoError(t, writer.Commit())
			stored, err := engine.GetNode(t.Context(), nodeID)
			require.NoError(t, err)
			require.Equal(t, int64(2), stored.Properties["w"])
			if tc.drained {
				return
			}
			// Write-behind reads are read-committed and do not pin a snapshot.
			reader := beginMergeKeyTx(t, engine)
			read, err := reader.GetNodesByLabel(ctx, "U")
			require.NoError(t, err)
			require.Len(t, read, 1)
			require.Equal(t, int64(2), read[0].Properties["w"])

			// A writer with pending writes cannot move its snapshot: its MERGE
			// fails with the retryable conflict when a newer commit is landed.
			observed := beginMergeKeyTx(t, engine)
			_, err = observed.CreateNode(t.Context(), &Node{ID: "test:other", Labels: []string{"Other"}, Properties: map[string]interface{}{"v": int64(1)}})
			require.NoError(t, err)
			again := beginMergeKeyTx(t, engine)
			require.NoError(t, again.SetImplicit(true))
			require.NoError(t, again.PrepareMergeNodeForWrite(ctx, []string{"U"}, key))
			node, err = again.GetNode(t.Context(), nodeID)
			require.NoError(t, err)
			node.Properties["w"] = int64(3)
			require.NoError(t, again.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
			require.NoError(t, again.Commit())
			require.ErrorIs(t, observed.PrepareMergeNodeForWrite(ctx, []string{"U"}, key), ErrConflict)
			require.NoError(t, observed.Rollback())
			require.NoError(t, reader.PrepareMergeNodeForWrite(ctx, []string{"U"}, key))
			node, err = reader.GetNode(t.Context(), nodeID)
			require.NoError(t, err)
			require.Equal(t, int64(3), node.Properties["w"], "read-committed reader catches up to the later writer")
			require.NoError(t, reader.Rollback())
		})
	}
}

// The owner can move away from the candidate key during the entity wait.
// Merging via the old snapshot or locking a different owner under the key
// would be unsafe. The transaction must take a fresh admission decision.
func TestPrepareMergeNodeForWriteHolderMoved(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	engine, _ := newMergeKeyTestEngine(t)
	nodeID := createKeyNode(t, engine, "moving", 1)
	waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 1)
	first, second := beginMergeKeyTx(t, engine), beginMergeKeyTx(t, engine)
	t.Cleanup(func() { _ = first.Rollback(); _ = second.Rollback() })
	_, err := first.LockNodeForWrite(ctx, nodeID)
	require.NoError(t, err)
	node, err := first.GetNode(ctx, nodeID)
	require.NoError(t, err)
	node.Properties["k"] = int64(2)
	require.NoError(t, first.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
	done := make(chan error, 1)
	go func() { done <- second.PrepareMergeNodeForWrite(ctx, []string{"U"}, map[string]any{"k": int64(1)}) }()
	select {
	case <-waits:
	case err := <-done:
		t.Fatalf("MERGE did not wait for the current owner: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.NoError(t, first.Commit())
	require.ErrorIs(t, <-done, ErrConflict)
	require.NoError(t, second.Rollback())
}

// A waiting writer must return with both locks, just like a writer that
// found the same holder at its initial lookup. Otherwise an arriving SET
// can take the node and then need the key held by the waiter.
func TestMergeWriterLocksHolderPublishedWhileWaiting(t *testing.T) {
	engine, _ := newMergeKeyTestEngine(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 1)
	labels := []string{"U"}
	props := map[string]any{"k": int64(5)}
	first := beginMergeKeyTx(t, engine)
	defer first.Rollback()
	require.NoError(t, first.PrepareMergeNodeForWrite(ctx, labels, props))
	second := beginMergeKeyTx(t, engine)
	defer second.Rollback()
	done := make(chan error, 1)
	go func() { done <- second.PrepareMergeNodeForWrite(ctx, labels, props) }()
	select {
	case <-waits:
	case err := <-done:
		t.Fatalf("writer returned before the key was published: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	id := NodeID(prefixTestID("new-holder"))
	_, err := first.CreateNode(ctx, &Node{ID: id, Labels: labels, Properties: props})
	require.NoError(t, err)
	require.NoError(t, first.Commit())
	require.NoError(t, <-done)
	require.Len(t, second.mergeKeyReleases, 1)
	require.NotNil(t, second.entityLocks.find(entityWriteLockKey(bufferedNodeEntity, string(id))))
	found, err := second.GetNode(ctx, id)
	require.NoError(t, err)
	require.Equal(t, id, found.ID)
}

func TestMergeWaiterKeepsPriorObservations(t *testing.T) {
	for _, wait := range []bool{true, false} {
		for _, isNew := range []bool{false, true} {
			for _, stage := range []bool{false, true} {
				t.Run(fmt.Sprintf("wait=%v/created=%v/writes=%v", wait, isNew, stage), func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
					defer cancel()
					engine, _ := newMergeKeyTestEngine(t)
					waits := testfixture.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 1)
					id := NodeID("test:contended")
					if !isNew {
						id = createKeyNode(t, engine, "contended", 1)
					}
					old := createKeyNode(t, engine, "other", 2)
					peer, waiter := beginMergeKeyTx(t, engine), beginMergeKeyTx(t, engine)
					defer peer.Rollback()
					defer waiter.Rollback()
					_, err := waiter.GetNode(ctx, old)
					require.NoError(t, err)
					if stage {
						_, err = waiter.CreateNode(ctx, &Node{ID: "test:mine", Labels: []string{"Mine"}})
						require.NoError(t, err)
					}
					labels, props := []string{"U"}, map[string]any{"k": int64(1)}
					if isNew {
						require.NoError(t, peer.PrepareCreateNode(ctx, labels, props))
						_, err = peer.CreateNode(ctx, &Node{ID: id, Labels: labels, Properties: props})
						require.NoError(t, err)
					} else {
						require.NoError(t, peer.PrepareMergeNodeForWrite(ctx, labels, props))
						node, err := peer.GetNode(ctx, id)
						require.NoError(t, err)
						node.Properties["peer"] = true
						require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
					}
					oldNode, err := peer.GetNode(ctx, old)
					require.NoError(t, err)
					oldNode.Properties["changed"] = true
					require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{After: oldNode, Policy: ClientNodeEdits}))
					if wait {
						done := make(chan error, 1)
						go func() { done <- waiter.PrepareMergeNodeForWrite(ctx, labels, props) }()
						select {
						case <-waits:
						case err := <-done:
							t.Fatalf("did not wait: %v", err)
						case <-ctx.Done():
							t.Fatal(ctx.Err())
						}
						require.NoError(t, peer.Commit())
						require.NoError(t, <-done)
					} else {
						require.NoError(t, peer.Commit())
						require.NoError(t, waiter.PrepareMergeNodeForWrite(ctx, labels, props))
					}
					prior, err := waiter.GetNode(ctx, old)
					require.NoError(t, err)
					require.NotContains(t, prior.Properties, "changed")
					got, err := waiter.GetNode(ctx, id)
					require.NoError(t, err)
					if !isNew {
						require.Equal(t, true, got.Properties["peer"])
					}
					got.Properties["mine"] = true
					require.NoError(t, waiter.UpdateGraphNode(ctx, NodeUpdateRequest{After: got, Policy: ClientNodeEdits}))
					require.NoError(t, waiter.Commit())
					stored, err := engine.GetNode(ctx, id)
					require.NoError(t, err)
					require.Equal(t, true, stored.Properties["mine"])
					if stage {
						_, err = engine.GetNode(ctx, "test:mine")
						require.NoError(t, err)
					}
				})
			}
		}
	}
}
