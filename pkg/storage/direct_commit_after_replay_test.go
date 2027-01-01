package storage

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

// A client's acknowledged write is still in the write-behind buffer when its next
// transaction begins, and is applied before that one commits. Another commit keeps
// the buffer from becoming empty. Nobody else wrote the node, so the commit must
// succeed when it goes to Badger directly: because it also writes a node with a
// temporal constraint, or because its database now captures changes.
func TestDirectCommitAfterItsOwnEarlierWriteWasApplied(t *testing.T) {
	update := func(id NodeID, value int64) func(*BadgerTransaction) error {
		return func(tx *BadgerTransaction) error {
			return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: &Node{ID: id, Properties: map[string]any{"v": value}}, Policy: ClientNodeEdits})
		}
	}
	version := Constraint{Name: "version", Type: ConstraintTemporal, Label: "Version", Properties: []string{"key", "from", "to"}}
	from := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for name, direct := range map[string]func(*BadgerEngine, *BadgerTransaction) error{
		"temporal constraint": func(_ *BadgerEngine, tx *BadgerTransaction) error {
			_, err := tx.CreateNode(context.Background(), &Node{ID: "test:version", Labels: []string{"Version"}, Properties: map[string]any{"key": "value", "from": from, "to": from.Add(time.Hour)}})
			return err
		},
		"captured changes": func(store *BadgerEngine, _ *BadgerTransaction) error {
			store.SetChangeCapture("test", ChangeCaptureFull)
			return nil
		},
	} {
		t.Run(name, func(t *testing.T) {
			store := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, lowMemory: true})
			require.NoError(t, store.GetSchemaForNamespace("test").AddConstraint(version))
			for _, id := range []NodeID{"test:value", "test:other"} {
				_, err := store.CreateNode(t.Context(), &Node{ID: id, Properties: map[string]any{"v": int64(0)}})
				require.NoError(t, err)
			}
			require.NoError(t, store.FlushWriteBehind(context.Background()))
			bufferedWrite(t, store, update("test:value", 1))
			_, err := store.writeBehind.rotate(t.Context())
			require.NoError(t, err)
			bufferedWrite(t, store, update("test:other", 1))
			require.EqualValues(t, 1, store.writeBehind.readEpoch.Load()&1)

			bufferedWrite(t, store, func(tx *BadgerTransaction) error {
				if err := update("test:value", 2)(tx); err != nil {
					return err
				}
				store.writeBehind.drainOne(true, nil) // the first write, not the other node's
				require.EqualValues(t, 1, store.writeBehind.readEpoch.Load()&1, "the buffer is not empty")
				return direct(store, tx)
			})
			for range 2 { // and it stays the last one when the buffer is emptied, by this call: the fixture has no worker
				node, err := store.GetNode(t.Context(), "test:value")
				require.NoError(t, err)
				require.EqualValues(t, 2, node.Properties["v"])
				require.NoError(t, store.FlushWriteBehind(context.Background()))
			}
		})
	}
}

func TestWriteBehindAppendAloneKeepsNativeReadView(t *testing.T) {
	ctx := t.Context()
	store := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, lowMemory: true})
	for _, id := range []NodeID{"test:value", "test:other"} {
		_, err := store.CreateNode(ctx, &Node{ID: id, Properties: map[string]any{"v": int64(0)}})
		require.NoError(t, err)
	}
	require.NoError(t, store.FlushWriteBehind(context.WithoutCancel(ctx)))
	update := func(tx *BadgerTransaction, id NodeID, value int64) error {
		return tx.UpdateGraphNode(ctx, NodeUpdateRequest{
			After: &Node{ID: id, Properties: map[string]any{"v": value}}, Policy: ClientNodeEdits,
		})
	}
	bufferedWrite(t, store, func(tx *BadgerTransaction) error { return update(tx, "test:value", 1) })
	_, err := store.writeBehind.rotate(ctx)
	require.NoError(t, err)

	bufferedWrite(t, store, func(tx *BadgerTransaction) error {
		require.NoError(t, update(tx, "test:value", 2))
		bufferedWrite(t, store, func(peer *BadgerTransaction) error { return update(peer, "test:other", 1) })
		require.NotEqual(t, tx.bufferEpoch, store.writeBehind.readEpoch.Load())
		require.Equal(t, tx.badgerReadTs, store.db.oracle.published.Load())
		view := tx.badgerTx
		require.NoError(t, tx.rebaseBadgerAfterDrainLocked(ctx))
		require.Same(t, view, tx.badgerTx, "a buffer-only append did not advance the physical view")

		store.writeBehind.drainOne(true, nil)
		require.Greater(t, store.db.oracle.published.Load(), tx.badgerReadTs)
		require.NoError(t, tx.rebaseBadgerAfterDrainLocked(ctx))
		require.NotSame(t, view, tx.badgerTx, "a replay that advances the physical view still requires rebase")
		return nil
	})
	require.NoError(t, store.FlushWriteBehind(context.WithoutCancel(ctx)))
	for id, expected := range map[NodeID]int64{"test:value": 2, "test:other": 1} {
		node, err := store.GetNode(ctx, id)
		require.NoError(t, err)
		require.Equal(t, expected, node.Properties["v"])
	}
}

// While commits enter the buffer and several flushes retire generations at once,
// the epoch is odd exactly while the buffer holds one, and never comes back.
func TestReadEpochTellsWhetherTheBufferHoldsACommit(t *testing.T) {
	store := newWriteBehindTestEngine(t, time.Millisecond, writeBehindTestOptions{lowMemory: true})
	w := store.writeBehind
	stop := make(chan struct{})
	var running, watching sync.WaitGroup
	for client := range 4 {
		running.Go(func() {
			for n := range 400 {
				bufferedCreate(t, store, &Node{ID: NodeID(fmt.Sprintf("test:%d-%d", client, n))})
				if n%20 == 0 { // lets the buffer become empty as well
					time.Sleep(time.Millisecond)
				}
			}
		})
		running.Go(func() {
			for range 200 {
				if err := w.flushContext(context.Background(), true, false); err != nil {
					t.Error(err)
				}
			}
		})
	}
	var empty, held int
	watching.Go(func() {
		for last := uint64(0); ; {
			select {
			case <-stop:
				return
			default:
			}
			w.mu.RLock()
			epoch, holds := w.readEpoch.Load(), w.queue.ActiveOpsLocked() != 0 || len(w.queue.DrainingLocked()) != 0
			w.mu.RUnlock()
			if holds != (epoch&1 == 1) || epoch < last {
				t.Errorf("epoch %d after %d, the buffer holds a commit: %v", epoch, last, holds)
				return
			}
			last = epoch
			if holds {
				held++
			} else {
				empty++
			}
		}
	})
	running.Wait()
	require.NoError(t, store.FlushWriteBehind(t.Context()))
	close(stop)
	watching.Wait()
	require.Positive(t, held)
	require.Positive(t, empty)
	require.Zero(t, w.readEpoch.Load()&1)
}

// A transaction that is open for long beside busy writers, and reads what they
// write, commits, although many generations retire meanwhile. (With write-behind
// its reads can see later commits, N152-495.)
func TestLongTransactionCommitsBesideAsynchronousWriters(t *testing.T) {
	store := newBackupMomentStore(t, true)
	store.writeBehind.SetDelayBounds(time.Millisecond, 2*time.Millisecond)
	_, err := store.CreateNode(t.Context(), &Node{ID: "test:own", Properties: map[string]any{"v": int64(0)}})
	require.NoError(t, err)
	stop := make(chan struct{})
	var running sync.WaitGroup
	running.Go(func() {
		for value := int64(1); ; value++ {
			select {
			case <-stop:
				return
			default:
				setBackupValue(t, store, "test:value", value)
			}
		}
	})
	defer running.Wait()
	defer close(stop)
	for round := int64(1); round <= 5; round++ {
		tx, err := store.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		_, err = tx.GetNode(t.Context(), "test:value")
		require.NoError(t, err)
		epoch := store.writeBehind.readEpoch.Load()
		time.Sleep(100 * time.Millisecond)
		require.Greater(t, store.writeBehind.readEpoch.Load(), epoch+10)
		_, err = tx.GetNode(t.Context(), "test:value")
		require.NoError(t, err)
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:own", Properties: map[string]any{"v": round}}, Policy: ClientNodeEdits}))
		require.NoError(t, tx.Commit())
		node, err := store.GetNode(t.Context(), "test:own")
		require.NoError(t, err)
		require.Equal(t, round, node.Properties["v"])
	}
}

func TestWriteBehindRebaseReusesOnlyHeadsFromItsRegisteredCut(t *testing.T) {
	ctx := t.Context()
	store := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, lowMemory: true})
	for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
		_, err := store.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, store.FlushWriteBehind(context.WithoutCancel(ctx)))

	tx, err := store.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetImplicit(true))
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.BulkCreateEdges(ctx, []*Edge{
		{ID: "test:e1", StartNode: "test:a", EndNode: "test:b", Type: "LINK"},
		{ID: "test:e2", StartNode: "test:b", EndNode: "test:c", Type: "LINK"},
	}))

	bufferedWrite(t, store, func(peer *BadgerTransaction) error {
		_, err := peer.CreateNode(ctx, &Node{ID: "test:unrelated"})
		return err
	})
	require.NoError(t, store.FlushWriteBehind(context.WithoutCancel(ctx)))
	require.Greater(t, store.db.oracle.published.Load(), tx.badgerReadTs)

	func() {
		tx.mu.Lock()
		defer tx.mu.Unlock()
		require.NoError(t, tx.validateCommitLocked(ctx))
		require.Contains(t, tx.nodeHeadCache, NodeID("test:b"))
		// The marker is never an endpoint. It distinguishes keeping the memo
		// from discarding it and reading the same three heads again.
		tx.nodeHeadCache["test:marker"] = MVCCHead{}
		require.NoError(t, tx.rebaseBadgerAfterDrainLocked(ctx))
		require.Contains(t, tx.nodeHeadCache, NodeID("test:marker"))
	}()

	head := store.mvccNodeHeadKeyStringLookup("test:b")
	require.NotEmpty(t, head)
	require.NoError(t, store.db.Update(func(view *badger.Txn) error {
		return view.Set(head, []byte{mvccHeadCompactVersion})
	}))

	tx.mu.Lock()
	defer tx.mu.Unlock()
	require.ErrorContains(t, tx.rebaseBadgerAfterDrainLocked(ctx), "mvcc head truncated")
	require.NotContains(t, tx.nodeHeadCache, NodeID("test:marker"))
}
