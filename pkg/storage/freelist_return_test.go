package storage

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func forNodesAndRelationships(t *testing.T, run func(t *testing.T, kind byte)) {
	t.Run("nodes", func(t *testing.T) { run(t, freelistKindNode) })
	t.Run("relationships", func(t *testing.T) { run(t, freelistKindEdge) })
}

// freelistFixture is an engine whose list of freed numbers holds 501, 502 and 503.
type freelistFixture struct {
	t    *testing.T
	b    *BadgerEngine
	kind byte
}

func newFreelistFixture(t *testing.T, kind byte) freelistFixture {
	f := freelistFixture{t: t, b: createMVCCBadgerEngine(t), kind: kind}
	freed := []uint64{501, 502, 503}
	require.NoError(t, f.b.withUpdate(t.Context(), updateRequest{metadata: true}, func(txn *badger.Txn) error {
		for _, number := range freed {
			if err := f.b.idDict.stageFreelistNumber(txn, kind, number); err != nil {
				return err
			}
		}
		return nil
	}))
	for _, number := range freed {
		f.b.idDict.publishRetiredNumber(kind, number)
	}
	return f
}

func (f freelistFixture) begin() *badger.Txn {
	f.t.Helper()
	txn, readTs, err := f.b.db.beginTxn(true)
	require.NoError(f.t, err)
	f.t.Cleanup(func() { txn.Discard(); f.b.db.endRead(readTs) })
	return txn
}

func (f freelistFixture) take(txn kvWriter) uint64 {
	f.t.Helper()
	number, found, err := f.b.idDict.popAgedFreelistEntryInTxn(txn, f.kind, 0)
	require.NoError(f.t, err)
	require.True(f.t, found, "a freed number is left")
	return number
}

// One transaction holds the oldest freed number. Another one's search steps over
// it and finds the next, and only then is the first given back. The searches that
// follow must find it, not start behind it.
func TestFreedNumberGivenBackDuringASearchIsFound(t *testing.T) {
	forNodesAndRelationships(t, func(t *testing.T, kind byte) {
		f := newFreelistFixture(t, kind)
		d := f.b.idDict
		first := f.begin()
		require.EqualValues(t, 501, f.take(first))
		giveBack := func() {
			freelistFoundHook.Store(nil)
			d.txnMu.Lock()
			state := d.txnCounters[first]
			delete(d.txnCounters, first)
			d.txnMu.Unlock()
			d.abandonPending(state)
		}
		freelistFoundHook.Store(&giveBack)
		t.Cleanup(func() { freelistFoundHook.Store(nil) })
		require.EqualValues(t, 502, f.take(f.begin()))
		require.EqualValues(t, 501, f.take(f.begin()), "the number that was given back")
		require.EqualValues(t, 503, f.take(f.begin()))
	})
}

// fullBatch is a Badger transaction that has no room for the deletion of the
// entry just claimed.
type fullBatch struct {
	*badger.Txn
	meanwhile func()
}

func (w fullBatch) Delete([]byte) error {
	w.meanwhile()
	return badger.ErrTxnTooBig
}

// A search claims the oldest number and cannot delete its entry. Another search
// has taken the next one meanwhile and moved the place past it. The first number
// is free again and must be found.
func TestFreedNumberWhoseDeletionFailsIsFound(t *testing.T) {
	forNodesAndRelationships(t, func(t *testing.T, kind byte) {
		f := newFreelistFixture(t, kind)
		full := fullBatch{f.begin(), func() { require.EqualValues(t, 502, f.take(f.begin())) }}
		_, _, err := f.b.idDict.popAgedFreelistEntryInTxn(full, kind, 0)
		require.ErrorIs(t, err, badger.ErrTxnTooBig)
		require.EqualValues(t, 2, f.b.idDict.freelistPending(kind).Load())
		require.EqualValues(t, 501, f.take(f.begin()), "the number whose deletion failed")
		require.EqualValues(t, 503, f.take(f.begin()))
		require.Zero(t, f.b.idDict.freelistPending(kind).Load())
	})
}

func freelistNode(name string) *Node {
	return &Node{ID: NodeID("test:" + name), Labels: []string{"X"}}
}

func freelistEdge(name string) *Edge {
	return &Edge{ID: EdgeID("test:" + name), StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"p": int64(1)}}
}

// deleteThree leaves three deleted entities of kind whose numbers the next
// clean-up frees.
func deleteThree(t *testing.T, engine Engine, kind byte) {
	t.Helper()
	ctx := t.Context()
	for _, name := range []string{"a", "b"} {
		_, err := engine.CreateNode(ctx, freelistNode(name))
		require.NoError(t, err)
	}
	for _, name := range []string{"old1", "old2", "old3"} {
		if kind == freelistKindEdge {
			require.NoError(t, engine.CreateEdge(ctx, freelistEdge(name)))
			require.NoError(t, engine.DeleteEdge(ctx, freelistEdge(name).ID))
			continue
		}
		_, err := engine.CreateNode(ctx, freelistNode(name))
		require.NoError(t, err)
		require.NoError(t, engine.DeleteNode(ctx, freelistNode(name).ID))
	}
}

// createBeside frees the three numbers after tx has begun, lets another client
// take the first one and create something, and then creates something in tx.
func createBeside(t *testing.T, b *BadgerEngine, engine Engine, tx *BadgerTransaction, kind byte) {
	t.Helper()
	ctx := t.Context()
	_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
	require.NoError(t, err)
	require.EqualValues(t, 3, b.idDict.freelistPending(kind).Load())
	if kind == freelistKindEdge {
		require.NoError(t, engine.CreateEdge(ctx, freelistEdge("peer")))
		require.NoError(t, tx.CreateEdge(ctx, freelistEdge("mine")))
	} else {
		_, err = engine.CreateNode(ctx, freelistNode("peer"))
		require.NoError(t, err)
		_, err = tx.CreateNode(ctx, freelistNode("mine"))
		require.NoError(t, err)
	}
	require.EqualValues(t, 2, b.idDict.freelistPending(kind).Load(), "tx sees none of the entries and takes a new number")
}

// The place where the search starts may be an entry a transaction cannot see. It
// must not become something the transaction has read: the commit would be
// refused although nothing it depends on has changed.
func TestCommitDoesNotDependOnTheListOfFreedNumbers(t *testing.T) {
	forNodesAndRelationships(t, func(t *testing.T, kind byte) {
		t.Run("written through the journal", func(t *testing.T) {
			t.Cleanup(config.WithWALEnabled())
			b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
			require.NoError(t, err)
			b.idDict.setFreelistTTL(time.Nanosecond)
			dir := t.TempDir()
			journal, err := NewWAL(dir, &WALConfig{Dir: dir, SyncMode: "immediate"})
			require.NoError(t, err)
			engine := NewWALEngine(b, journal)
			t.Cleanup(func() { require.NoError(t, engine.Close()) })
			deleteThree(t, engine, kind)
			tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			createBeside(t, b, engine, tx, kind)
			require.NoError(t, engine.CommitTransaction(t.Context(), tx))
			_, err = engine.CreateNode(t.Context(), freelistNode("later"))
			require.NoError(t, err)
		})
		t.Run("prepared as on a server", func(t *testing.T) {
			b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: t.TempDir(), wal: true, synchronous: true, manualDrain: true})
			b.idDict.setFreelistTTL(time.Nanosecond)
			engine := NewWALEngine(b, b.bufferedCommitWAL)
			deleteThree(t, b, kind)
			tx, err := BeginEntityTransaction(t.Context(), b, CommitModeDirect)
			require.NoError(t, err)
			defer tx.Rollback()
			createBeside(t, b, b, tx, kind)
			prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: tx.ID})
			require.NoError(t, err)
			defer prepared.Abort()
			receipt, err := engine.SubmitEntityCommit(t.Context(), prepared, nil)
			require.NoError(t, err)
			require.NoError(t, receipt.Wait(t.Context()))
			require.NoError(t, prepared.terminal.Err, "the first application must succeed")
			require.Equal(t, CommitApplied, prepared.terminal.State)
		})
	})
}

// A transaction still sees the entry of a number that another client has taken,
// used and deleted since. The number is not freed again before the transaction
// ends, and the transaction must not take it.
func TestOldTransactionDoesNotTakeANumberUsedSince(t *testing.T) {
	forNodesAndRelationships(t, func(t *testing.T, kind byte) {
		b := createMVCCBadgerEngine(t)
		b.idDict.setFreelistTTL(time.Nanosecond)
		ctx := t.Context()
		deleteThree(t, b, kind)
		prune := func() {
			_, err := b.PruneMVCCVersions(ctx, MVCCPruneOptions{})
			require.NoError(t, err)
		}
		create := func(engine interface {
			CreateNode(ctx context.Context, node *Node) (NodeID, error)
			CreateEdge(ctx context.Context, edge *Edge) error
		}, name string) {
			if kind == freelistKindEdge {
				require.NoError(t, engine.CreateEdge(ctx, freelistEdge(name)))
				return
			}
			_, err := engine.CreateNode(ctx, freelistNode(name))
			require.NoError(t, err)
		}
		number := func(name string) uint64 {
			if kind == freelistKindEdge {
				n, found := b.idDict.lookupEdgeNumID(freelistEdge(name).ID)
				require.True(t, found)
				return n
			}
			n, found := b.idDict.lookupNodeNumID(freelistNode(name).ID)
			require.True(t, found)
			return n
		}
		prune()
		tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		defer tx.Rollback()
		create(b, "peer")
		taken := number("peer")
		if kind == freelistKindEdge {
			require.NoError(t, b.DeleteEdge(ctx, freelistEdge("peer").ID))
		} else {
			require.NoError(t, b.DeleteNode(ctx, freelistNode("peer").ID))
		}
		prune()
		create(tx, "mine")
		require.NotEqual(t, taken, number("mine"))
		require.NoError(t, tx.Commit())
		prune()
		seen := map[uint64]string{number("mine"): "mine"}
		for i := range 5 {
			name := fmt.Sprint("next", i)
			create(b, name)
			require.Empty(t, seen[number(name)], "%s has the number of another one", name)
			seen[number(name)] = name
		}
	})
}

// A restored list may hold entries freed later than this clock says. New ones
// must still sort behind them.
func TestRestoreKeepsTheTimeOfTheListOfFreedNumbers(t *testing.T) {
	forNodesAndRelationships(t, func(t *testing.T, kind byte) {
		b := createMVCCBadgerEngine(t)
		stamp := uint64(time.Now().Add(time.Hour).UnixNano())
		require.NoError(t, b.db.Update(func(txn *badger.Txn) error { return txn.Set(freelistKey(kind, stamp, 501), nil) }))
		restored := newIDDictionary()
		require.NoError(t, restored.loadFromBadger(b.db))
		b.idDict.replaceWith(restored)
		require.Greater(t, b.idDict.nextFreedStamp(), stamp)
	})
}

// Restoring an earlier backup must make the whole saved free list reachable,
// even when this dictionary already consumed it and advanced its cursor.
func TestFreelistRestoreResetsConsumedCursor(t *testing.T) {
	forNodesAndRelationships(t, func(t *testing.T, kind byte) {
		b := createMVCCBadgerEngine(t)
		b.idDict.setFreelistTTL(time.Nanosecond)
		deleteThree(t, b, kind)
		_, err := b.PruneMVCCVersions(t.Context(), MVCCPruneOptions{})
		require.NoError(t, err)
		backup := filepath.Join(t.TempDir(), "reuse.backup")
		require.NoError(t, b.Backup(backup))
		takeAll := func() []uint64 {
			var numbers []uint64
			for i := range 3 {
				name := fmt.Sprint("restored", i)
				var num uint64
				var found bool
				if kind == freelistKindNode {
					_, err := b.CreateNode(t.Context(), freelistNode(name))
					require.NoError(t, err)
					num, found = b.idDict.lookupNodeNumID(freelistNode(name).ID)
				} else {
					require.NoError(t, b.CreateEdge(t.Context(), freelistEdge(name)))
					num, found = b.idDict.lookupEdgeNumID(freelistEdge(name).ID)
				}
				require.True(t, found)
				numbers = append(numbers, num)
			}
			require.Zero(t, b.idDict.freelistPending(kind).Load())
			return numbers
		}
		before := takeAll()
		require.NoError(t, b.Restore(backup))
		require.EqualValues(t, 3, b.idDict.freelistPending(kind).Load())
		require.Equal(t, before, takeAll())
	})
}
