package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/hbdb"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// Tests for the writes that go on while a large commit is written.

const besideLargeNodes = 6000

// duringLargeCommit runs do once, between two batches of the large commit that
// commit writes. do runs on the committing goroutine, so everything it waits for
// has to get past the large commit.
func duringLargeCommit(t *testing.T, commit func(), do func()) {
	t.Helper()
	var once sync.Once
	ran := false
	restore := setLargeCommitBatchHook(func(int) error {
		once.Do(func() { ran = true; do() })
		return nil
	})
	defer restore()
	commit()
	require.True(t, ran, "precondition: the commit needed several batches")
}

// within fails the test when do needs longer than a small write may.
func within(t *testing.T, what string, do func() error) {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- do() }()
	select {
	case err := <-done:
		require.NoError(t, err, what)
	case <-time.After(20 * time.Second):
		t.Fatalf("%s waited for the large commit", what)
	}
}

// startWaiting starts do and checks that it does not end while the large commit
// is written. The returned channel has its result.
func startWaiting(t *testing.T, what string, do func() error) <-chan error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- do() }()
	select {
	case err := <-done:
		t.Errorf("%s did not wait for the large commit (%v)", what, err)
		done <- err
	case <-time.After(300 * time.Millisecond):
	}
	return done
}

func requireEnds(t *testing.T, what string, done <-chan error) error {
	t.Helper()
	select {
	case err := <-done:
		return err
	case <-time.After(30 * time.Second):
		t.Fatalf("%s did not end after the large commit", what)
		return nil
	}
}

func inTx(engine interface {
	BeginTransaction(context.Context, BeginRequest) (*BadgerTransaction, error)
}, do func(tx *BadgerTransaction) error) error {
	tx, err := engine.BeginTransaction(context.Background(), OrdinaryBegin)
	if err != nil {
		return err
	}
	if err := do(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	return tx.Commit()
}

func commitLargeCreate(t *testing.T, engine *BadgerEngine) {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	stageLargeCreate(t, tx, besideLargeNodes)
	require.NoError(t, tx.Commit())
}

func smallNode(id NodeID) *Node {
	return &Node{ID: id, Labels: []string{"Small"}, Properties: map[string]any{"v": int64(1)}}
}

// keysWrittenOnBothSides lists the keys that have a version inside the open
// block and one that was written below it since the block was opened.
func keysWrittenOnBothSides(t *testing.T, m *managedBadgerDB, since uint64) []string {
	t.Helper()
	m.oracle.mu.Lock()
	block := m.oracle.block
	m.oracle.mu.Unlock()
	require.NotZero(t, block, "precondition: a large commit is under way")
	txn := m.DB.NewTransactionAt(^uint64(0), false)
	defer txn.Discard()
	it := txn.NewIterator(badger.IteratorOptions{AllVersions: true, SinceTs: since})
	defer it.Close()
	sides := map[string]int{}
	for it.Rewind(); it.Valid(); it.Next() {
		side := 1
		if it.Item().Version() >= block {
			side = 2
		}
		sides[string(it.Item().Key())] |= side
	}
	var both []string
	for key, side := range sides {
		if side == 3 {
			both = append(both, fmt.Sprintf("%q", key))
		}
	}
	return both
}

// Saves land between the batches of a large commit and are visible at once; of
// the large commit nothing is seen until all of it is.
func TestLargeCommit_SavesLandBetweenItsBatches(t *testing.T) {
	dir := t.TempDir()
	engine := openLargeCommitTestEngine(t, dir)
	for _, id := range []NodeID{"test:a", "test:b", "test:c"} {
		_, err := engine.CreateNode(t.Context(), smallNode(id))
		require.NoError(t, err)
	}
	var both []string
	duringLargeCommit(t, func() { commitLargeCreate(t, engine) }, func() {
		since := engine.db.oracle.published.Load()
		within(t, "a new node", func() error {
			_, err := engine.CreateNode(context.Background(), smallNode("test:between"))
			return err
		})
		within(t, "a changed property", func() error {
			return inTx(engine, func(tx *BadgerTransaction) error {
				after := smallNode("test:a")
				after.Properties["v"] = int64(2)
				return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits})
			})
		})
		within(t, "a new relationship", func() error {
			return inTx(engine, func(tx *BadgerTransaction) error {
				return tx.CreateEdge(context.Background(), &Edge{ID: "test:ab", StartNode: "test:a", EndNode: "test:b", Type: "NEXT"})
			})
		})
		within(t, "a deleted node", func() error {
			return inTx(engine, func(tx *BadgerTransaction) error {
				return tx.DeleteGraphNode(context.Background(), "test:c", CascadeEdges)
			})
		})
		node, err := engine.GetNode(t.Context(), "test:a")
		require.NoError(t, err)
		require.Equal(t, int64(2), node.Properties["v"])
		_, err = engine.GetNode(t.Context(), "test:between")
		require.NoError(t, err)
		_, err = engine.GetNode(t.Context(), "test:c")
		require.ErrorIs(t, err, ErrNotFound)
		require.Zero(t, countBigNodes(t, engine))
		both = keysWrittenOnBothSides(t, engine.db, since)
	})
	require.Empty(t, both, "saves of other entities share no key with the large commit")

	check := func(engine *BadgerEngine) {
		require.Equal(t, besideLargeNodes, countBigNodes(t, engine))
		node, err := engine.GetNode(t.Context(), "test:a")
		require.NoError(t, err)
		require.Equal(t, int64(2), node.Properties["v"])
		_, err = engine.GetNode(t.Context(), "test:c")
		require.ErrorIs(t, err, ErrNotFound)
		edge, err := engine.GetEdgeBetween(t.Context(), "test:a", "test:b", "NEXT")
		require.NoError(t, err)
		require.NotNil(t, edge)
		// Both sides made relationships of this type.
		count, err := engine.EdgeCountByType(t.Context(), "NEXT")
		require.NoError(t, err)
		require.EqualValues(t, besideLargeNodes, count)
		nodes, err := engine.NodeCount(t.Context())
		require.NoError(t, err)
		require.EqualValues(t, besideLargeNodes+3, nodes)
		requireCountsMatchTheStore(t, engine)
	}
	check(engine)
	require.NoError(t, engine.Close())
	engine = openLargeCommitTestEngine(t, dir)
	defer engine.Close()
	check(engine)
}

// requireCountsMatchTheStore compares the derived relationship counts with a
// count of the stored relationships.
func requireCountsMatchTheStore(t *testing.T, engine *BadgerEngine) {
	t.Helper()
	engine.edgeTypeCountWriteMu.Lock()
	defer engine.edgeTypeCountWriteMu.Unlock()
	read, err := engine.checkStore(t.Context(), storeChecks{types: true})
	require.NoError(t, err)
	actual := read.types
	require.NoError(t, engine.db.View(func(txn *badger.Txn) error {
		for key, want := range actual.startLabels {
			got, err := engine.readEdgeTypeLabelCountInTxn(txn, prefixMVCCMetaEdgeTypeStartLabelCount, key.namespace, key.label, key.edgeType)
			require.NoError(t, err)
			require.Equal(t, want, got, "relationships %v by start label", key)
		}
		for key, want := range actual.endLabels {
			got, err := engine.readEdgeTypeLabelCountInTxn(txn, prefixMVCCMetaEdgeTypeEndLabelCount, key.namespace, key.label, key.edgeType)
			require.NoError(t, err)
			require.Equal(t, want, got, "relationships %v by end label", key)
		}
		return nil
	}))
}

// A save of a node the large commit changes waits for it, and is then applied on
// top of it. A transaction that began before the large commit ended and read the
// old state fails.
func TestLargeCommit_SavesOfItsOwnNodesWait(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	_, err := engine.CreateNode(t.Context(), smallNode("test:shared"))
	require.NoError(t, err)
	change := func(v int64) func(tx *BadgerTransaction) error {
		return func(tx *BadgerTransaction) error {
			node, err := tx.GetNode(context.Background(), "test:shared")
			if err != nil {
				return err
			}
			node.Properties["v"] = v
			return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
		}
	}
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	stageLargeCreate(t, tx, besideLargeNodes)
	require.NoError(t, change(10)(tx))
	var old *BadgerTransaction
	var waiting <-chan error
	duringLargeCommit(t, func() { require.NoError(t, tx.Commit()) }, func() {
		old, err = engine.BeginTransaction(context.Background(), OrdinaryBegin)
		require.NoError(t, err)
		_, err := old.GetNode(context.Background(), "test:shared")
		require.NoError(t, err)
		waiting = startWaiting(t, "a save of the same node", func() error {
			for {
				if err := inTx(engine, change(20)); !errors.Is(err, ErrConflict) {
					return err
				}
				time.Sleep(time.Millisecond)
			}
		})
	})
	require.NoError(t, requireEnds(t, "a save of the same node", waiting))
	node, err := engine.GetNode(t.Context(), "test:shared")
	require.NoError(t, err)
	require.Equal(t, int64(20), node.Properties["v"])
	err = change(30)(old)
	if err == nil {
		err = old.Commit()
	} else {
		_ = old.Rollback()
	}
	require.ErrorIs(t, err, ErrConflict, "it read the state before the large commit")
}

// Two saves of the same unique value never both succeed, also when one of them is
// a large commit under way.
func TestLargeCommit_UniqueValueIsClaimed(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	require.NoError(t, engine.GetSchemaForNamespace("test").AddUniqueConstraint("small_v", "Small", "v"))
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	stageLargeCreate(t, tx, besideLargeNodes)
	_, err = tx.CreateNode(t.Context(), smallNode("test:first"))
	require.NoError(t, err)
	var waiting <-chan error
	duringLargeCommit(t, func() { require.NoError(t, tx.Commit()) }, func() {
		waiting = startWaiting(t, "a node with the same unique value", func() error {
			return inTx(engine, func(tx *BadgerTransaction) error {
				_, err := tx.CreateNode(context.Background(), smallNode("test:second"))
				return err
			})
		})
	})
	require.Error(t, requireEnds(t, "a node with the same unique value", waiting))
	_, err = engine.GetNode(t.Context(), "test:second")
	require.ErrorIs(t, err, ErrNotFound)
}

// Engine writes that hold no entity locks, value-log cleaning, whole-store
// actions and another large commit wait.
func TestLargeCommit_WritesWithoutLocksWait(t *testing.T) {
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	waits := map[string]func() error{
		"maintenance": func() error {
			return engine.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
				return txn.Set([]byte{prefixMVCCMeta, 0xfe}, []byte("x"))
			})
		},
		"value-log cleaning": func() error {
			if err := engine.db.RunValueLogGC(context.Background(), 0.5); !errors.Is(err, badger.ErrNoRewrite) {
				return err
			}
			return nil
		},
		"a prefix drop": func() error {
			return engine.db.DropPrefix(context.Background(), prefixDropOptions{engine: engine, metadata: true}, []byte{prefixMVCCMeta, 0xfe})
		},
		"another large commit": func() error {
			return inTx(engine, func(tx *BadgerTransaction) error {
				for i := range besideLargeNodes {
					if _, err := tx.CreateNode(context.Background(), &Node{ID: NodeID(fmt.Sprintf("test:other-%d", i)), Labels: []string{"Other"}, Properties: map[string]any{"i": int64(i), "pad": "0123456789abcdef"}}); err != nil {
						return err
					}
				}
				return nil
			})
		},
	}
	started := map[string]<-chan error{}
	duringLargeCommit(t, func() { commitLargeCreate(t, engine) }, func() {
		for what, do := range waits {
			if what == "another large commit" {
				started[what] = startWaiting(t, what, do)
				continue
			}
			started[what] = startWaiting(t, what, do)
		}
		// The waiting ones do not stop a save either.
		within(t, "a save", func() error {
			_, err := engine.CreateNode(context.Background(), smallNode("test:beside"))
			return err
		})
	})
	for what, done := range started {
		require.NoError(t, requireEnds(t, what, done), what)
	}
	require.Equal(t, besideLargeNodes, countBigNodes(t, engine))
	others, err := engine.GetNodesByLabel(t.Context(), "Other")
	require.NoError(t, err)
	require.Len(t, others, besideLargeNodes)
}

// A failed large commit takes back exactly its own writes. A relationship
// between the same two nodes that is deleted meanwhile stays deleted, and the
// names of properties it introduced stay readable for the saves that use them.
func TestLargeCommit_FailureKeepsTheSavesOfTheMeantime(t *testing.T) {
	dir := t.TempDir()
	engine := openLargeCommitTestEngine(t, dir)
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := engine.CreateNode(t.Context(), smallNode(id))
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(t.Context(), &Edge{ID: "test:old", StartNode: "test:a", EndNode: "test:b", Type: "R"}))

	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	stageLargeCreate(t, tx, besideLargeNodes)
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{ID: "test:new", StartNode: "test:a", EndNode: "test:b", Type: "R"}))
	_, err = tx.CreateNode(t.Context(), &Node{ID: "test:names", Labels: []string{"Names"}, Properties: map[string]any{"firstSeenInTheLargeCommit": int64(1)}})
	require.NoError(t, err)

	injected := errors.New("injected batch failure")
	batch := 0
	restore := setLargeCommitBatchHook(func(int) error {
		if batch++; batch != 2 {
			return nil
		}
		within(t, "a node with the new property name", func() error {
			_, err := engine.CreateNode(context.Background(), &Node{ID: "test:kept", Labels: []string{"Small"}, Properties: map[string]any{"firstSeenInTheLargeCommit": int64(7)}})
			return err
		})
		within(t, "a deleted relationship", func() error {
			return inTx(engine, func(tx *BadgerTransaction) error { return tx.DeleteEdge(context.Background(), "test:old") })
		})
		return injected
	})
	require.ErrorIs(t, tx.Commit(), injected)
	restore()

	check := func(engine *BadgerEngine) {
		require.Zero(t, countBigNodes(t, engine))
		_, err := engine.GetNode(t.Context(), "test:names")
		require.ErrorIs(t, err, ErrNotFound)
		kept, err := engine.GetNode(t.Context(), "test:kept")
		require.NoError(t, err)
		require.Equal(t, int64(7), kept.Properties["firstSeenInTheLargeCommit"])
		edge, err := engine.GetEdgeBetween(t.Context(), "test:a", "test:b", "R")
		require.True(t, err == nil || errors.Is(err, ErrNotFound), "%v", err)
		require.Nil(t, edge)
		requireNoLargeCommitIntent(t, engine)
		requireCountsMatchTheStore(t, engine)
	}
	check(engine)
	_, err = engine.CreateNode(t.Context(), smallNode("test:after"))
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	engine = openLargeCommitTestEngine(t, dir)
	defer engine.Close()
	check(engine)
	commitLargeCreate(t, engine)
	require.Equal(t, besideLargeNodes, countBigNodes(t, engine))
}

// Buffered saves are applied by their own worker, which takes the count lock a
// large commit needs at its end. Neither stops the other.
func TestLargeCommit_BufferedSavesGoOn(t *testing.T) {
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: t.TempDir(), LowMemory: true, WriteBehind: true, WriteBehindInterval: 2 * time.Millisecond}))
	require.NoError(t, err)
	defer engine.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	var made atomic.Int64
	for w := range 3 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if err := inTx(engine, func(tx *BadgerTransaction) error {
					a, b := NodeID(fmt.Sprintf("test:s%d-%d-a", w, i)), NodeID(fmt.Sprintf("test:s%d-%d-b", w, i))
					for _, id := range []NodeID{a, b} {
						if _, err := tx.CreateNode(context.Background(), smallNode(id)); err != nil {
							return err
						}
					}
					return tx.CreateEdge(context.Background(), &Edge{ID: EdgeID(a) + "-e", StartNode: a, EndNode: b, Type: "NEXT"})
				}); err != nil {
					t.Errorf("a buffered save: %v", err)
					return
				}
				made.Add(1)
			}
		})
	}
	done := make(chan error, 1)
	go func() {
		tx, err := engine.BeginTransaction(context.Background(), OrdinaryBegin)
		if err == nil {
			stageLargeCreate(t, tx, besideLargeNodes)
			err = tx.Commit()
		}
		done <- err
	}()
	err = requireEnds(t, "the large commit", done)
	close(stop)
	wg.Wait()
	require.NoError(t, err)
	require.NoError(t, engine.FlushWriteBehind(t.Context()))
	require.Equal(t, besideLargeNodes, countBigNodes(t, engine))
	count, err := engine.EdgeCountByType(t.Context(), "NEXT")
	require.NoError(t, err)
	require.EqualValues(t, int64(besideLargeNodes-1)+made.Load(), count)
	requireCountsMatchTheStore(t, engine)
}

// No timestamp is given twice: not after a landing, not after a rollback, and not
// after a crash between the last batch and the landing.
func TestLargeCommit_TimestampsAreNeverReused(t *testing.T) {
	dir := t.TempDir()
	opts := badger.DefaultOptions(filepath.Join(dir, "a")).WithLogger(nil)
	m, err := fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(opts))
	require.NoError(t, err)
	seen := map[uint64]string{}
	see := func(m *managedBadgerDB, when string) {
		txn := m.DB.NewTransactionAt(^uint64(0), false)
		defer txn.Discard()
		it := txn.NewIterator(badger.IteratorOptions{AllVersions: true})
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			seen[it.Item().Version()] = when
		}
	}
	requireFresh := func(m *managedBadgerDB, when string) {
		ts, err := m.oracle.assign()
		require.NoError(t, err)
		m.oracle.finish(ts)
		for used := range seen {
			require.Greater(t, ts, used, when)
		}
		seen[ts] = when
	}
	put := func(m *managedBadgerDB, key, value string) {
		require.NoError(t, m.Update(func(txn *badger.Txn) error { return txn.Set([]byte(key), []byte(value)) }))
	}
	put(m, "k", "0")
	large := func(end func(lc *largeCommit, last *batchWriter)) {
		lc, err := m.beginLargeCommitContext(t.Context(), largeCommitOptions{})
		require.NoError(t, err)
		w := &batchWriter{to: lc}
		for i := range 3 {
			require.NoError(t, w.write(t.Context(), func(txn *badger.Txn) error { return txn.Set([]byte(fmt.Sprintf("big-%d", i)), []byte("x")) }))
			require.NoError(t, w.flush(t.Context()))
		}
		require.NoError(t, m.commitBatch(t.Context(), func() *badger.Txn {
			txn := m.openBatch()
			require.NoError(t, txn.Set([]byte("beside"), []byte("x")))
			return txn
		}()))
		end(lc, w)
	}
	large(func(lc *largeCommit, w *batchWriter) { require.NoError(t, lc.finish(w, nil, nil)) })
	see(m, "landed")
	requireFresh(m, "after a landing")
	large(func(lc *largeCommit, w *batchWriter) { require.NoError(t, lc.abort()) })
	see(m, "rolled back")
	requireFresh(m, "after a rollback")
	// The server dies after the last batch, before the landing.
	large(func(lc *largeCommit, w *batchWriter) {
		require.NoError(t, m.syncIfPersistent())
		require.NoError(t, w.write(t.Context(), func(txn *badger.Txn) error { return txn.Delete(largeCommitIntentKey) }))
		require.NoError(t, w.flush(t.Context()))
	})
	see(m, "written, not landed")
	require.NoError(t, m.DB.Close())
	m, err = fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(opts))
	require.NoError(t, err)
	requireFresh(m, "after a crash before the landing")
	require.NoError(t, m.View(func(txn *badger.Txn) error {
		requireValue(t, txn, "big-2", "x")
		requireValue(t, txn, "beside", "x")
		return nil
	}))
	// The server dies in the middle.
	large(func(*largeCommit, *batchWriter) {})
	see(m, "written in part")
	require.NoError(t, m.DB.Close())
	m, err = fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(opts))
	require.NoError(t, err)
	see(m, "rolled back at open")
	requireFresh(m, "after a crash in the middle")
	require.NoError(t, m.Close())
}

// While the high versions of a large commit lie in the files and are not visible,
// compaction drops no version a reader still needs; neither after a rollback.
func TestLargeCommit_CompactionKeepsWhatReadersNeed(t *testing.T) {
	for _, keep := range []int{1, 3} {
		for _, fail := range []bool{false, true} {
			t.Run(fmt.Sprintf("keep=%d/rollback=%t", keep, fail), func(t *testing.T) {
				opts := badger.DefaultOptions(t.TempDir()).WithLogger(nil).WithNumVersionsToKeep(keep).WithMemTableSize(1 << 20).WithValueThreshold(1 << 10).WithNumCompactors(2)
				m, err := fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(opts))
				require.NoError(t, err)
				defer m.Close()
				pad := make([]byte, 200)
				value := func(v uint64) []byte { return binary.BigEndian.AppendUint64(append([]byte(nil), pad...), v) }
				const n = 3000
				writeAll := func(w *batchWriter, v uint64) {
					for i := range n {
						require.NoError(t, w.write(t.Context(), func(txn *badger.Txn) error {
							return txn.Set([]byte(fmt.Sprintf("k-%05d", i)), value(v))
						}))
					}
				}
				requireAll := func(txn *badger.Txn, v uint64) {
					t.Helper()
					for i := range n {
						item, err := txn.Get([]byte(fmt.Sprintf("k-%05d", i)))
						require.NoError(t, err)
						got, err := item.ValueCopy(nil)
						require.NoError(t, err)
						require.Equal(t, v, binary.BigEndian.Uint64(got[len(pad):]))
					}
				}
				all := func(v uint64) {
					wb := m.NewWriteBatch(t.Context())
					writeAll(&wb.w, v)
					require.NoError(t, wb.Flush())
				}
				for v := range uint64(4) {
					all(v)
				}
				reader, readTs, err := m.beginTxn(false)
				require.NoError(t, err)

				lc, err := m.beginLargeCommitContext(t.Context(), largeCommitOptions{})
				require.NoError(t, err)
				w := &batchWriter{to: lc}
				writeAll(w, 100)
				require.NoError(t, w.flush(t.Context()))
				// Small commits move the discard limit as far as it goes.
				small := func(i int) {
					txn := m.openBatch()
					require.NoError(t, txn.Set([]byte(fmt.Sprintf("small-%d", i)), pad))
					require.NoError(t, m.commitBatch(t.Context(), txn))
					m.advanceDiscardTs()
				}
				compact := func() {
					for i := range 50 {
						small(i)
					}
					require.NoError(t, m.DB.Flatten(2))
				}
				compact()
				requireAll(reader, 3)
				reader.Discard()
				m.endRead(readTs)
				compact()
				require.NoError(t, m.View(func(txn *badger.Txn) error { requireAll(txn, 3); return nil }))
				want := uint64(100)
				if fail {
					want = 3
					require.NoError(t, lc.abort())
				} else {
					require.NoError(t, lc.finish(w, nil, nil))
				}
				require.NoError(t, m.View(func(txn *badger.Txn) error { requireAll(txn, want); return nil }))
				compact()
				require.NoError(t, m.View(func(txn *badger.Txn) error { requireAll(txn, want); return nil }))
				all(200)
				compact()
				require.NoError(t, m.View(func(txn *badger.Txn) error { requireAll(txn, 200); return nil }))
			})
		}
	}
}

// A look back in time shows the state before a large commit and after it, also
// for a node a save changed meanwhile, with and without kept history.
func TestLargeCommit_LooksBackInTime(t *testing.T) {
	for _, keep := range []int{0, 3} {
		t.Run(fmt.Sprintf("history=%d", keep), func(t *testing.T) {
			engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: t.TempDir(), LowMemory: true, EngineOptions: EngineOptions{RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: keep}}}))
			require.NoError(t, err)
			defer engine.Close()
			set := func(tx *BadgerTransaction, id NodeID, v int64) error {
				after := smallNode(id)
				after.Properties["v"] = v
				return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits})
			}
			for _, id := range []NodeID{"test:in", "test:beside"} {
				_, err := engine.CreateNode(t.Context(), smallNode(id))
				require.NoError(t, err)
			}
			before := engine.currentMVCCReadVersion("test")
			time.Sleep(5 * time.Millisecond)
			tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			stageLargeCreate(t, tx, besideLargeNodes)
			require.NoError(t, set(tx, "test:in", 2))
			duringLargeCommit(t, func() { require.NoError(t, tx.Commit()) }, func() {
				within(t, "a save", func() error {
					return inTx(engine, func(tx *BadgerTransaction) error { return set(tx, "test:beside", 2) })
				})
				node, err := engine.GetNode(t.Context(), "test:in")
				require.NoError(t, err)
				require.Equal(t, int64(1), node.Properties["v"])
			})
			time.Sleep(5 * time.Millisecond)
			after := engine.currentMVCCReadVersion("test")
			for _, id := range []NodeID{"test:in", "test:beside"} {
				node, err := engine.GetNodeVisibleAt(t.Context(), id, after)
				require.NoError(t, err)
				require.Equal(t, int64(2), node.Properties["v"], id)
				if keep > 0 {
					node, err = engine.GetNodeVisibleAt(t.Context(), id, before)
					require.NoError(t, err)
					require.Equal(t, int64(1), node.Properties["v"], id)
				}
			}
		})
	}
}

// A full backup taken while a large commit is written holds none of it; the next
// one from its mark holds all of it and every save of the meantime.
func TestLargeCommit_BackupsAroundIt(t *testing.T) {
	m, err := fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(badger.DefaultOptions(t.TempDir()).WithLogger(nil)))
	require.NoError(t, err)
	defer m.Close()
	small := func(key string) {
		txn := m.openBatch()
		require.NoError(t, txn.Set([]byte(key), []byte("x")))
		require.NoError(t, m.commitBatch(t.Context(), txn))
	}
	small("before")
	lc, err := m.beginLargeCommitContext(t.Context(), largeCommitOptions{})
	require.NoError(t, err)
	w := &batchWriter{to: lc}
	big := func(key string) {
		require.NoError(t, w.write(t.Context(), func(txn *badger.Txn) error { return txn.Set([]byte(key), []byte("x")) }))
		require.NoError(t, w.flush(t.Context()))
	}
	big("big-1")
	small("between-1")
	full, err := os.Create(filepath.Join(t.TempDir(), "full"))
	require.NoError(t, err)
	defer full.Close()
	mark, err := m.Backup(full, 0)
	require.NoError(t, err)
	small("between-2")
	big("big-2")
	require.NoError(t, lc.finish(w, nil, nil))
	small("after")
	next, err := os.Create(filepath.Join(t.TempDir(), "next"))
	require.NoError(t, err)
	defer next.Close()
	_, err = m.Backup(next, mark)
	require.NoError(t, err)

	restored, err := fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(badger.DefaultOptions(t.TempDir()).WithLogger(nil)))
	require.NoError(t, err)
	defer restored.Close()
	has := func(key string) bool {
		found := false
		require.NoError(t, restored.View(func(txn *badger.Txn) error {
			_, err := txn.Get([]byte(key))
			found = err == nil
			return nil
		}))
		return found
	}
	load := func(file *os.File) {
		_, err := file.Seek(0, io.SeekStart)
		require.NoError(t, err)
		require.NoError(t, restored.Load(t.Context(), file, 16))
	}
	load(full)
	for key, want := range map[string]bool{"before": true, "between-1": true, "big-1": false, "between-2": false, "big-2": false, "after": false} {
		require.Equal(t, want, has(key), "%s in the full backup", key)
	}
	load(next)
	for _, key := range []string{"before", "between-1", "between-2", "big-1", "big-2", "after"} {
		require.True(t, has(key), "%s after the next backup", key)
	}
}

// A reader memory made after a large commit reported its nodes and before it
// landed must not trust what it sees until then.
func TestLargeCommit_LastAssignedCoversTheOpenBlock(t *testing.T) {
	m, err := fixtureowner.OwnResult[*managedBadgerDB](t, nil)(openManagedBadger(badger.DefaultOptions("").WithInMemory(true).WithLogger(nil)))
	require.NoError(t, err)
	defer m.Close()
	lc, err := m.beginLargeCommitContext(t.Context(), largeCommitOptions{})
	require.NoError(t, err)
	w := &batchWriter{to: lc}
	require.NoError(t, w.write(t.Context(), func(txn *badger.Txn) error { return txn.Set([]byte("k"), []byte("x")) }))
	require.NoError(t, w.flush(t.Context()))
	require.Equal(t, lc.lastTs, m.oracle.lastAssigned())
	require.Less(t, m.oracle.published.Load(), lc.intentTs)
	require.NoError(t, lc.finish(w, nil, nil))
	require.Equal(t, m.oracle.lastAssigned(), m.oracle.published.Load())
}

// powerCut keeps what is durable: the store as of its last sync, and each journal
// file as long as it was at the journal's last sync.
type powerCut struct {
	t             *testing.T
	db, wal, keep string
	mu            sync.Mutex
	store         string
	journal       map[string]int64
	states        []powerCutState
	acked         atomic.Int64
}

type powerCutState struct {
	dir   string
	when  string
	acked int64
}

func (p *powerCut) copyStore() string {
	for try := 0; ; try++ {
		to := filepath.Join(p.keep, fmt.Sprintf("store-%d-%d", len(p.states), try))
		before := listFiles(p.t, p.db)
		err := os.CopyFS(to, os.DirFS(p.db))
		if err == nil && fmt.Sprint(before) == fmt.Sprint(listFiles(p.t, p.db)) {
			return to
		}
		// Badger replaced a file meanwhile.
		require.NoError(p.t, os.RemoveAll(to))
		require.Less(p.t, try, 200, "the store never stood still: %v", err)
		time.Sleep(5 * time.Millisecond)
	}
}

func listFiles(t *testing.T, dir string) map[string]int64 {
	files := map[string]int64{}
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	for _, entry := range entries {
		if info, err := entry.Info(); err == nil && !entry.IsDir() {
			files[entry.Name()] = info.Size()
		}
	}
	return files
}

func (p *powerCut) synced(what string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if what == "store" {
		p.store = p.copyStore()
		p.stateLocked("a sync of the store")
		return
	}
	p.journal = map[string]int64{}
	_ = filepath.Walk(p.wal, func(path string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() {
			name, _ := filepath.Rel(p.wal, path)
			p.journal[name] = info.Size()
		}
		return nil
	})
}

func (p *powerCut) stateLocked(when string) {
	if p.store == "" {
		return
	}
	dir := filepath.Join(p.keep, fmt.Sprintf("state-%d", len(p.states)))
	require.NoError(p.t, os.CopyFS(filepath.Join(dir, "db"), os.DirFS(p.store)))
	require.NoError(p.t, os.MkdirAll(filepath.Join(dir, "wal"), 0o755))
	for name, size := range p.journal {
		data, err := os.ReadFile(filepath.Join(p.wal, name))
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		require.NoError(p.t, err)
		to := filepath.Join(dir, "wal", name)
		require.NoError(p.t, os.MkdirAll(filepath.Dir(to), 0o755))
		require.NoError(p.t, os.WriteFile(to, data[:min(size, int64(len(data)))], 0o600))
	}
	p.states = append(p.states, powerCutState{dir: dir, when: when, acked: p.acked.Load()})
}

// Whatever step of a large commit a power cut hits, the store opens with all of
// it or nothing of it, and with every save that was confirmed before the cut.
func TestLargeCommit_PowerCutAtEveryStep(t *testing.T) {
	cutPowerAtEveryStep(t, true, besideLargeNodes, nil, func(engine *WALEngine) error {
		return inTx(engine, func(tx *BadgerTransaction) error {
			stageLargeCreate(t, tx, besideLargeNodes)
			return nil
		})
	}, func(native *BadgerEngine) int { return countBigNodes(t, native) })
}

// The same for the vectors of one long text, which replace older ones.
func TestLargeCommit_PowerCutAtEveryStepOfAVectorSave(t *testing.T) {
	const before, vectors = 3, 3000
	withVectors := func(n int) *Node {
		node := smallNode("test:text")
		node.ChunkEmbeddings = make([][]float32, n)
		for i := range node.ChunkEmbeddings {
			node.ChunkEmbeddings[i] = make([]float32, 1024)
			for d := range node.ChunkEmbeddings[i] {
				node.ChunkEmbeddings[i][d] = float32(i*d%97) + 0.5
			}
		}
		node.EmbedMeta = map[string]any{"chunk_count": n, "embedding_model": "m", "embedding_dimensions": 1024}
		return node
	}
	// The small profile keeps vectors in the value log, where they take no room in a
	// batch.
	cutPowerAtEveryStep(t, false, vectors, func(engine *WALEngine) error {
		if _, err := engine.CreateNode(context.Background(), smallNode("test:text")); err != nil {
			return err
		}
		return engine.UpdateNodeEmbeddingSidecar(context.Background(), withVectors(before))
	}, func(engine *WALEngine) error {
		return engine.UpdateNodeEmbeddingSidecar(context.Background(), withVectors(vectors))
	}, func(native *BadgerEngine) int {
		node, err := native.GetNode(context.Background(), "test:text")
		require.NoError(t, err)
		if len(node.ChunkEmbeddings) == before {
			return 0
		}
		for i, vector := range node.ChunkEmbeddings {
			require.Len(t, vector, 1024, "vector %d", i)
		}
		return len(node.ChunkEmbeddings)
	})
}

// cutPowerAtEveryStep runs large beside confirmed saves, keeps what a power cut
// would leave after each batch and each sync, and opens every one of these states.
// count tells how much of the large commit is there: whole, or 0.
func cutPowerAtEveryStep(t *testing.T, lowMemory bool, whole int, prepare, large func(*WALEngine) error, count func(*BadgerEngine) int) {
	open := func(dir string) (*BadgerEngine, *WAL, *WALEngine) {
		native, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: filepath.Join(dir, "db"), LowMemory: lowMemory}))
		require.NoError(t, err)
		wal := newSpannedTestWAL(t, filepath.Join(dir, "wal"), nil)
		return native, wal, NewWALEngine(native, wal)
	}
	dir := t.TempDir()
	native, _, engine := open(dir)
	if prepare != nil {
		require.NoError(t, prepare(engine))
	}
	p := &powerCut{t: t, db: filepath.Join(dir, "db"), wal: filepath.Join(dir, "wal"), keep: t.TempDir()}
	hook := p.synced
	durableSyncHook.Store(&hook)
	defer durableSyncHook.Store(nil)
	save := func() error {
		i := p.acked.Load()
		if err := inTx(engine, func(tx *BadgerTransaction) error {
			_, err := tx.CreateNode(context.Background(), smallNode(NodeID(fmt.Sprintf("test:small-%d", i))))
			return err
		}); err != nil {
			return err
		}
		p.acked.Add(1)
		return nil
	}
	require.NoError(t, save())
	require.NoError(t, native.Sync())

	batches := 0
	restore := setLargeCommitBatchHook(func(batch int) error {
		batches++
		within(t, "a save", save)
		p.mu.Lock()
		p.stateLocked(fmt.Sprintf("after batch %d", batch))
		p.mu.Unlock()
		return nil
	})
	require.NoError(t, large(engine))
	restore()
	require.Greater(t, batches, 1, "precondition: the commit needed several batches")
	p.mu.Lock()
	p.stateLocked("after the confirmation")
	p.mu.Unlock()
	confirmed := len(p.states) - 1
	durableSyncHook.Store(nil)
	states := p.states
	require.NoError(t, engine.Close())
	require.Greater(t, len(states), 5)

	none, all := 0, 0
	for i, state := range states {
		native, wal, engine := open(state.dir)
		_, err := RecoverBufferedCommitsAtOpen(native, wal)
		require.NoError(t, err, state.when)
		switch big := count(native); big {
		case 0:
			none++
			require.Less(t, i, confirmed, "the confirmed large commit is lost")
		case whole:
			all++
		default:
			t.Errorf("%s (state %d): %d of %d parts of the large commit", state.when, i, big, whole)
		}
		for n := range state.acked {
			_, err := native.GetNode(t.Context(), NodeID(fmt.Sprintf("test:small-%d", n)))
			require.NoError(t, err, "%s (state %d): the confirmed save %d is lost", state.when, i, n)
		}
		requireNoLargeCommitIntent(t, native)
		requireCountsMatchTheStore(t, native)
		_, err = native.CreateNode(t.Context(), smallNode("test:after-the-cut"))
		require.NoError(t, err, state.when)
		require.NoError(t, engine.Close())
	}
	t.Logf("%d states: %d without the large commit, %d with all of it", len(states), none, all)
	require.Positive(t, none)
	require.Positive(t, all)
}
