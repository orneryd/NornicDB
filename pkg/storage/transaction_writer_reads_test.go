package storage

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/hbdb"
	"github.com/stretchr/testify/require"
)

// withWriterRenewal sets the rule for one test: every commit compares its reads
// itself, or none does.
func withWriterRenewal(t *testing.T, always bool) {
	t.Helper()
	before := writerRenewal
	t.Cleanup(func() { writerRenewal = before })
	writerRenewal = writerRenewalRule{commits: 1 << 62, compared: 1 << 62}
	if always {
		writerRenewal = writerRenewalRule{}
	}
}

func writeRaw(t *testing.T, engine *BadgerEngine, do func(txn *badger.Txn) error) {
	t.Helper()
	require.NoError(t, engine.db.Update(do))
}

// Whatever another commit does to something a transaction has read, the
// transaction gets the same answer whether it compares its reads itself or Badger
// does. The other commit always stands.
func TestWriterReads_SameConflictsAsBadger(t *testing.T) {
	metadata := []byte{prefixMVCCMeta, 0xfd}
	cases := []struct {
		name  string
		peer  func(t *testing.T, engine *BadgerEngine)
		fails bool
	}{
		{name: "nothing", peer: func(*testing.T, *BadgerEngine) {}},
		{name: "another node is saved", peer: func(t *testing.T, engine *BadgerEngine) {
			_, err := engine.CreateNode(t.Context(), smallNode("test:other"))
			require.NoError(t, err)
		}},
		{name: "the node is saved", fails: true, peer: func(t *testing.T, engine *BadgerEngine) {
			require.NoError(t, inTx(engine, func(tx *BadgerTransaction) error {
				after := smallNode("test:base")
				after.Properties["v"] = int64(9)
				return tx.UpdateGraphNode(context.Background(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits})
			}))
		}},
		{name: "the node is deleted", fails: true, peer: func(t *testing.T, engine *BadgerEngine) {
			require.NoError(t, inTx(engine, func(tx *BadgerTransaction) error {
				return tx.DeleteGraphNode(context.Background(), "test:base", CascadeEdges)
			}))
		}},
		{name: "the node's record is written again", fails: true, peer: func(t *testing.T, engine *BadgerEngine) {
			overwriteRaw(t, engine, nodeKey("test:base"))
		}},
		{name: "a missing key is made", fails: true, peer: func(t *testing.T, engine *BadgerEngine) {
			writeRaw(t, engine, func(txn *badger.Txn) error { return txn.Set(metadata, []byte("x")) })
		}},
		{name: "a missing key is made and deleted again", fails: true, peer: func(t *testing.T, engine *BadgerEngine) {
			writeRaw(t, engine, func(txn *badger.Txn) error { return txn.Set(metadata, []byte("x")) })
			writeRaw(t, engine, func(txn *badger.Txn) error { return txn.Delete(metadata) })
		}},
		{name: "a new node is made and deleted again", fails: true, peer: func(t *testing.T, engine *BadgerEngine) {
			_, err := engine.CreateNode(t.Context(), smallNode("test:new"))
			require.NoError(t, err)
			require.NoError(t, engine.DeleteNode(t.Context(), "test:new"))
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			var answers []string
			for _, always := range []bool{false, true} {
				withWriterRenewal(t, always)
				engine := openLargeCommitTestEngine(t, t.TempDir())
				_, err := engine.CreateNode(t.Context(), smallNode("test:base"))
				require.NoError(t, err)
				tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				after := smallNode("test:base")
				after.Properties["v"] = int64(2)
				require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits}))
				_, err = tx.CreateNode(t.Context(), smallNode("test:new"))
				require.NoError(t, err)
				has, err := kvHas(tx.staged(), metadata)
				require.NoError(t, err)
				require.False(t, has)
				require.False(t, tx.writerReads.incomplete)

				c.peer(t, engine)
				err = tx.Commit()
				if c.fails {
					require.ErrorIs(t, err, ErrConflict, "own comparison: %v", always)
				} else {
					require.NoError(t, err, "own comparison: %v", always)
				}
				answers = append(answers, fmt.Sprint(err))
				require.NoError(t, engine.Close())
			}
			require.Equal(t, answers[0], answers[1], "a client sees the same error")
		})
	}
}

// What changes after the transaction has compared its reads is found by Badger: the
// new Badger transaction has read every one of the keys.
func TestWriterReads_BadgerComparesTheRest(t *testing.T) {
	withWriterRenewal(t, true)
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	const n = 50
	for i := range n {
		_, err := engine.CreateNode(t.Context(), smallNode(NodeID(fmt.Sprintf("test:%d", i))))
		require.NoError(t, err)
	}
	for _, changed := range []int{0, n / 2, n - 1} {
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		for i := range n {
			after := smallNode(NodeID(fmt.Sprintf("test:%d", i)))
			after.Properties["v"] = int64(2)
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits}))
		}
		_, err = engine.CreateNode(t.Context(), smallNode(NodeID(fmt.Sprintf("test:beside-%d", changed))))
		require.NoError(t, err)
		old := tx.badgerTx
		require.NoError(t, tx.renewWriterLocked(t.Context()))
		require.NotSame(t, old, tx.badgerTx)
		requireNotedWriterReads(tx)
		overwriteRaw(t, engine, nodeKey(NodeID(fmt.Sprintf("test:%d", changed))))
		writerRenewal = writerRenewalRule{commits: 1 << 62}
		require.ErrorIs(t, tx.Commit(), badger.ErrConflict, "node %d", changed)
		writerRenewal = writerRenewalRule{}
	}
}

// Beside writers that never pause the transaction ends its own rounds and commits.
func TestWriterReads_EndsBesideHeavyWriters(t *testing.T) {
	withWriterRenewal(t, true)
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				if _, err := engine.CreateNode(context.Background(), smallNode(NodeID(fmt.Sprintf("test:w%d-%d", w, i)))); err != nil {
					t.Errorf("a save: %v", err)
					return
				}
			}
		})
	}
	commitLargeCreate(t, engine)
	close(stop)
	wg.Wait()
	require.Equal(t, besideLargeNodes, countBigNodes(t, engine))
	requireCountsMatchTheStore(t, engine)
}

// The rule: few commits or few reads are left to Badger.
func TestWriterReads_Rule(t *testing.T) {
	reads := func(n int) *writerReads { return &writerReads{noted: make([]writerRead, n), commits: 5} }
	require.False(t, reads(1_000_000).renewalPays(5+999), "a million reads beside few commits stay with Badger")
	require.False(t, reads(100).renewalPays(5+50_000), "few reads stay with Badger")
	require.True(t, reads(40_000).renewalPays(5+37_000))
	incomplete := reads(40_000)
	incomplete.incomplete = true
	require.False(t, incomplete.renewalPays(5+37_000))
}

// When the keys come too slowly, the comparison ends and Badger decides, with every
// read of the transaction.
func TestWriterReads_GivesUpWhenItIsSlow(t *testing.T) {
	withWriterRenewal(t, true)
	writerRenewal.perComparison = time.Nanosecond
	engine := openLargeCommitTestEngine(t, t.TempDir())
	defer engine.Close()
	for _, conflict := range []bool{false, true} {
		base := NodeID(fmt.Sprintf("test:base-%t", conflict))
		_, err := engine.CreateNode(t.Context(), smallNode(base))
		require.NoError(t, err)
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		after := smallNode(base)
		after.Properties["v"] = int64(2)
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits}))
		_, err = engine.CreateNode(t.Context(), smallNode(base+"-beside"))
		require.NoError(t, err)
		if conflict {
			overwriteRaw(t, engine, nodeKey(base))
		}
		old := tx.badgerTx
		require.NoError(t, tx.renewWriterLocked(t.Context()))
		require.Same(t, old, tx.badgerTx)
		err = tx.Commit()
		if conflict {
			require.ErrorIs(t, err, badger.ErrConflict)
		} else {
			require.NoError(t, err)
		}
	}
}

// Prints what both comparisons cost: NORNICDB_TEST_WRITER_READS_COST=1.
func TestWriterReads_Cost(t *testing.T) {
	if os.Getenv("NORNICDB_TEST_WRITER_READS_COST") == "" {
		t.Skip("set NORNICDB_TEST_WRITER_READS_COST to measure")
	}
	for _, reads := range []int{40_000, 200_000} {
		for _, commits := range []int{700, 1_000, 5_000, 25_000} {
			for _, always := range []bool{false, true} {
				dir := t.TempDir()
				engine, err := NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir})
				require.NoError(t, err)
				withWriterRenewal(t, always)
				wb := engine.db.NewWriteBatch(t.Context())
				for i := range reads / 2 {
					require.NoError(t, wb.Set([]byte(fmt.Sprintf("\x10\xfd%08d", i)), make([]byte, 200)))
				}
				require.NoError(t, wb.Flush())
				// From here on the keys lie in tables, not in memory.
				require.NoError(t, engine.Close())
				engine, err = NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir})
				require.NoError(t, err)
				tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
				require.NoError(t, err)
				_, err = tx.CreateNode(t.Context(), smallNode("test:new"))
				require.NoError(t, err)
				for _, i := range rand.New(rand.NewPCG(1, 2)).Perm(reads) {
					_, err := kvHas(tx.staged(), []byte(fmt.Sprintf("\x10\xfd%08d", i)))
					require.NoError(t, err)
				}
				var wg sync.WaitGroup
				for w := range 16 {
					wg.Go(func() {
						for i := w; i < commits; i += 16 {
							if err := engine.db.Update(func(txn *badger.Txn) error { return txn.Set([]byte(fmt.Sprintf("\x10\xfc%08d", i)), []byte("x")) }); err != nil {
								t.Error(err)
							}
						}
					})
				}
				wg.Wait()
				own := time.Duration(0)
				if always {
					start := time.Now()
					require.NoError(t, tx.renewWriterLocked(t.Context()))
					own = time.Since(start) / writerRenewals // it has no limit here
					writerRenewal = writerRenewalRule{commits: 1 << 62}
				}
				start := time.Now()
				require.NoError(t, tx.Commit())
				bytes := 0
				for _, read := range tx.writerReads.noted {
					bytes += len(read.key) + 24
				}
				t.Logf("COST %d reads (half of them missing), %d commits, own comparison %t: one own round %v, the commit %v, notes %d KiB", reads, commits, always, own.Round(time.Millisecond), time.Since(start).Round(time.Millisecond), bytes>>10)
				require.NoError(t, engine.Close())
			}
		}
	}
}
