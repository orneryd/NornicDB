package storage

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/knowledgepolicy"
	"github.com/orneryd/nornicdb/pkg/memory"
	"github.com/stretchr/testify/require"
)

// leftAtEngine lists what a transaction left at its engine although it has
// ended: everything a commit or a transaction registers there under its own
// name, and every lock it may have taken.
func leftAtEngine(t *testing.T, engine *BadgerEngine) []string {
	t.Helper()
	var left []string
	add := func(what string, count int) {
		if count != 0 {
			left = append(left, fmt.Sprintf("%d %s", count, what))
		}
	}
	ledger := &engine.mvccReservations
	ledger.mu.Lock()
	add("reserved versions", len(ledger.inflight))
	add("transactions that reserve a version", len(ledger.byTxn)+len(ledger.more))
	add("cuts in progress", len(ledger.cuts))
	ledger.mu.Unlock()
	ids := engine.idDict
	ids.txnMu.Lock()
	add("transactions with counters", len(ids.txnCounters))
	add("transactions with dictionary entries being committed", len(ids.txnCommitting))
	ids.txnMu.Unlock()
	names := engine.propKeyDict
	names.txnMu.Lock()
	add("transactions with property tokens", len(names.txnCounters)+len(names.txnPendingForward))
	names.txnMu.Unlock()
	schema := engine.GetSchemaForNamespace("test")
	schema.uniqueConstraintCommitLocksMu.Lock()
	add("locks of values and entities", len(schema.uniqueConstraintCommitLocks))
	schema.uniqueConstraintCommitLocksMu.Unlock()
	engine.db.oracle.mu.Lock()
	add("open reads of the store", len(engine.db.oracle.readers))
	engine.db.oracle.mu.Unlock()
	add("snapshot readers", int(engine.activeMVCCSnapshotReaders.Load()))
	engine.pendingEmbeddingAdds.Range(func(any, any) bool { add("transactions with nodes to embed", 1); return true })
	engine.notificationMu.Lock()
	add("notifications held back", int(engine.notificationUnready))
	engine.notificationMu.Unlock()
	if policy := engine.memoryPolicy; policy != nil && engine.writeBehind != nil {
		add("bytes of memory reserved", int(policy.Reserved()))
	}
	locked := func(what string, lock func(context.Context) error, unlock func()) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := lock(ctx); err != nil {
			add(what+" not free", 1)
			return
		}
		unlock()
	}
	locked("count lock", engine.edgeTypeCountWriteMu.LockContext, func() { engine.edgeTypeCountWriteMu.Unlock() })
	log := engine.changeLogFor("test")
	locked("change log", log.mu.LockContext, func() { log.mu.Unlock() })
	var barrier writeBarrierLease
	locked("write barrier", func(ctx context.Context) (err error) {
		barrier, err = engine.beginBarrierWrite(ctx, true, false)
		return err
	}, func() { barrier.release() })
	return left
}

type endFixture struct {
	engine *BadgerEngine
	tx     *BadgerTransaction
	mode   string
	refuse atomic.Bool // the accounting refuses the next commit
	panics atomic.Bool // the accounting panics in the next commit
}

// begin opens the transaction whose end is examined: it changes a node that
// keeps its unique value, creates one and connects them.
func (f *endFixture) begin(t *testing.T) *BadgerTransaction {
	t.Helper()
	tx := keptStateBegin(t, f.engine)
	require.NoError(t, tx.SetImplicit(f.mode != "direct"))
	require.NoError(t, tx.SetValidationSetting(DeferredConstraintValidation, true))
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(1)}}}))
	_, err := tx.CreateNode(t.Context(), &Node{ID: "test:new", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u2", "a new property": "x"}})
	require.NoError(t, err)
	require.NoError(t, tx.CreateEdge(t.Context(), &Edge{ID: "test:edge", StartNode: "test:held", EndNode: "test:new", Type: "NEXT"}))
	return tx
}

func newEndFixture(t *testing.T, mode string, dataDir ...string) *endFixture {
	t.Helper()
	f := &endFixture{mode: mode}
	options := writeBehindTestOptions{manualDrain: true, synchronous: mode != "buffered", wal: mode == "buffered"}
	if len(dataDir) > 0 {
		options.dataDir = dataDir[0]
	}
	if mode == "buffered" {
		options.memoryPolicy = memory.NewPolicy(1<<20, 0, time.Hour, preparedMemorySampler, time.Now)
		require.NoError(t, options.memoryPolicy.Refresh())
	}
	f.engine = newWriteBehindTestEngine(t, time.Hour, options)
	require.NoError(t, f.engine.GetSchemaForNamespace("test").AddUniqueConstraint("doc_uid", "Doc", "uid"))
	for id, uid := range map[NodeID]string{"test:held": "u1", "test:end": "u8", "test:other": "u9"} {
		_, err := f.engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"uid": uid, "v": int64(0)}})
		require.NoError(t, err)
	}
	require.NoError(t, f.engine.CreateEdge(t.Context(), &Edge{ID: "test:between", StartNode: "test:other", EndNode: "test:end", Type: "NEXT"}))
	require.NoError(t, f.engine.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) {
		return func(StoredEntityPublication) (func(), error) {
			if f.panics.Swap(false) {
				panic("the accounting panics")
			}
			if f.refuse.Swap(false) {
				return nil, errors.New("the accounting refuses")
			}
			return func() {}, nil
		}, nil
	}, nil))
	if mode == "capturing" {
		f.engine.SetChangeCapture("test", ChangeCaptureFull)
	}
	require.NoError(t, f.engine.FlushWriteBehind(context.Background()))
	return f
}

// Every way a transaction can end leaves nothing of it at the engine: no
// reserved version, no dictionary entry in work, no lock, no lease, no read.
func TestEveryEndOfATransactionLeavesNothingAtTheEngine(t *testing.T) {
	prepare := func(t *testing.T, tx *BadgerTransaction) *PreparedEntityCommit {
		prepared, err := tx.PrepareEntityCommit(context.Background(), EntityCommitRequest{LogicalID: "end"})
		require.NoError(t, err)
		return prepared
	}
	endings := []struct {
		name    string
		modes   string // empty: all
		commits bool
		end     func(t *testing.T, f *endFixture) error
	}{
		{"commit", "", true, func(t *testing.T, f *endFixture) error { return f.begin(t).Commit() }},
		{"commit without a write", "", false, func(t *testing.T, f *endFixture) error {
			require.NoError(t, keptStateBegin(t, f.engine).Commit())
			return errors.New("nothing written")
		}},
		{"prepared and committed", "", true, func(t *testing.T, f *endFixture) error { return prepare(t, f.begin(t)).Commit(nil) }},
		{"prepared, accepted and committed", "", true, func(t *testing.T, f *endFixture) error {
			prepared := prepare(t, f.begin(t))
			_, err := prepared.RetainAcceptedAuthority(context.Background())
			require.NoError(t, err)
			return prepared.Commit(nil)
		}},
		{"prepared and aborted", "", false, func(t *testing.T, f *endFixture) error {
			prepare(t, f.begin(t)).Abort()
			return errors.New("aborted")
		}},
		{"rollback", "", false, func(t *testing.T, f *endFixture) error {
			require.NoError(t, f.begin(t).Rollback())
			return errors.New("rolled back")
		}},
		{"schema statement rolled back", "", false, func(t *testing.T, f *endFixture) error {
			tx, err := f.engine.BeginTransaction(t.Context(), AutocommitSchemaBegin)
			require.NoError(t, err)
			require.NoError(t, tx.Rollback())
			return errors.New("rolled back")
		}},
		{"unique value taken", "", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			_, err := tx.CreateNode(t.Context(), &Node{ID: "test:second", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u9"}})
			require.NoError(t, err)
			return tx.Commit()
		}},
		{"conflict", "", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			tx.releaseEntityWriteLocksLocked()
			require.NoError(t, f.engine.UpdateNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:held", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u1", "v": int64(0)}}}))
			require.NoError(t, f.engine.FlushWriteBehind(context.Background()))
			return tx.Commit()
		}},
		{"connected node not deleted", "", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:other", RejectConnected))
			return tx.Commit()
		}},
		{"key too long", "", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			_, err := tx.CreateNode(t.Context(), &Node{ID: NodeID("test:" + strings.Repeat("k", 70000)), Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u5"}})
			if err != nil {
				require.NoError(t, tx.Rollback())
				return err
			}
			return tx.Commit()
		}},
		{"memory refused", "buffered", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			_, err := tx.CreateNode(t.Context(), &Node{ID: "test:second", Labels: []string{"Doc"}, Properties: map[string]any{"uid": "u5", "text": strings.Repeat("x", 2<<20)}})
			require.NoError(t, err)
			return tx.Commit()
		}},
		{"accounting refused", "", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			f.refuse.Store(true)
			return tx.Commit()
		}},
		{"snapshot expired", "", false, func(t *testing.T, f *endFixture) error {
			controller := &txLifecycleControllerStub{enabled: true}
			f.engine.SetLifecycleController(controller)
			defer f.engine.SetLifecycleController(nil)
			tx := f.begin(t)
			controller.mu.Lock()
			controller.hardExpire = true
			controller.mu.Unlock()
			err := tx.Commit()
			require.Equal(t, controller.acquireCount, controller.releaseCount)
			return err
		}},
		{"contents dropped meanwhile", "", false, func(t *testing.T, f *endFixture) error {
			tx := f.begin(t)
			tx.releaseEntityWriteLocksLocked()
			_, _, err := f.engine.DeleteByPrefix("test:unrelated")
			require.NoError(t, err)
			_, _, err = f.engine.DeleteByPrefix("test:")
			require.NoError(t, err)
			return tx.Commit()
		}},
	}
	for _, mode := range []string{"direct", "buffered", "capturing"} {
		for _, ending := range endings {
			if ending.modes != "" && ending.modes != mode {
				continue
			}
			t.Run(mode+"/"+ending.name, func(t *testing.T) {
				f := newEndFixture(t, mode)
				require.Empty(t, leftAtEngine(t, f.engine), "before the transaction")
				err := ending.end(t, f)
				require.Equal(t, ending.commits, err == nil, "%v", err)
				if ending.commits {
					// The buffer holds an acknowledged commit until it is written.
					require.NoError(t, f.engine.FlushWriteBehind(context.Background()))
				}
				require.Empty(t, leftAtEngine(t, f.engine))
				if ending.commits || ending.name == "contents dropped meanwhile" {
					return
				}
				// The same writes go through afterwards, without a wait.
				again := f.begin(t)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				require.NoError(t, again.CommitContext(ctx))
				require.NoError(t, f.engine.FlushWriteBehind(context.Background()))
				require.Empty(t, leftAtEngine(t, f.engine))
			})
		}
	}
}

// A caller that gives up at any moment of its commit leaves nothing at the
// engine: the context ends at its first check, its second, and so on.
func TestACommitCancelledAtAnyCheckLeavesNothingAtTheEngine(t *testing.T) {
	for _, mode := range []string{"direct", "buffered", "capturing"} {
		for _, prepared := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/prepared=%v", mode, prepared), func(t *testing.T) {
				f := newEndFixture(t, mode)
				cancelled := 0
				for checks := int64(1); ; checks++ {
					require.Less(t, checks, int64(5000))
					tx := f.begin(t)
					ctx := newIndexPollCancelContext(t, checks)
					var err error
					if prepared {
						var commit *PreparedEntityCommit
						if commit, err = tx.PrepareEntityCommit(ctx, EntityCommitRequest{LogicalID: fmt.Sprint("end-", checks)}); err == nil {
							commit.Abort()
						}
					} else {
						err = tx.CommitContext(ctx)
					}
					_ = tx.Rollback()
					if err == nil {
						break
					}
					require.ErrorIs(t, err, context.Canceled)
					cancelled++
					if left := leftAtEngine(t, f.engine); len(left) != 0 {
						t.Fatalf("cancelled at check %d: %v", checks, left)
					}
				}
				require.Greater(t, cancelled, 10)
				require.NoError(t, f.engine.FlushWriteBehind(context.Background()))
				require.Empty(t, leftAtEngine(t, f.engine))
			})
		}
	}
}

// A commit left by a panic before it is published leaves nothing at the engine,
// before its owner rolls it back, and nobody is told that it is published. The
// accounting of the database and the preparation are foreign code that runs
// there.
func TestACommitLeftByAPanicLeavesNothingAtTheEngine(t *testing.T) {
	for _, mode := range []string{"direct", "buffered", "capturing"} {
		for _, callback := range []string{"accounting", "preparation"} {
			t.Run(mode+"/"+callback, func(t *testing.T) {
				f := newEndFixture(t, mode)
				tx := f.begin(t)
				told := false
				request := CommitPublication{AfterPublication: func() { told = true }}
				if callback == "accounting" {
					f.panics.Store(true)
				} else {
					tx.clientDetached.Store(true)
					request.prepare = func(context.Context) error { panic("the preparation panics") }
				}
				require.PanicsWithValue(t, "the "+callback+" panics", func() { _ = tx.PublishCommit(context.Background(), request) })
				require.Equal(t, TxStatusRolledBack, tx.Status)
				require.False(t, told, "the caller was told of a commit that was taken back")
				require.Empty(t, leftAtEngine(t, f.engine))
				_ = tx.Rollback()
				require.NoError(t, f.begin(t).Commit())
				require.NoError(t, f.engine.FlushWriteBehind(context.Background()))
				require.Empty(t, leftAtEngine(t, f.engine))
			})
		}
	}
}

// Foreign code that panics after a commit is published leaves the commit
// standing: its transaction is committed, its nodes can be read and are counted,
// its listeners are told, its events keep their number, and a writer that has
// taken the commit gate since keeps it. Foreign code runs there twice: the
// callback of the database's accounting, and the caller's own.
func TestACallbackThatPanicsAfterPublicationLeavesTheCommitStanding(t *testing.T) {
	for _, mode := range []string{"direct", "buffered", "capturing", "portions"} {
		for _, callback := range []string{"accounting", "caller"} {
			t.Run(mode+"/"+callback, func(t *testing.T) {
				engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true, synchronous: mode != "buffered", lowMemory: mode == "portions"})
				var panics atomic.Bool
				gateKept := make(chan bool, 1)
				called := func() {
					if !panics.Swap(false) {
						return
					}
					if mode == "portions" {
						// The commit has released the gate: the next writer takes it, and
						// nobody else gets it while that one writes.
						taken := make(chan error)
						go func() {
							ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
							defer cancel()
							err := engine.db.commitGate.LockContext(ctx)
							taken <- err
							if err != nil {
								return
							}
							ctx, cancel = context.WithTimeout(context.Background(), time.Second)
							defer cancel()
							gateKept <- engine.db.commitGate.LockContext(ctx) != nil
							engine.db.commitGate.Unlock()
						}()
						require.NoError(t, <-taken)
					}
					panic("the callback panics")
				}
				require.NoError(t, engine.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) {
					return func(StoredEntityPublication) (func(), error) {
						return func() {
							if callback == "accounting" {
								called()
							}
						}, nil
					}, nil
				}, nil))
				var told atomic.Int64
				require.NoError(t, engine.OnNodeCreated(func(*Node) { told.Add(1) }))
				if mode == "capturing" {
					engine.SetChangeCapture("test", ChangeCaptureFull)
				}
				nodes := 3
				if mode == "portions" {
					nodes = 6000
				}
				tx := keptStateBegin(t, engine)
				require.NoError(t, tx.SetImplicit(mode == "buffered"))
				stageLargeCreate(t, tx, nodes)
				succeeded := false
				after := func() {
					succeeded = true
					if callback == "caller" {
						called()
					}
				}
				panics.Store(true)
				require.PanicsWithValue(t, "the callback panics", func() {
					_ = tx.PublishCommit(context.Background(), CommitPublication{AfterPublication: after})
				})
				require.Equal(t, TxStatusCommitted, tx.Status)
				require.Equal(t, callback == "caller", succeeded, "the caller was told of a success")
				if mode == "portions" {
					require.True(t, <-gateKept, "the next writer lost the commit gate")
				}
				require.Error(t, tx.Rollback())
				require.Equal(t, mode == "buffered", tx.bufferedAck.Load())
				require.NoError(t, engine.FlushWriteBehind(context.Background()))
				require.Empty(t, leftAtEngine(t, engine))
				require.Equal(t, nodes, countBigNodes(t, engine))
				require.EqualValues(t, nodes, told.Load(), "nodes the listeners were told of")

				next := keptStateBegin(t, engine)
				_, err := next.CreateNode(t.Context(), &Node{ID: "test:next", Labels: []string{"Next"}})
				require.NoError(t, err)
				require.NoError(t, next.CreateEdge(t.Context(), &Edge{ID: "test:next-edge", StartNode: "test:next", EndNode: largeCommitNodeID(0), Type: "NEXT"}))
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				require.NoError(t, next.CommitContext(ctx))
				require.NoError(t, engine.FlushWriteBehind(context.Background()))
				require.Empty(t, leftAtEngine(t, engine))
				count, err := engine.NodeCount(context.Background())
				require.NoError(t, err)
				require.EqualValues(t, nodes+1, count)
				typed, err := engine.EdgeCountByType(context.Background(), "NEXT")
				require.NoError(t, err)
				require.EqualValues(t, nodes, typed)
				started, err := engine.EdgeCountByStartLabelInNamespace(context.Background(), "test", "Big", "NEXT")
				require.NoError(t, err)
				require.EqualValues(t, nodes-1, started)
				if mode != "capturing" {
					return
				}
				events, _ := engine.ChangeEvents("test", 0, 0, 0)
				numbers := map[uint64]int{}
				for _, event := range events {
					numbers[event.CommitSeq]++
				}
				require.Equal(t, map[uint64]int{1: 2*nodes - 1, 2: 2}, numbers, "events by the number of their commit")
			})
		}
	}
}

// A commit that is written and fails only then reports its error, and stands:
// what it wrote is in the store. Nobody is told of it, neither the caller of a
// success nor a listener of a node that a read may not see yet. The same holds
// for a write without a transaction.
func TestAnErrorAfterTheWriteLeavesTheCommitStanding(t *testing.T) {
	refused := errors.New("the store refuses writes")
	for _, failure := range []string{"store refuses writes meanwhile", "sync of a policy change fails", "store refuses writes meanwhile, no transaction"} {
		t.Run(failure, func(t *testing.T) {
			// A relative path: the sync finds its directory only from here.
			home := t.TempDir()
			t.Chdir(home)
			// With change capture an engine write runs in a transaction too.
			mode := "capturing"
			if strings.HasSuffix(failure, "no transaction") {
				mode = "direct"
			}
			f := newEndFixture(t, mode, "data")
			// The property name is known, so this commit writes no token ahead of it.
			_, err := f.engine.CreateNode(t.Context(), &Node{ID: "test:known", Properties: map[string]any{"a new property": "x"}})
			require.NoError(t, err)
			var told []string
			require.NoError(t, f.engine.OnNodeCreated(func(node *Node) {
				_, err := f.engine.GetNode(context.Background(), node.ID)
				told = append(told, fmt.Sprintf("created %s, read: %v", node.ID, err))
			}))
			require.NoError(t, f.engine.OnNodeUpdated(func(node *Node) { told = append(told, "updated "+string(node.ID)) }))
			log := f.engine.changeLogFor("test")
			last := log.last
			settle, after := func() {}, func() { require.NoError(t, os.Chdir(t.TempDir())) }
			if strings.HasPrefix(failure, "store") {
				after = func() { f.engine.db.oracle.fail(refused) }
			}
			var tx *BadgerTransaction
			written := func() bool { return true }
			commit := func() error {
				_, err := f.engine.CreateNode(context.Background(), &Node{ID: "test:new", Properties: map[string]any{"uid": "u2"}})
				return err
			}
			if !strings.HasSuffix(failure, "no transaction") {
				tx = f.begin(t)
				written = tx.publishedLocked
				commit = func() error {
					return tx.PublishCommit(context.Background(), CommitPublication{AfterPublication: func() { told = append(told, "the caller") }})
				}
				if strings.HasPrefix(failure, "sync") {
					view, err := tx.Schema(KnowledgePolicyChanges)
					require.NoError(t, err)
					require.NoError(t, view.CreatePromotionPolicy(knowledgepolicy.PromotionPolicyDef{Name: "policy", IsWildcard: true}))
				}
			}
			if strings.HasPrefix(failure, "store") {
				// An earlier commit in flight keeps this one waiting, and then fails.
				earlier, err := f.engine.db.oracle.assign()
				require.NoError(t, err)
				settle = func() { f.engine.db.oracle.finish(earlier) }
			}
			restore := setDurableCacheHook(func(uint64) {
				if written() {
					after()
				}
			})
			err = commit()
			restore()
			require.NoError(t, os.Chdir(home))
			require.Error(t, err)
			require.Empty(t, told, "told of a commit that returned an error")
			if tx != nil {
				require.Equal(t, TxStatusCommitted, tx.Status)
				require.Equal(t, last+1, log.last, "the number of the written commit is taken")
			}
			// The store works again; the fixture closes it.
			f.engine.db.oracle.mu.Lock()
			f.engine.db.oracle.failed = nil
			f.engine.db.oracle.mu.Unlock()
			settle()
			require.Empty(t, leftAtEngine(t, f.engine))
			node, err := f.engine.GetNode(t.Context(), "test:new")
			require.NoError(t, err)
			require.Equal(t, "u2", node.Properties["uid"])
			require.Empty(t, told, "told later")
		})
	}
}

// A rebuild of the relationship counts that starts between the write of a commit
// and its counts waits for them: the commit holds the count lock since before its
// write. Otherwise the rebuild would count the commit's relationship, and the
// commit would add it a second time.
func TestARebuildOfTheCountsWaitsForAWrittenCommit(t *testing.T) {
	for _, mode := range []string{"direct", "capturing"} {
		t.Run(mode, func(t *testing.T) {
			f := newEndFixture(t, mode)
			rebuilt := make(chan error, 1)
			between := false
			var started atomic.Bool // the rebuild's own writes come here too
			restore := setCommitTailHook(func() {
				if started.Swap(true) {
					return
				}
				go func() {
					ctx := context.Background()
					err := f.engine.edgeTypeCountWriteMu.LockContext(ctx)
					if err == nil {
						err = f.engine.rebuildAuthoritativeEdgeTypeCountsLocked(ctx)
						f.engine.edgeTypeCountWriteMu.Unlock()
					}
					rebuilt <- err
				}()
				select {
				case err := <-rebuilt:
					between = true
					rebuilt <- err
				case <-time.After(300 * time.Millisecond):
				}
			})
			err := f.begin(t).Commit()
			restore()
			require.NoError(t, err)
			require.NoError(t, <-rebuilt)
			// One relationship of the fixture, one of the commit.
			count, err := f.engine.EdgeCountByStartLabelInNamespace(context.Background(), "test", "Doc", "NEXT")
			require.NoError(t, err)
			require.EqualValues(t, 2, count)
			require.False(t, between, "the rebuild ran between the commit's write and its counts")
		})
	}
}

// A commit written in portions that fails between two of them is rolled back and
// leaves nothing at the engine; so does one that a panic leaves there.
func TestACommitInPortionsLeavesNothingAtTheEngine(t *testing.T) {
	testCommitInPortions(t, "commits", "fails")
}

func TestACommitInPortionsLeftByAPanicLeavesNothingAtTheEngine(t *testing.T) {
	testCommitInPortions(t, "panics")
}

func testCommitInPortions(t *testing.T, endings ...string) {
	t.Helper()
	for _, writeBehind := range []bool{false, true} {
		for _, ending := range endings {
			t.Run(fmt.Sprintf("writeBehind=%v/%s", writeBehind, ending), func(t *testing.T) {
				engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{lowMemory: true, manualDrain: true, synchronous: !writeBehind})
				const nodes = 6000
				for _, failAt := range []int{1, 2} {
					portions, told := 0, 0
					restore := setLargeCommitBatchHook(func(int) error {
						portions++
						if portions != failAt {
							return nil
						}
						switch ending {
						case "fails":
							return errors.New("no more portions")
						case "panics":
							panic("no more portions")
						}
						return nil
					})
					tx := keptStateBegin(t, engine)
					stageLargeCreate(t, tx, nodes)
					var err error
					func() {
						defer func() {
							if caught := recover(); caught != nil {
								err = fmt.Errorf("%v", caught)
							}
						}()
						err = tx.PublishCommit(context.Background(), CommitPublication{AfterPublication: func() { told++ }})
					}()
					restore()
					_ = tx.Rollback()
					require.Equal(t, ending == "commits", told == 1, "the caller was told %d times", told)
					require.Positive(t, portions, "the commit fitted into one portion")
					require.Equal(t, ending == "commits", err == nil, "%v", err)
					require.Empty(t, leftAtEngine(t, engine), "%s at portion %d", ending, failAt)
					if ending == "commits" {
						require.Equal(t, nodes, countBigNodes(t, engine))
						return
					}
					require.Zero(t, countBigNodes(t, engine))
				}
				tx := keptStateBegin(t, engine)
				stageLargeCreate(t, tx, 10)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				require.NoError(t, tx.CommitContext(ctx))
				require.Equal(t, 10, countBigNodes(t, engine))
			})
		}
	}
}

// A transaction that is still open when its engine closes can be ended after
// that without a panic, and its commit is refused.
func TestATransactionEndsAfterItsEngineClosed(t *testing.T) {
	for _, commit := range []bool{false, true} {
		t.Run(fmt.Sprintf("commit=%v", commit), func(t *testing.T) {
			f := newEndFixture(t, "direct")
			tx := f.begin(t)
			closed := make(chan error, 1)
			go func() { closed <- f.engine.Close() }()
			select {
			case err := <-closed:
				require.NoError(t, err)
				if commit {
					require.Error(t, tx.Commit())
				}
				_ = tx.Rollback()
			case <-time.After(3 * time.Second):
				// The engine waits for the open transaction.
				require.NoError(t, tx.Rollback())
				require.NoError(t, <-closed)
			}
			require.False(t, tx.IsActive())
		})
	}
}
