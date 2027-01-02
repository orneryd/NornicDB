package storage

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/hbdb"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func markedNodes(t *testing.T, engine *BadgerEngine) (ids []string) {
	t.Helper()
	require.NoError(t, engine.withView(func(txn *badger.Txn) error {
		it := txn.NewIterator(badgerPrefixIteratorOptions([]byte{prefixPendingEmbed}))
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			ids = append(ids, string(it.Item().Key()[1:]))
		}
		return nil
	}))
	return ids
}

// correctedMarks are the marks after every correction that a commit has asked for. A commit
// asks before it returns.
func correctedMarks(t *testing.T, engine *BadgerEngine) []string {
	t.Helper()
	require.Eventually(t, func() bool {
		engine.markCorrections.mu.Lock()
		defer engine.markCorrections.mu.Unlock()
		return !engine.markCorrections.running
	}, 20*time.Second, time.Millisecond, "the corrections of commits")
	return markedNodes(t, engine)
}

func ruleStore(t *testing.T, buffered bool) *BadgerEngine {
	t.Helper()
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: time.Hour}))
	require.NoError(t, err)
	fixtureowner.Own(t, engine)
	engine.SetEmbeddingsEnabled(true)
	engine.SetEmbeddingLabelPolicy("", []string{"Doc"}, nil)
	return engine
}

func ruleNode(id string, labels ...string) *Node {
	return &Node{ID: NodeID("test:" + id), Labels: labels, Properties: map[string]any{"content": "the text of " + id}}
}

// The rule for what is embedded can change while a transaction is open. The scan that follows
// the change can't see its nodes, so the commit corrects their marks.
func TestACommitMarksItsNodesByTheRuleOfItsTime(t *testing.T) {
	changes := map[string]struct {
		change func(*BadgerEngine)
		want   []string
	}{
		"another label":              {func(b *BadgerEngine) { b.SetEmbeddingLabelPolicy("", []string{"Doc", "Note"}, nil) }, []string{"test:doc", "test:note", "test:updated"}},
		"the label of this database": {func(b *BadgerEngine) { b.SetEmbeddingLabelPolicy("test", []string{"Note"}, nil) }, []string{"test:note"}},
		"an excluded label":          {func(b *BadgerEngine) { b.SetEmbeddingLabelPolicy("", nil, []string{"Doc"}) }, []string{"test:note"}},
		"switched off":               {func(b *BadgerEngine) { b.SetDatabaseEmbeddingsEnabled("test", false) }, nil},
		"switched off and on": {func(b *BadgerEngine) {
			b.SetDatabaseEmbeddingsEnabled("test", false)
			b.SetDatabaseEmbeddingsEnabled("test", true)
		}, []string{"test:doc", "test:updated"}},
		"another database": {func(b *BadgerEngine) { b.SetDatabaseEmbeddingsEnabled("other", false) }, []string{"test:doc", "test:updated"}},
		"no change":        {func(*BadgerEngine) {}, []string{"test:doc", "test:updated"}},
	}
	for _, buffered := range []bool{false, true} {
		for name, test := range changes {
			t.Run(fmt.Sprintf("buffered=%v/%s", buffered, name), func(t *testing.T) {
				ctx := t.Context()
				engine := ruleStore(t, buffered)
				_, err := engine.CreateNode(ctx, ruleNode("updated", "Other"))
				require.NoError(t, err)
				tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.SetImplicit(buffered))
				require.NoError(t, tx.SetNamespace("test"))
				for _, node := range []*Node{ruleNode("doc", "Doc"), ruleNode("note", "Note"), ruleNode("gone", "Doc"), ruleNode("_internal", "_Doc")} {
					_, err = tx.CreateNode(ctx, node)
					require.NoError(t, err)
				}
				require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: ruleNode("updated", "Doc")}))
				require.NoError(t, tx.DeleteGraphNode(ctx, "test:gone", CascadeEdges))

				test.change(engine)
				_, err = engine.RefreshPendingEmbeddings(ctx)
				require.NoError(t, err)
				require.NoError(t, tx.Commit())
				require.NoError(t, engine.FlushWriteBehind(ctx))
				require.Equal(t, test.want, correctedMarks(t, engine))
			})
		}
	}
}

// A node that keeps its vectors is not marked, whatever becomes of the rule. One whose text
// the transaction has changed has lost them, and is.
func TestACommitMarksANodeWithVectorsOnlyForAnotherText(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		for _, changed := range []bool{false, true} {
			t.Run(fmt.Sprintf("buffered=%v/changed=%v", buffered, changed), func(t *testing.T) {
				ctx := t.Context()
				engine := ruleStore(t, buffered)
				engine.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"content"}})
				embedded := ruleNode("embedded", "Note")
				embedded.ChunkEmbeddings = [][]float32{{1, 2, 3}}
				_, err := engine.CreateNode(ctx, embedded)
				require.NoError(t, err)
				tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
				require.NoError(t, err)
				defer tx.Rollback()
				require.NoError(t, tx.SetImplicit(buffered))
				after, err := tx.GetNode(ctx, "test:embedded")
				require.NoError(t, err)
				after = copyNode(after)
				after.Properties["seen"] = true
				if changed {
					after.Properties["content"] = "another text"
				}
				require.NoError(t, tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: after, Policy: ClientNodeEdits}))
				engine.SetEmbeddingLabelPolicy("", []string{"Note"}, nil)
				require.NoError(t, tx.Commit())
				require.NoError(t, engine.FlushWriteBehind(ctx))
				stored, err := engine.GetNode(ctx, "test:embedded")
				require.NoError(t, err)
				require.Equal(t, !changed, stored.HasChunkEmbeddings())
				if changed {
					require.Equal(t, []string{"test:embedded"}, correctedMarks(t, engine))
				} else {
					require.Empty(t, correctedMarks(t, engine))
				}
			})
		}
	}
}

// ruleWrites are the ways in which a text comes into a store. Each writes test:note and returns
// when it is visible there. before runs first, without a look at it.
var ruleWrites = map[string]struct {
	buffered bool
	before   func(*testing.T, *BadgerEngine)
	write    func(*BadgerEngine) error
}{
	"a node created": {write: func(engine *BadgerEngine) error {
		_, err := engine.CreateNode(context.Background(), ruleNode("note", "Note"))
		return err
	}},
	"a node updated": {
		before: func(t *testing.T, engine *BadgerEngine) {
			_, err := engine.CreateNode(t.Context(), ruleNode("note", "Other"))
			require.NoError(t, err)
		},
		write: func(engine *BadgerEngine) error {
			return engine.UpdateNode(context.Background(), NodeUpdateRequest{After: ruleNode("note", "Note")})
		},
	},
	"many nodes": {write: func(engine *BadgerEngine) error {
		return engine.BulkCreateNodes(context.Background(), []*Node{ruleNode("note", "Note"), ruleNode("other", "Other")})
	}},
	"a transaction": {write: func(engine *BadgerEngine) error {
		tx, err := engine.BeginTransaction(context.Background(), OrdinaryBegin)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.CreateNode(context.Background(), ruleNode("note", "Note")); err != nil {
			return err
		}
		return tx.Commit()
	}},
	"a prepared commit": {write: func(engine *BadgerEngine) error {
		prepared, _, err := PrepareEntityChanges(context.Background(), engine, "test", []Operation{{Type: OpCreateNode, Node: ruleNode("note", "Note")}}, CommitModeDirect)
		if err != nil {
			return err
		}
		defer prepared.Abort()
		receipt, err := engine.SubmitEntityCommit(context.Background(), prepared, nil)
		if err != nil {
			return err
		}
		return receipt.WaitOutcome(context.Background()).Err
	}},
	"an embedding that is reset": {
		before: func(t *testing.T, engine *BadgerEngine) {
			_, err := engine.CreateNode(t.Context(), ruleNode("note", "Note"))
			require.NoError(t, err)
			require.NoError(t, engine.UpdateNodeEmbeddingSidecar(t.Context(), embeddingWriteback(t, engine, "test:note", [][]float32{{1, 2, 3}}, map[string]any{"chunk_count": 1}, time.Time{})))
		},
		write: func(engine *BadgerEngine) error {
			stored, err := engine.GetNode(context.Background(), "test:note")
			if err != nil {
				return err
			}
			reset := CopyNode(stored)
			reset.ChunkEmbeddings, reset.EmbedMeta = nil, nil
			return engine.UpdateNodeEmbeddingSidecar(context.Background(), reset)
		},
	},
	"the replay of the buffer": {
		buffered: true,
		before:   func(t *testing.T, engine *BadgerEngine) { bufferedCreate(t, engine, ruleNode("note", "Note")) },
		write:    func(engine *BadgerEngine) error { return engine.FlushWriteBehind(context.Background()) },
	},
}

func includeNotes(engine *BadgerEngine) {
	engine.SetEmbeddingLabelPolicy("", []string{"Doc", "Note"}, nil)
}

// The commit is visible and has compared before the rule changes: the scan sees its nodes.
func TestTheScanSeesACommitBeforeTheChange(t *testing.T) {
	for name, way := range ruleWrites {
		t.Run(name, func(t *testing.T) {
			engine := ruleStore(t, way.buffered)
			prepareRuleWrite(t, engine, way.before)
			require.NoError(t, way.write(engine))
			includeNotes(engine)
			require.Empty(t, correctedMarks(t, engine), "nobody has looked yet")
			added, err := engine.RefreshPendingEmbeddings(t.Context())
			require.NoError(t, err)
			require.Equal(t, 1, added)
			require.Equal(t, []string{"test:note"}, correctedMarks(t, engine))
		})
	}
}

// The commit has decided and is held before it is visible. The rule changes and the whole
// scan runs, without waiting for it and without seeing it. So the commit corrects its mark.
func TestACommitSeesTheChangeBeforeIt(t *testing.T) {
	for name, way := range ruleWrites {
		t.Run(name, func(t *testing.T) {
			engine := ruleStore(t, way.buffered)
			prepareRuleWrite(t, engine, way.before)
			corrected := make(chan bool, 10)
			engine.OnEmbeddingMarksCorrected(func(missing bool) { corrected <- missing })
			held, goOn := holdNextCommit(t, engine)
			written := make(chan error, 1)
			go func() { written <- way.write(engine) }()
			receive(t, "the commit is held", held)
			includeNotes(engine)
			added, err := engine.RefreshPendingEmbeddings(t.Context())
			require.NoError(t, err)
			require.Zero(t, added, "the scan sees the commit already")
			goOn()
			require.NoError(t, receive(t, "the end of the write", written))
			require.Equal(t, []string{"test:note"}, correctedMarks(t, engine))
			require.Len(t, corrected, 1)
			require.False(t, <-corrected, "a correction failed")
		})
	}
}

// The commit is visible and is held before it compares. The scan sees its nodes, and the
// commit finds the other rule as well. The mark is there once.
func TestTheScanAndACommitBothSeeTheChange(t *testing.T) {
	for name, way := range ruleWrites {
		t.Run(name, func(t *testing.T) {
			engine := ruleStore(t, way.buffered)
			prepareRuleWrite(t, engine, way.before)
			held, wait := make(chan struct{}), make(chan struct{})
			goOn := sync.OnceFunc(func() { close(wait) })
			var first atomic.Bool
			t.Cleanup(setPublicationStageHook(func(uint64) {
				if first.CompareAndSwap(false, true) {
					close(held)
					<-wait
				}
			}))
			t.Cleanup(goOn)
			seen := make(chan struct{})
			var once sync.Once
			duringMarkerWrites(t, func(int) { once.Do(func() { close(seen) }) })
			written, scanned := make(chan error, 1), make(chan error, 1)
			go func() { written <- way.write(engine) }()
			receive(t, "the commit is held", held)
			includeNotes(engine)
			go func() {
				_, err := engine.RefreshPendingEmbeddings(context.Background())
				scanned <- err
			}()
			receive(t, "the scan has found the node and writes its mark", seen)
			goOn()
			require.NoError(t, receive(t, "the end of the write", written))
			require.NoError(t, receive(t, "the end of the scan", scanned))
			require.Equal(t, []string{"test:note"}, correctedMarks(t, engine))
		})
	}
}

// prepareRuleWrite writes a node first, so that the store has its versions, numbers and
// property names, and the next commit is the one of the test.
func prepareRuleWrite(t *testing.T, engine *BadgerEngine, before func(*testing.T, *BadgerEngine)) {
	t.Helper()
	engine.stopIndexBackfill(startupEdgeBetweenIndex)
	engine.stopIndexBackfill(startupLabelIndex)
	engine.stopDeleteCleanup()
	engine.stopCountDeltaFoldWorker() // none of them commits beside the test
	_, err := engine.CreateNode(t.Context(), ruleNode("first", "Other"))
	require.NoError(t, err)
	if before != nil {
		before(t, engine)
	}
}

// holdNextCommit closes the gate of the store. held is closed when a commit has written
// everything into its transaction and waits there.
func holdNextCommit(t *testing.T, engine *BadgerEngine) (held <-chan struct{}, goOn func()) {
	t.Helper()
	gate, reached := &engine.db.commitGate, make(chan struct{})
	var once, open sync.Once
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner == gate {
			once.Do(func() { close(reached) })
		}
	}))
	gate.Lock()
	goOn = func() { open.Do(gate.Unlock) }
	t.Cleanup(goOn)
	return reached, goOn
}

// openAcrossAChange begins a transaction that writes test:note and changes the rule.
func openAcrossAChange(t *testing.T, engine *BadgerEngine) *BadgerTransaction {
	t.Helper()
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	_, err = tx.CreateNode(t.Context(), ruleNode("note", "Note"))
	require.NoError(t, err)
	includeNotes(engine)
	return tx
}

// A correction tells the owner of the store that there is work, or that it has failed.
func TestACorrectionTellsTheOwner(t *testing.T) {
	for _, damaged := range []bool{false, true} {
		t.Run(fmt.Sprintf("damaged=%v", damaged), func(t *testing.T) {
			engine := ruleStore(t, false)
			calls := make(chan bool, 10)
			engine.OnEmbeddingMarksCorrected(func(missing bool) { calls <- missing })
			tx := openAcrossAChange(t, engine)
			if damaged {
				require.NoError(t, engine.db.Update(func(txn *badger.Txn) error { return txn.Set(embeddingMetaKey("test:note"), []byte("damaged")) }))
			}
			require.NoError(t, tx.Commit())
			marks := correctedMarks(t, engine)
			require.Len(t, calls, 1)
			require.Equal(t, damaged, <-calls, "marks are missing")
			if damaged {
				require.Empty(t, marks)
			} else {
				require.Equal(t, []string{"test:note"}, marks)
			}
		})
	}
}

// The server ends after a commit is visible and before its correction is written. The scan of
// the next start does it.
func TestTheScanOfTheStartFollowsACorrectionThatWasLost(t *testing.T) {
	dir := t.TempDir()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, wal: true})
	engine.SetEmbeddingsEnabled(true)
	engine.SetEmbeddingLabelPolicy("", []string{"Doc"}, nil)
	tx := openAcrossAChange(t, engine)
	reached, ends := make(chan struct{}), engine.work.Context().Done()
	duringMarkerWrites(t, func(call int) {
		if call == 1 {
			close(reached)
			<-ends
			engine.db.commitGate.Lock() // the mark can't be written any more, however fast the end is
		}
	})
	require.NoError(t, tx.Commit())
	receive(t, "the correction writes its mark", reached)
	crashClose(t, engine, engine.bufferedCommitWAL)

	engine = newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, wal: true})
	engine.SetEmbeddingsEnabled(true)
	includeNotes(engine)
	_, err := engine.GetNode(t.Context(), "test:note")
	require.NoError(t, err, "the commit stands")
	require.Empty(t, markedNodes(t, engine))
	_, err = engine.RefreshPendingEmbeddings(t.Context())
	require.NoError(t, err)
	require.Equal(t, []string{"test:note"}, markedNodes(t, engine))
}

// Two transactions write one node: one holds its lock, the other has begun its commit and
// waits for it. A scan after a change of the rule runs between them, and both come to an end.
func TestAScanWaitsForNoTransaction(t *testing.T) {
	engine := ruleStore(t, false)
	_, err := engine.CreateNode(t.Context(), ruleNode("note", "Note"))
	require.NoError(t, err)
	begin := func() *BadgerTransaction {
		tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		return tx
	}
	edited := func(value string) NodeUpdateRequest {
		node := ruleNode("note", "Note")
		node.Properties["content"] = value
		return NodeUpdateRequest{After: node}
	}
	holder, waiter := begin(), begin()
	require.NoError(t, waiter.UpdateGraphNode(t.Context(), edited("the text of the waiter")))
	_, err = holder.LockNodeForWrite(t.Context(), "test:note")
	require.NoError(t, err)
	require.NoError(t, holder.UpdateGraphNode(t.Context(), edited("the text of the holder")))
	waits := fixtureowner.ObserveHookSignal(t, SetUniqueKeyLockWaitHookForTesting, 1)
	ended := make(chan error, 1)
	go func() { ended <- waiter.Commit() }()
	receive(t, "the other transaction waits for the node", waits)
	includeNotes(engine)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	_, err = engine.RefreshPendingEmbeddings(ctx)
	require.NoError(t, err)
	require.NoError(t, holder.CommitContext(ctx))
	select {
	case <-ended: // it commits, or has lost against the holder
	case <-ctx.Done():
		t.Fatal("the other transaction does not end")
	}
	require.Equal(t, []string{"test:note"}, correctedMarks(t, engine))
}

// A new node that is not embedded costs a transaction nothing for its mark, not even a delete,
// and one that has ended keeps no rule.
func TestTheMarksOfATransactionCostNothingWithoutNeed(t *testing.T) {
	for _, commit := range []bool{false, true} {
		engine := ruleStore(t, false)
		tx := openAcrossAChange(t, engine)
		excluded := ruleNode(strings.Repeat("long", 50), "Other")
		tx.mu.Lock()
		deletes := len(tx.pendingDeletes)
		require.Zero(t, testing.AllocsPerRun(100, func() { tx.markPendingEmbedLocked(excluded, true) }))
		require.Len(t, tx.pendingDeletes, deletes)
		require.NotNil(t, tx.embeddingRule)
		tx.mu.Unlock()
		if commit {
			require.NoError(t, tx.Commit())
		} else {
			require.NoError(t, tx.Rollback())
		}
		require.Nil(t, tx.embeddingRule)
	}
}

// The mark goes with the node and not without it: a deletion that fails leaves both.
func TestADeletionThatFailsKeepsTheMark(t *testing.T) {
	engine := ruleStore(t, false)
	view := NewNamespacedEngine(engine, "test")
	_, err := engine.CreateNode(t.Context(), ruleNode("doc", "Doc"))
	require.NoError(t, err)
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.Error(t, view.DeleteNode(cancelled, "doc"))
	require.Equal(t, []string{"test:doc"}, markedNodes(t, engine))
	require.NoError(t, view.DeleteNode(t.Context(), "doc"))
	require.Empty(t, markedNodes(t, engine))
}

// The queue takes a mark, and gives it back. Whether the node waits then is decided by the
// stored node: not if it has its vectors by now, is not embedded, or is gone.
func TestANodeThatIsGivenBackWaitsOnlyIfItNeedsTo(t *testing.T) {
	engine := ruleStore(t, false)
	embedded := ruleNode("embedded", "Doc")
	embedded.ChunkEmbeddings = [][]float32{{1, 2, 3}}
	for _, node := range []*Node{ruleNode("doc", "Doc"), ruleNode("note", "Note"), embedded} {
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	takeMark(engine, "test:doc")
	require.Empty(t, markedNodes(t, engine))
	for _, id := range []NodeID{"test:doc", "test:note", "test:embedded", "test:gone"} {
		engine.AddToPendingEmbeddings(id)
	}
	require.Equal(t, []string{"test:doc"}, markedNodes(t, engine))
}

// The queue takes only the mark that its search has seen. A newer text has another one.
func TestTheQueueTakesOnlyTheMarkItHasSeen(t *testing.T) {
	engine := ruleStore(t, false)
	_, err := engine.CreateNode(t.Context(), ruleNode("doc", "Doc"))
	require.NoError(t, err)
	found := requireEmbeddingCandidate(t, engine.FindNodeNeedingEmbedding)
	engine.MarkNodeEmbedded(EmbeddingMark{id: "test:doc"})
	require.Equal(t, []string{"test:doc"}, markedNodes(t, engine), "nothing was seen")
	newer := ruleNode("doc", "Doc")
	newer.Properties["content"] = "a newer text"
	require.NoError(t, engine.UpdateNode(t.Context(), NodeUpdateRequest{After: newer}))
	engine.MarkNodeEmbedded(found.EmbeddingMark())
	require.Equal(t, []string{"test:doc"}, markedNodes(t, engine), "the mark of the newer text")
	again := requireEmbeddingCandidate(t, engine.FindNodeNeedingEmbedding)
	require.NotEqual(t, found.EmbeddingMark(), again.EmbeddingMark())
	engine.MarkNodeEmbedded(again.EmbeddingMark())
	require.Empty(t, markedNodes(t, engine))
}

// A caller who asks for a whole node gets none that is hidden, and the nodes behind it have their
// turn. The mark of a hidden one goes, as the queue takes it, and comes back when it is shown.
func TestAHiddenNodeIsHandedOutToNobody(t *testing.T) {
	engine := ruleStore(t, false)
	view := NewNamespacedEngine(engine, "test")
	for _, name := range []string{"a", "b"} {
		_, err := engine.CreateNode(t.Context(), ruleNode(name, "Doc"))
		require.NoError(t, err)
	}
	hide := func(id string, hidden bool) {
		require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, id, hidden))
	}
	hide("test:a", true)
	require.Equal(t, NodeID("b"), requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding).ID)
	require.Equal(t, NodeID("test:b"), requireEmbeddingCandidate(t, engine.FindNodeNeedingEmbedding).ID)
	hide("test:b", true)
	require.Nil(t, requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding))
	require.Empty(t, markedNodes(t, engine))
	hide("test:a", false)
	hide("test:b", false)
	require.Equal(t, []string{"test:a", "test:b"}, correctedMarks(t, engine))
}

// The mark and the text that a view hands out are of one node, also if the ID of a node begins
// with the name of its database.
func TestAViewHandsOutTheNodeOfTheMark(t *testing.T) {
	engine := ruleStore(t, false)
	for _, node := range []*Node{ruleNode("a", "Other"), ruleNode("test:a", "Doc")} {
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	found := requireEmbeddingCandidate(t, NewNamespacedEngine(engine, "test").FindNodeNeedingEmbedding)
	require.Equal(t, NodeID("test:a"), found.ID)
	require.Equal(t, NodeID("test:test:a"), found.EmbeddingMark().NodeID())
	require.Equal(t, "the text of test:a", found.Properties["content"])
}

// What a caller may see is what GetNode lets them see: not a node that was deleted a moment ago
// and is still in the write buffer.
func TestADeletedNodeIsHandedOutToNobody(t *testing.T) {
	engine := ruleStore(t, true)
	view := NewNamespacedEngine(engine, "test")
	for _, name := range []string{"a", "b"} {
		_, err := engine.CreateNode(t.Context(), ruleNode(name, "Doc"))
		require.NoError(t, err)
	}
	require.NoError(t, engine.FlushWriteBehind(t.Context()))
	require.Equal(t, NodeID("a"), requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding).ID)
	tx, err := engine.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetImplicit(true))
	require.NoError(t, tx.DeleteGraphNode(t.Context(), "test:a", CascadeEdges))
	require.NoError(t, tx.Commit())
	_, err = view.GetNode(t.Context(), "a")
	require.ErrorIs(t, err, ErrNotFound)
	require.Equal(t, NodeID("b"), requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding).ID)
	require.Equal(t, NodeID("test:b"), requireEmbeddingCandidate(t, engine.FindNodeNeedingEmbedding).ID)
}

// passingStore is a store of a Go program that passes the search on.
type passingStore struct{ *BadgerEngine }

func (s passingStore) FindAdmittedEmbeddingCandidate(ctx context.Context, admits func(NodeID) bool) (*Node, error) {
	return FindAdmittedEmbeddingCandidate(ctx, s.BadgerEngine, admits)
}

// A view asks its own GetNode, whatever store is behind it, and hands out the whole node.
func TestAViewOfAnotherStoreHandsOutNoHiddenNode(t *testing.T) {
	engine := ruleStore(t, false)
	for _, name := range []string{"doc", "next"} {
		_, err := engine.CreateNode(t.Context(), ruleNode(name, "Doc"))
		require.NoError(t, err)
	}
	view := NewNamespacedEngine(passingStore{engine}, "test")
	found := requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding)
	require.Equal(t, "the text of doc", found.Properties["content"])
	require.True(t, found.EmbeddingMark().HasVersion())
	require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, "test:doc", true))
	require.Equal(t, NodeID("next"), requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding).ID)
}

// failingStore can't read one of its nodes now.
type failingStore struct {
	passingStore
	id      NodeID
	failure error
}

func (s failingStore) GetNode(ctx context.Context, id NodeID) (*Node, error) {
	if id == s.id {
		return nil, s.failure
	}
	return s.BadgerEngine.GetNode(ctx, id)
}

// A node that can't be read now is not one that is not there. The caller hears of it, and gets
// no other one instead. Its mark stays.
func TestANodeThatCantBeReadIsNotPassedOver(t *testing.T) {
	engine := ruleStore(t, false)
	for _, name := range []string{"a", "b"} {
		_, err := engine.CreateNode(t.Context(), ruleNode(name, "Doc"))
		require.NoError(t, err)
	}
	store := failingStore{passingStore{engine}, "test:a", errors.New("it can't be read now")}
	for name, find := range map[string]func() (*Node, error){
		"a store": func() (*Node, error) { return findNodeAndReadIt(t.Context(), store, store.MarkNodeEmbedded) },
		"a view":  func() (*Node, error) { return NewNamespacedEngine(store, "test").FindNodeNeedingEmbedding(t.Context()) },
	} {
		node, err := find()
		require.ErrorIs(t, err, store.failure, name)
		require.Nil(t, node, name)
		require.Equal(t, []string{"test:a", "test:b"}, markedNodes(t, engine), name)
	}
}

// A mark that is decided anew does not count as added.
func TestAMarkThatIsThereIsNotCounted(t *testing.T) {
	engine := ruleStore(t, false)
	_, err := engine.CreateNode(t.Context(), ruleNode("doc", "Doc"))
	require.NoError(t, err)
	find := func() EmbeddingMark {
		found, err := FindEmbeddingCandidate(t.Context(), engine)
		require.NoError(t, err)
		return found.EmbeddingMark()
	}
	seen := find()
	added, removed, err := engine.correctPendingMarkers(t.Context(), []NodeID{"test:doc"})
	require.NoError(t, err)
	require.Zero(t, added+removed)
	require.NotEqual(t, seen, find())
}

// The queue takes the mark of a hidden node like that of one that is gone. When the node is shown
// again it gets a new one, also if the queue has only read the node by then and takes the old
// mark afterwards.
func TestANodeThatIsShownAgainWaits(t *testing.T) {
	for name, show := range map[string]func(*BadgerEngine) error{
		"by hand": func(b *BadgerEngine) error {
			return b.SetManualSuppression(context.Background(), StoredEntityNodeKind, "test:doc", false)
		},
		"by a decay rule": func(b *BadgerEngine) error {
			_, err := b.EnqueueDeindexIfSuppressed(context.Background(), "test:doc", false)
			return err
		},
	} {
		for _, taken := range []string{"before", "after"} {
			t.Run(name+", taken "+taken, func(t *testing.T) {
				engine := ruleStore(t, false)
				engine.SetDecayEnabled(true)
				node := ruleNode("doc", "Doc")
				if name != "by hand" {
					node.SetRuntimeMetadata(NodeRuntimeMetadata{VisibilitySuppressed: true})
				}
				_, err := engine.CreateNode(t.Context(), node)
				require.NoError(t, err)
				if name == "by hand" {
					require.NoError(t, engine.SetManualSuppression(t.Context(), StoredEntityNodeKind, "test:doc", true))
				}
				_, err = engine.GetNode(t.Context(), "test:doc")
				require.ErrorIs(t, err, ErrNotFound)
				seen, err := FindEmbeddingCandidate(t.Context(), engine)
				require.NoError(t, err)
				require.NotNil(t, seen)
				if taken == "before" {
					require.True(t, engine.MarkNodeEmbedded(seen.EmbeddingMark()))
					require.Empty(t, markedNodes(t, engine))
				}
				require.NoError(t, show(engine))
				_, err = engine.GetNode(t.Context(), "test:doc")
				require.NoError(t, err)
				require.Equal(t, []string{"test:doc"}, correctedMarks(t, engine))
				if taken == "after" {
					require.True(t, engine.MarkNodeEmbedded(seen.EmbeddingMark()))
				}
				require.Equal(t, []string{"test:doc"}, markedNodes(t, engine))
			})
		}
	}
}

// A view of a database searches and takes among its own nodes only, and the store below does both.
func TestAViewSearchesAndTakesItsOwnNodesOnly(t *testing.T) {
	engine := ruleStore(t, false)
	for _, id := range []NodeID{"a:doc", "test:doc", "z:doc"} {
		node := ruleNode("doc", "Doc")
		node.ID = id
		_, err := engine.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	view, other := NewNamespacedEngine(engine, "test"), NewNamespacedEngine(engine, "a")
	found := requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding)
	require.Equal(t, NodeID("doc"), found.ID)
	require.Equal(t, "the text of doc", found.Properties["content"])
	require.False(t, other.MarkNodeEmbedded(found.EmbeddingMark()), "a mark of another database")
	require.Equal(t, []string{"a:doc", "test:doc", "z:doc"}, markedNodes(t, engine))
	require.True(t, view.MarkNodeEmbedded(found.EmbeddingMark()))
	require.Equal(t, []string{"a:doc", "z:doc"}, markedNodes(t, engine))
	require.Nil(t, requireEmbeddingCandidate(t, view.FindNodeNeedingEmbedding))

	added, err := view.RefreshPendingEmbeddings(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, added, "what was added")
	added, err = NewNamespacedEngine(struct{ Engine }{engine}, "test").RefreshPendingEmbeddings(t.Context())
	require.Error(t, err, "a store without an index")
	require.Zero(t, added)
}

// A commit whose rule stands is not gone through for its nodes. With these 100,000 relationships
// that would take half a second here.
func TestACommitUnderTheSameRuleIsNotGoneThrough(t *testing.T) {
	engine := ruleStore(t, false)
	operations := make([]Operation, 100000)
	for i := range operations {
		operations[i].Type = OpCreateEdge
	}
	cw := &commitWriter{engine: engine, embeddingRule: engine.embeddingPolicies(), entityOperations: operations}
	began := time.Now()
	for range 1000 {
		cw.compareMarks()
	}
	require.Less(t, time.Since(began), 100*time.Millisecond)
}

// A setting that changes nothing is not published. One that was changed and changed back is.
func TestASettingThatChangesNothingIsNotPublished(t *testing.T) {
	engine := ruleStore(t, false)
	rules := engine.embeddingPolicies()
	engine.SetEmbeddingLabelPolicy("", []string{"Doc"}, nil)
	require.Same(t, rules, engine.embeddingPolicies())
	includeNotes(engine)
	engine.SetEmbeddingLabelPolicy("", []string{"Doc"}, nil)
	require.NotSame(t, rules, engine.embeddingPolicies())
}

// Nobody has to listen to corrections, also if that is said with nil.
func TestACorrectionWithoutAListener(t *testing.T) {
	engine := ruleStore(t, false)
	engine.OnEmbeddingMarksCorrected(func(bool) { t.Error("nobody listens any more") })
	engine.OnEmbeddingMarksCorrected(nil)
	require.NoError(t, openAcrossAChange(t, engine).Commit())
	require.Equal(t, []string{"test:note"}, correctedMarks(t, engine))
}

// What is saved for an embedding decides the mark in the same commit, by what the store reads
// back: a reset leaves a node that waits, unless its body has vectors of its own.
func TestASavedEmbeddingDecidesTheMark(t *testing.T) {
	engine := ruleStore(t, false)
	_, err := engine.CreateNode(t.Context(), ruleNode("beside", "Doc"))
	require.NoError(t, err)
	inBody := ruleNode("body", "Doc")
	inBody.ChunkEmbeddings = [][]float32{{1, 2, 3}}
	_, err = engine.CreateNode(t.Context(), inBody)
	require.NoError(t, err)
	save := func(id NodeID, vectors [][]float32, meta map[string]any) {
		t.Helper()
		require.NoError(t, engine.UpdateNodeEmbeddingSidecar(t.Context(), embeddingWriteback(t, engine, id, vectors, meta, time.Time{})))
	}
	require.Equal(t, []string{"test:beside"}, markedNodes(t, engine))
	save("test:beside", [][]float32{{1, 2, 3}}, map[string]any{"chunk_count": 1})
	require.Empty(t, markedNodes(t, engine), "it has its vectors")
	save("test:beside", nil, nil)
	require.Equal(t, []string{"test:beside"}, markedNodes(t, engine), "a reset")
	save("test:beside", nil, map[string]any{"embedding_failed": true})
	require.Empty(t, markedNodes(t, engine), "it is given up")
	save("test:body", nil, nil)
	require.Empty(t, markedNodes(t, engine), "the vectors of the body are still there")
	save("test:body", nil, map[string]any{EmbeddingCallerPendingKey: true})
	require.Equal(t, []string{"test:body"}, markedNodes(t, engine), "a caller has asked for new ones")
}

// The search for work, a mark that is written, and the start of a database's accounting come
// together: the search is under way, the mark is committed, and the accounting takes the store
// for itself and waits for every publication. Each of them comes to an end (N152-1516).
func TestASearchAMarkAndTheAccountingEnd(t *testing.T) {
	for name, write := range map[string]func(*BadgerEngine) error{
		"a node created": func(engine *BadgerEngine) error {
			_, err := engine.CreateNode(context.Background(), ruleNode("new", "Doc"))
			return err
		},
		"a node updated": func(engine *BadgerEngine) error {
			return engine.UpdateNode(context.Background(), NodeUpdateRequest{After: ruleNode("two", "Doc", "More")})
		},
		"a transaction": func(engine *BadgerEngine) error {
			tx, err := engine.BeginTransaction(context.Background(), OrdinaryBegin)
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if _, err := tx.CreateNode(context.Background(), ruleNode("new", "Doc")); err != nil {
				return err
			}
			return tx.Commit()
		},
		"the queue gives a node back": func(engine *BadgerEngine) error {
			engine.AddToPendingEmbeddings("test:two")
			return nil
		},
		"a scan finds a node": func(engine *BadgerEngine) error {
			_, err := engine.RefreshPendingEmbeddings(context.Background())
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			engine := ruleStore(t, false)
			prepareRuleWrite(t, engine, nil)
			for _, id := range []string{"one", "two"} {
				_, err := engine.CreateNode(t.Context(), ruleNode(id, "Doc"))
				require.NoError(t, err)
			}
			takeMark(engine, "test:two")
			searching, goOn := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(goOn) })
			t.Cleanup(release)
			var first sync.Once
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel() // frees the search, and with it the others, if they stand still
			searched, marked, accounted := make(chan error, 1), make(chan error, 1), make(chan error, 1)
			go func() {
				_, err := FindAdmittedEmbeddingCandidate(ctx, engine, func(NodeID) bool {
					if engine.pendingCandidates.loaded {
						first.Do(func() { close(searching); <-goOn })
					}
					return true
				})
				searched <- err
			}()
			receive(t, "the search is under way", searching)
			before := engine.db.oracle.published.Load()
			go func() { marked <- write(engine) }()
			require.Eventually(t, func() bool { return engine.db.oracle.published.Load() > before }, 10*time.Second, time.Millisecond, "the mark is committed")
			go func() {
				accounted <- engine.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) { return nil, nil }, nil)
			}()
			taken := func(lock *trackedRWMutex) bool {
				lock.mu.Lock()
				defer lock.mu.Unlock()
				return lock.writer || lock.waitingWriters > 0
			}
			require.Eventually(t, func() bool {
				return taken(&engine.db.restGate) || taken(&engine.writeBarrier) || len(accounted) > 0
			}, 10*time.Second, time.Millisecond, "the accounting has begun")
			release()
			stands := time.After(10 * time.Second)
			for _, end := range []struct {
				of   string
				done chan error
			}{{"the search", searched}, {"the write", marked}, {"the accounting", accounted}} {
				select {
				case err := <-end.done:
					require.NoError(t, err, end.of)
				case <-stands:
					cancel()
					_ = receive(t, end.of+" after the cancel", end.done)
					t.Fatalf("%s stands still, until the search is cancelled", end.of)
				}
			}
			require.Contains(t, markedNodes(t, engine), "test:one")
		})
	}
}
