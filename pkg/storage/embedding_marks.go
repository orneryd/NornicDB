package storage

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"maps"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/orneryd/hbdb"
)

// This file is the one owner of the marks in the pending index. A mark says that a node waits
// for its embedding. writeMark alone writes them, and there are two reasons for it:
//
//   - The stored node and the rule (AdmitsEmbedding) say whether it waits. They are read in the
//     transaction that writes the mark: by a commit that writes the node (stageMark), or later
//     by a correction (correctPendingMarkers), which a scan, a commit and the queue ask for.
//   - The queue has taken the node into work (MarkNodeEmbedded). It names the mark that it has
//     seen, and another one stays. Every commit that leaves a node waiting writes its mark
//     anew, so the version of a mark stands for one text.
//
// So nobody removes a mark by what was true a moment ago.
//
// Each commit owns the marks of its nodes, and nobody waits for anybody.
//
// A commit marks its nodes by the rule that it has seen (embeddingPolicies). Once it is visible
// it compares: if there is another one by then, it has the marks of its nodes corrected.
// Whoever changes the rule publishes it first, and then has the stores scanned
// (RefreshPendingEmbeddings). That covers every order. The commit decides (D), is visible (V)
// and compares (C), in this order. The rule is published (P) before the scan takes its
// snapshot (S).
//
//   - P comes before C: the comparison finds the other rule, and the commit has its marks corrected.
//   - C comes before P: then V comes before S, and the scan sees the nodes of the commit.
//
// Each change publishes a new table of the rules, so one that was changed and changed back counts
// as another one. A comparison before the commit is visible would prove nothing, as the rule can
// change right after it.
//
// A correction is a commit like any other. It reads the node and its mark in the transaction
// that writes the mark, so a later commit of the same node makes it begin again. It does not
// compare: if the rule changes in that very moment, the scan by the clock corrects the mark. A
// mark that a search of the queue removes needs no comparison either, as the scan that the
// change asks for begins behind that search (EmbedWorker.scanStores). If a correction fails, or
// finds a node to embed, the owner of the store is told (OnEmbeddingMarksCorrected), who then
// has the stores scanned, or wakes its workers. If the server ends before a correction is done,
// the scan of its start does it.

// EmbeddingMark names the mark by which a search has found a node. Only the search makes one.
type EmbeddingMark struct {
	id      NodeID // as it is stored
	version uint64
}

// NodeID is the node of the mark, as the store names it.
func (mark EmbeddingMark) NodeID() NodeID { return mark.id }

// HasVersion reports whether the store tells the marks of one node apart. A store of a Go
// program need not.
func (mark EmbeddingMark) HasVersion() bool { return mark.version != 0 }

// EmbeddingMark is the mark by which a search has found the node. It has no version if the
// store gives none.
func (node *Node) EmbeddingMark() EmbeddingMark {
	if mark := node.runtimeState().embeddingMark; mark != nil {
		return *mark
	}
	return EmbeddingMark{id: node.ID}
}

// foundBy is a node with the mark by which the search has found it.
func (node *Node) foundBy(mark EmbeddingMark) *Node {
	state := node.runtimeState()
	state.embeddingMark = &mark
	node.setRuntimeState(state)
	return node
}

// writeMark says that a node waits, or that it does not.
func (b *BadgerEngine) writeMark(w kvWriter, id NodeID, waits bool) error {
	key := pendingEmbedKey(id)
	if !waits {
		return w.Delete(key)
	}
	if err := w.Set(key, []byte{}); err != nil {
		return err
	}
	if txn, direct := w.(*badger.Txn); direct {
		recordPendingEmbeddingKey(b, txn, key)
	}
	return nil
}

// stageMark decides the mark of a node in the transaction that writes the node. The store has
// no mark of a node that is created.
func (b *BadgerEngine) stageMark(w kvWriter, node *Node, created bool) error {
	waits := b.shouldIndexPendingEmbed(node)
	if created && !waits {
		return nil
	}
	return b.writeMark(w, node.ID, waits)
}

// markPendingEmbedLocked is stageMark for a transaction. The caller holds tx.mu.
func (tx *BadgerTransaction) markPendingEmbedLocked(node *Node, created bool) {
	if !tx.marked { // the first rule seen counts for all marks
		tx.embeddingRule, tx.marked = tx.engine.embeddingPolicies(), true
	}
	_ = tx.engine.stageMark(tx.staged(), node, created) // it is buffered, which does not fail
}

// markRuleLocked is the rule that the marks of the transaction follow.
func (tx *BadgerTransaction) markRuleLocked() *embeddingLabelPolicies {
	if !tx.marked {
		return tx.engine.embeddingPolicies()
	}
	return tx.embeddingRule
}

// MarkNodeEmbedded takes the mark by which a search has found a node, because the queue has the
// node now: in work, or for a later attempt. A mark that was written since is of a newer text,
// and stays. Without a version nothing is taken. It reports whether the mark that was seen is gone.
func (b *BadgerEngine) MarkNodeEmbedded(seen EmbeddingMark) bool {
	if !seen.HasVersion() {
		return false
	}
	// If a commit writes the mark meanwhile, this one fails, and that mark stays.
	err := b.withPublishingUpdate(context.Background(), func(txn *badger.Txn) error {
		item, err := txn.Get(pendingEmbedKey(seen.id))
		if errors.Is(err, badger.ErrKeyNotFound) || err == nil && item.Version() != seen.version {
			return nil
		}
		if err != nil {
			return err
		}
		return b.writeMark(txn, seen.id, false)
	}, nil, func(context.Context) ([]any, error) {
		return []any{namespaceWriteKey(namespaceForNodeID(seen.id))}, nil
	}, nil, nil)
	return err == nil
}

// AddToPendingEmbeddings has the mark of a node decided by its stored state: the queue gives the
// node back, or has found that there is nothing to embed. The queue holds its lock meanwhile, so
// what fails is left to the worker that corrects, and to whom that tells.
func (b *BadgerEngine) AddToPendingEmbeddings(nodeID NodeID) {
	if _, _, err := b.correctPendingMarkers(context.Background(), []NodeID{nodeID}); err != nil {
		b.log.Warn("add to the pending embeddings index failed", "subsystem", "embeddings_index", "node_id", string(nodeID), slog.Any("error", err))
		b.correctLater(slices.Values([]NodeID{nodeID}))
	}
}

// markCorrections are the nodes whose marks wait for a correction. One worker of the engine
// corrects them all.
type markCorrections struct {
	mu      sync.Mutex
	ids     map[NodeID]struct{}
	running bool
	told    atomic.Pointer[func(missing bool)]
}

// OnEmbeddingMarksCorrected sets who is told that nodes may wait which nobody has written: a
// correction has decided their marks, or some may be missing, and a scan finds them. nil: nobody.
// It is called without a lock of the engine.
func (b *BadgerEngine) OnEmbeddingMarksCorrected(told func(missing bool)) {
	if told == nil {
		b.markCorrections.told.Store(nil)
		return
	}
	b.markCorrections.told.Store(&told)
}

func (b *BadgerEngine) tellOfMarks(missing bool) {
	if told := b.markCorrections.told.Load(); told != nil {
		(*told)(missing)
	}
}

// nodeShown has the mark of a node decided anew that was hidden until now. While it was, the
// queue has taken its mark like that of a node that is gone.
func (b *BadgerEngine) nodeShown(id NodeID) {
	if b.embeddingsEnabled.Load() {
		b.correctLater(slices.Values([]NodeID{id}))
	}
}

// correctLater has the worker of the engine correct these marks. Nobody waits for it.
func (b *BadgerEngine) correctLater(nodes iter.Seq[NodeID]) {
	c := &b.markCorrections
	c.mu.Lock()
	defer c.mu.Unlock()
	for id := range nodes {
		if c.ids == nil {
			c.ids = make(map[NodeID]struct{})
		}
		c.ids[id] = struct{}{}
	}
	if len(c.ids) > 0 && !c.running {
		c.running = b.startEngineWorker(b.work.Context(), b.correctMarks) != nil
	}
}

func (b *BadgerEngine) correctMarks(ctx context.Context) {
	c := &b.markCorrections
	for {
		c.mu.Lock()
		ids := slices.Collect(maps.Keys(c.ids))
		c.ids = nil
		if len(ids) == 0 || ctx.Err() != nil {
			c.running = false
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		_, _, err := b.correctPendingMarkers(ctx, ids)
		if ctx.Err() != nil {
			continue // the engine ends
		}
		if err != nil {
			b.log.Warn("the marks of nodes that may wait for an embedding could not be corrected",
				"subsystem", "embeddings_index", slog.Any("error", err))
		}
		b.tellOfMarks(err != nil)
	}
}

// compareMarks is the comparison of a commit that is visible. The commits that a replay has
// written each compare for themselves. One recovered from the log has no rule: the scan of the
// start comes after it.
func (cw *commitWriter) compareMarks() {
	cw.commitMarksFollow(cw.embeddingRule, cw.entityOperations)
	for i := range cw.replayed {
		if commit := &cw.replayed[i]; !commit.recovered {
			cw.commitMarksFollow(commit.embeddingRule, commit.ops)
		}
	}
}

// commitMarksFollow has the marks of one commit corrected if any rule has changed since they were
// decided, also one of another database: that corrects nothing and does no harm.
func (cw *commitWriter) commitMarksFollow(seen *embeddingLabelPolicies, operations []Operation) {
	if seen != cw.engine.embeddingPolicies() && cw.engine.embeddingsEnabled.Load() {
		cw.engine.correctLater(cw.writtenNodes(operations))
	}
}

// writtenNodes are the nodes whose marks the commit has decided: those that operations have
// written and not deleted, and the one whose embedding was saved or reset.
func (cw *commitWriter) writtenNodes(operations []Operation) iter.Seq[NodeID] {
	return func(yield func(NodeID) bool) {
		if saved := cw.embeddingOutcome; saved != nil && !yield(saved.ID) {
			return
		}
		for i := range operations {
			op := &operations[i]
			id := op.NodeID
			if op.Node != nil {
				id = op.Node.ID
			}
			if (op.Type == OpCreateNode || op.Type == OpUpdateNode) && id != "" && !yield(id) {
				return
			}
		}
	}
}
