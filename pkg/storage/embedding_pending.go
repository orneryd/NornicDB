package storage

import (
	"bytes"
	"context"

	"github.com/orneryd/hbdb"
)

// PendingEmbeddingCounter counts MAIN in one snapshot. accept may filter
// IDs without decoding bodies or loading vectors. Key bytes are borrowed
// for the callback only; callers must not retain or modify them.
//
// ctx is the caller's context: a fallback scan of an engine without the index
// runs under it, never under a context nobody can end.
type PendingEmbeddingCounter interface {
	CountPendingEmbeddingIDs(ctx context.Context, accept func([]byte) bool) int
}

type scopedPendingEmbeddingCounter interface {
	readPendingEmbeddingCountInScope(ctx context.Context, scope string, accept func([]byte) bool) (int, error)
}

func (b *BadgerEngine) CountPendingEmbeddingIDs(ctx context.Context, accept func([]byte) bool) int {
	count, _ := b.ReadPendingEmbeddingCount(ctx, accept)
	return count
}

// ReadPendingEmbeddingCount reports the count or the error preventing the read.
func (b *BadgerEngine) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	return b.readPendingEmbeddingCountInScope(ctx, "", accept)
}

func (b *BadgerEngine) readPendingEmbeddingCountInScope(ctx context.Context, scope string, accept func([]byte) bool) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if err := b.pendingPrefixConflict(scope); err != nil {
		return 0, err
	}

	count := 0
	err := b.withView(func(txn *badger.Txn) error {
		prefix := pendingEmbedKey(NodeID(scope))
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		var cancellation bulkReadCancellation
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			if err := cancellation.check(ctx); err != nil {
				return err
			}
			if accept == nil || accept(it.Item().Key()[len(prefix):]) {
				count++
			}
		}
		return nil
	})
	return count, err
}

// CountPendingEmbeddingIDs preserves the storage capability's fallback for
// engines without a durable pending index, using selection's eligibility rule.
func CountPendingEmbeddingIDs(ctx context.Context, engine Engine, accept func([]byte) bool) int {
	if counter, ok := engine.(PendingEmbeddingCounter); ok {
		return counter.CountPendingEmbeddingIDs(ctx, accept)
	}
	count, _ := ReadPendingEmbeddingCount(ctx, engine, accept)
	return count
}

// ReadPendingEmbeddingCount returns the count and any error from the pending
// index or node scan. Callers must check the error before treating zero as drained.
func ReadPendingEmbeddingCount(ctx context.Context, engine Engine, accept func([]byte) bool) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if reader, ok := engine.(interface {
		ReadPendingEmbeddingCount(context.Context, func([]byte) bool) (int, error)
	}); ok {
		return reader.ReadPendingEmbeddingCount(ctx, accept)
	}
	count := 0
	err := engine.StreamNodesWithOptions(ctx, StreamNodesOptions{WithEmbeddings: true}, func(node *Node) error {
		if NodeNeedsEmbedding(node) && (accept == nil || accept([]byte(node.ID))) {
			count++
		}
		return nil
	})
	return count, err
}

func (n *NamespacedEngine) CountPendingEmbeddingIDs(ctx context.Context, accept func([]byte) bool) int {
	count, _ := n.ReadPendingEmbeddingCount(ctx, accept)
	return count
}

// ReadPendingEmbeddingCount counts pending work in this database.
func (n *NamespacedEngine) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	return readPendingEmbeddingCountInScope(ctx, n.inner, n.nodeScope(), accept)
}

func (w *WALEngine) CountPendingEmbeddingIDs(ctx context.Context, accept func([]byte) bool) int {
	return CountPendingEmbeddingIDs(ctx, w.engine, accept)
}

// ReadPendingEmbeddingCount reads the underlying durable pending index.
func (w *WALEngine) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	return ReadPendingEmbeddingCount(ctx, w.engine, accept)
}

func (w *WALEngine) readPendingEmbeddingCountInScope(ctx context.Context, scope string, accept func([]byte) bool) (int, error) {
	return readPendingEmbeddingCountInScope(ctx, w.engine, scope, accept)
}

func readPendingEmbeddingCountInScope(ctx context.Context, engine Engine, scope string, accept func([]byte) bool) (int, error) {
	if counter, ok := engine.(scopedPendingEmbeddingCounter); ok {
		return counter.readPendingEmbeddingCountInScope(ctx, scope, accept)
	}
	prefix := []byte(scope)
	return ReadPendingEmbeddingCount(ctx, engine, func(id []byte) bool {
		return bytes.HasPrefix(id, prefix) && (accept == nil || accept(id[len(prefix):]))
	})
}

func (c *CompositeEngine) CountPendingEmbeddingIDs(ctx context.Context, accept func([]byte) bool) int {
	total, _ := c.readPendingEmbeddingCount(ctx, constituentAccessOptional, accept)
	return total
}

// ReadPendingEmbeddingCount requires a successful read of every constituent.
func (c *CompositeEngine) ReadPendingEmbeddingCount(ctx context.Context, accept func([]byte) bool) (int, error) {
	return c.readPendingEmbeddingCount(ctx, constituentAccessRequired, accept)
}

func (c *CompositeEngine) readPendingEmbeddingCount(ctx context.Context, access constituentAccess, accept func([]byte) bool) (int, error) {
	total := 0
	err := walkReadableConstituents(c, access, func(_ string, engine Engine) error {
		count, err := ReadPendingEmbeddingCount(ctx, engine, accept)
		total += count
		if access == constituentAccessRequired {
			return err
		}
		return nil
	})
	return total, err
}

// SearchesPendingEmbeddings reports whether FindAdmittedEmbeddingCandidate searches a pending
// index of engine, so that nothing else has to look for waiting nodes. An engine that offers this
// search has to let marks be removed as well: that is how the search gets past a node.
func SearchesPendingEmbeddings(engine Engine) bool {
	switch e := ConcreteEngine(engine).(type) {
	case *BadgerEngine, *MemoryEngine:
		return true
	case *WALEngine:
		return SearchesPendingEmbeddings(e.engine)
	case *NamespacedEngine:
		return SearchesPendingEmbeddings(e.inner)
	case interface {
		FindAdmittedEmbeddingCandidate(context.Context, func(NodeID) bool) (*Node, error)
	}:
		return true
	}
	return false
}
