package storage

import (
	"context"

	"github.com/dgraph-io/badger/v4"
)

// readStoredPresence selects acknowledged physical existence through the same
// coherent overlay/native cut as entity reads, without hydrating a body or its
// embedding sidecars. Hidden entities remain present for integrity validation.
func (b *BadgerEngine) readStoredPresence(ctx context.Context, kind bufferedEntityKind, id string) (bool, error) {
	var present bool
	view, err := b.captureReadView(ctx, nil, readViewOptions{
		scope: namespaceForNodeID(NodeID(id)),
		cached: func(buffer *WriteBehindBuffer) (bool, error) {
			state := buffer.entityStateLocked(kind, id, bufferedReadVisibility{engine: b, visibility: storedRead})
			if !state.found {
				return false, nil
			}
			present = !state.deleted
			return true, nil
		},
	})
	if err != nil {
		return false, err
	}
	if view == nil {
		return present, nil
	}
	var key []byte
	if kind == bufferedEdgeEntity {
		key = edgeKey(EdgeID(id))
	} else {
		key = nodeKey(NodeID(id))
	}
	err = view.readAndClose(ctx, func(txn *badger.Txn) error {
		_, err := txn.Get(key)
		if err != nil && err != badger.ErrKeyNotFound {
			return err
		}
		present = err == nil
		return ctx.Err()
	})
	if err != nil {
		return false, err
	}
	return present, nil
}

// requireStoredNodeBodies checks the final endpoints of a commit under its
// write-order authority. An acknowledged tombstone takes precedence over a
// cached or persisted body. Cold bodies must still pass the normal decoder,
// but checking them does not admit anything to either node cache.
func (b *BadgerEngine) requireStoredNodeBodies(ctx context.Context, ids []NodeID) error {
	if len(ids) == 0 {
		return ctx.Err()
	}
	if err := b.ensureOpen(false); err != nil {
		return err
	}
	var missing []NodeID
	var cancel bulkReadCancellation
	cached := func(buffer *WriteBehindBuffer) (bool, error) {
		missing = missing[:0]
		b.nodeCacheMu.RLock()
		defer b.nodeCacheMu.RUnlock()
		for _, id := range ids {
			if err := cancel.check(ctx); err != nil {
				return false, err
			}
			if id == "" {
				return false, ErrInvalidID
			}
			if state := buffer.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: storedRead}); state.found {
				if state.deleted || state.node == nil {
					return false, ErrNotFound
				}
				continue
			}
			if _, ok := b.nodeReadCacheImageLocked(id, nodeReadCacheFull); !ok {
				missing = append(missing, id)
			}
		}
		return len(missing) == 0, nil
	}
	return b.withReadView(ctx, nil, func(txn *badger.Txn) error {
		var point badger.PointReader
		var noEmbeddings bool
		if len(missing) >= snapshotEmbeddingAbsenceProbeReads {
			var err error
			noEmbeddings, err = embeddingRecordsAbsentAt(ctx, txn, "")
			if err != nil {
				return err
			}
		}
		for _, id := range missing {
			if err := cancel.check(ctx); err != nil {
				return err
			}
			item, err := point.Get(txn, nodeKey(id))
			if err == badger.ErrKeyNotFound {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			valueSize := item.ValueSize()
			if _, err := b.readNodeItemInTxn(txn, item, id, nodeItemFullEmbeddings, nodeBodyCacheNoAdmit, noEmbeddings, nil); err != nil {
				return err
			}
			if valueSize > 1<<20 {
				point = badger.PointReader{}
			}
		}
		return ctx.Err()
	}, readViewOptions{scopeKind: readNodeIDsScope, nodeIDs: ids, cached: cached})
}
