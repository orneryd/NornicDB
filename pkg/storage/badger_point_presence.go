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

// requireStoredNodeBodies validates final endpoints under write-order and
// entity authority. Tombstones mask cached bodies. Cold bodies pass the normal
// decoder without filling the cache. A caller-owned labels map, when supplied,
// retains the validated labels for positional counts.
func (b *BadgerEngine) requireStoredNodeBodies(ctx context.Context, ids []NodeID, labels map[NodeID]positionalStoredLabels) error {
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
		// An optimistic cache pass may restart under the overlay's read lock.
		clear(labels)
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
				if labels != nil {
					labels[id] = positionalStoredLabels{labels: state.node.Labels, exists: true}
				}
				continue
			}
			if node, ok := b.nodeReadCacheImageLocked(id, nodeReadCacheFull); !ok {
				missing = append(missing, id)
			} else if labels != nil {
				labels[id] = positionalStoredLabels{labels: node.Labels, exists: true}
			}
		}
		return len(missing) == 0, nil
	}
	return b.withReadView(ctx, nil, func(txn *badger.Txn) error {
		var point badger.PointReader
		var noEmbeddings bool
		var decoder *projectedNodeDecoder
		// Only labels escape this pass. A small property map can be
		// borrowed through decoding and sidecar validation, then cleared.
		var temporaryProperties borrowedPropertyMaps
		if len(missing) >= snapshotEmbeddingAbsenceProbeReads {
			var err error
			noEmbeddings, err = embeddingRecordsAbsentAt(ctx, txn, "")
			if err != nil {
				return err
			}
			if labels != nil {
				decoder = &projectedNodeDecoder{b: b, txn: txn, borrowedMaps: &temporaryProperties}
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
			node, err := b.readNodeItemWithDecoderInTxn(txn, item, id, nodeItemFullEmbeddings, nodeBodyCacheNoAdmit, noEmbeddings, nil, decoder)
			if err != nil {
				return err
			}
			if labels != nil {
				labels[id] = positionalStoredLabels{labels: node.Labels, exists: true}
			}
			temporaryProperties.reset()
			if valueSize > 1<<20 {
				point = badger.PointReader{}
			}
		}
		return ctx.Err()
	}, readViewOptions{scopeKind: readNodeIDsScope, nodeIDs: ids, cached: cached})
}
