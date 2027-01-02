package storage

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"strings"
	"sync/atomic"
	"time"

	"github.com/orneryd/hbdb"
	"github.com/orneryd/nornicdb/pkg/localization"
	"github.com/orneryd/nornicdb/pkg/util"
)

// embeddingContentUpdatedAtKey is the internal sidecar-metadata key that
// records the body UpdatedAt the embedding was generated from. Reads compare
// it to the body's current UpdatedAt: a mismatch means the content changed
// after the embedding was computed, so the sidecar state is stale and must be
// ignored until the worker re-embeds the new content. The key is never
// returned to callers.
const embeddingContentUpdatedAtKey = "__nornic_content_updated_at"

// reservedEmbeddingMetaChunkIndex is the chunk index under which the worker's
// embedding metadata record is stored. It lives in the EXISTING embedding key
// space (prefixEmbedding, 0x08). The authoritative metadata therefore needs
// no migration arm; the separate failure-only index is rebuilt from it when
// an older store opens. Real chunk counts never approach 2^31-1, so the
// reserved index cannot collide with a stored vector.
const reservedEmbeddingMetaChunkIndex = int(0x7FFFFFFF)

// embeddingMetaKey creates the key for a node's sidecar embedding metadata
// record: an ordinary embedding-chunk key with the reserved chunk index.
func embeddingMetaKey(nodeID NodeID) []byte {
	return embeddingKey(nodeID, reservedEmbeddingMetaChunkIndex)
}

// embeddingFailureKey is ordered by fully qualified node ID, matching the
// previous metadata scan's failure order while omitting healthy embeddings.
func embeddingFailureKey(nodeID NodeID) []byte {
	return append([]byte{prefixEmbeddingFailure}, []byte(nodeID)...)
}

var embeddingFailureIndexReadyKey = []byte{prefixMVCCMeta, prefixMVCCMetaEmbeddingFailureReady}

// embeddingMetaFromKey reports whether a raw embedding-prefix key is the
// metadata record for some node and, when so, the node ID it belongs to.
// Base chunk keys are [prefix][nodeID][0x00][4-byte index]; sharded part keys
// append [0x00][2-byte part], so a metadata record is exactly the base shape
// whose index bytes are the reserved index.
func embeddingMetaFromKey(key []byte) (NodeID, bool) {
	if len(key) < 6 || key[len(key)-5] != 0x00 {
		return "", false
	}
	if int(binary.BigEndian.Uint32(key[len(key)-4:])) != reservedEmbeddingMetaChunkIndex {
		return "", false
	}
	return NodeID(key[1 : len(key)-5]), true
}

// EmbeddingSidecarUpdater writes managed embedding state (chunk vectors and
// embedding metadata) for an existing node WITHOUT touching the node record:
// no MVCC version, no body rewrite, no UpdatedAt bump. node carries the
// properties and labels the embedding was computed from; the write lands
// only while the stored node still has them. Returns ErrNotFound when the
// node does not exist and ErrEmbeddingSourceChanged when it changed since it
// was read (#889); either way nothing is written.
type EmbeddingSidecarUpdater interface {
	UpdateNodeEmbeddingSidecar(ctx context.Context, node *Node) error
}

// EmbeddingFailureStreamer streams parked embedding failures from the
// embedding metadata key space without decoding node bodies.
type EmbeddingFailureStreamer interface {
	StreamParkedEmbeddingFailures(ctx context.Context, visit func(nodeID NodeID, meta map[string]any) error) (int, error)
}

// UpdateNodeEmbeddingSidecar persists only the embedding payload of an
// existing node in the dedicated embedding key space:
//
//   - chunk vectors under embeddingKey (old chunks replaced atomically, #703)
//   - EmbedMeta under embedMetaKey, stamped with the body UpdatedAt the
//     embedding was generated from
//   - the mark that the node waits is decided anew: saved vectors take it, a reset sets it
//
// The node record (nodeKey, MVCC head, version history) is never written and
// no MVCC version is created. The commit first reads the stored node in its
// first batch, whose reads Badger conflict-checks before anything is written
// (commitWriter): when the node is gone the result is ErrNotFound, and when
// its properties or labels differ from node's the embedding describes old
// content, so the result is ErrEmbeddingSourceChanged and the pending marker
// the business write set stays (#889). A business write committing between
// that read and this commit fails the commit with a conflict, reported as
// ErrEmbeddingSourceChanged too.
func (b *BadgerEngine) UpdateNodeEmbeddingSidecar(ctx context.Context, node *Node) error {
	if node == nil {
		return ErrInvalidData
	}
	var write *entityWriteContext
	var releaseWrite func()
	release := func() {
		if releaseWrite != nil {
			releaseWrite()
		}
	}
	defer release()
	notification := b.queueCommitOperations(nil, &Operation{embeddingOutcome: true}, notificationAtCommit)
	err := commitEmbeddingOutcome(ctx, node, func() error {
		if node.ID == "" {
			return ErrInvalidID
		}
		if !strings.Contains(string(node.ID), ":") {
			return localizedError(localization.StorageClientNodeIDNamespaceUnprefixed(string(node.ID)), nil)
		}
		if err := b.ensureOpen(false); err != nil {
			return err
		}
		source, err := b.readNodeMetadata(ctx, node.ID, storedRead, nodeItemQueryMetadata)
		if err != nil {
			return err
		}
		if err := b.checkEmbeddingSourceInTxn(ctx, nil, node, source); err != nil {
			return err
		}
		if hook := embeddingSourceCheckedHook.Load(); hook != nil {
			(*hook)()
		}
		write, releaseWrite, err = b.beginEntityWrite(ctx, string(node.ID), false, nil)
		if err != nil {
			return err
		}
		return b.persistNodeEmbeddingSidecar(node, notification, write)
	}, func(accepted *Node) {
		capturePublicationOperations(notification, []Operation{{Type: OpUpdateNode, Node: accepted, embeddingOutcome: true}})
		release()
		b.completeCommitNotification(notification)
	})
	if err != nil {
		release()
		completeEmbeddingDelivery(ctx, func() { b.completeCommitNotification(notification) })
	} else if attempt := node.EmbeddingAttempt(); attempt != nil && attempt.provider != nil {
		// The reservation cannot drain until PersistEmbeddingOutcome makes it
		// ready. Never hold the provider lock behind another notification.
		b.notificationMu.Lock()
		attempt.handoff.Store(b.notificationHead == notification && !b.notificationDraining)
		b.notificationMu.Unlock()
	}
	return err
}

func (b *BadgerEngine) persistNodeEmbeddingSidecar(node *Node, notification *commitNotification, write *entityWriteContext) error {
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurPut)

	meta := make(map[string]any, util.SafePreallocSum(len(node.EmbedMeta), 2))
	for key, value := range node.EmbedMeta {
		if key != embeddingRangeManifestKey {
			meta[key] = value
		}
	}
	// No embedding state means the record is DELETED: the content stamp alone
	// is not metadata, and a record holding only the stamp would surface as an
	// empty EmbedMeta on reads.
	writeMeta := len(meta) > 0
	if writeMeta {
		if !node.UpdatedAt.IsZero() {
			meta[embeddingContentUpdatedAtKey] = node.UpdatedAt.UTC().Format(time.RFC3339Nano)
		}
	}

	if b.writeBehind != nil {
		// Ordered after the acknowledged commits of the node
		// (orderAfterBufferedCommits): it checks the embedding against the
		// newest body, and no replay of an older one lands over it. The
		// commits its drain replays are delivered once the order is released.
		var order orderHold
		if _, err := b.orderAfterBufferedCommits(write.ctx, &order, writtenEntities{nodes: []NodeID{node.ID}}); err != nil {
			return err
		}
		defer order.release()
	}
	// One atomic engine write (#703): check the stored node, then delete the
	// previous chunk vectors and metadata record, write the new chunk
	// vectors, write or delete the metadata record at its reserved chunk
	// index, and decide the mark of the node (stageMark). Readers see the old
	// embedding state or the new one — never a mix.
	err := b.commitEngineWrite(write.ctx, func(cw *commitWriter) error {
		cw.embeddingOutcome = node
		cw.notification = notification
		cw.publishKeys = []any{node.ID, AffectedFact{NodeID: node.ID}}
		cw.publish = func(images *commitCacheImages) {
			b.graphMutationVersions.changed(namespaceForNodeID(node.ID))
		}
		if err := write.stagePublication(cw); err != nil {
			return err
		}
		var stored *Node
		if err := (func(txn *badger.Txn) error {
			before := node.UpdatedAt
			var err error
			if stored, err = b.embeddingSourceInTxn(write.ctx, txn, node); err != nil {
				return err
			}
			if writeMeta && !before.Equal(node.UpdatedAt) {
				meta[embeddingContentUpdatedAtKey] = node.UpdatedAt.UTC().Format(time.RFC3339Nano)
			}
			return nil
		})(cw.txn); err != nil {
			return err
		}
		var metadata map[string]any
		if writeMeta {
			metadata = meta
		}
		if err := cw.replaceEmbeddingSidecarKeys(node.ID, node.ChunkEmbeddings, metadata); err != nil {
			return err
		}

		return cw.write(cw.ctx, func(txn *badger.Txn) error {
			// The mark is decided by what the store reads back from now on. That can differ from
			// node: vectors in the body stay when this record goes, and vectors beside it are
			// found by their number only.
			after := *stored
			if writeMeta {
				settleSidecarState(&after, metadata)
			}
			return b.stageMark(txn, &after, false)
		})
	})
	if errors.Is(err, badger.ErrConflict) {
		return ErrEmbeddingSourceChanged
	}
	if err != nil {
		return err
	}

	return nil
}

// embeddingSourceCheckedHook, when set, runs in UpdateNodeEmbeddingSidecar
// after the stored node was checked and before the commit, so storage tests
// can land a business write in between (#889).
var embeddingSourceCheckedHook atomic.Pointer[func()]

// checkEmbeddingSourceInTxn reads the stored node in txn and reports
// ErrNotFound when it is gone and ErrEmbeddingSourceChanged when its
// embedding source (the properties and labels the embedding text policy
// feeds) differs from embedded's, the copy the embedding was computed from
// (#889, #963). The read is conflict-tracked by txn.
func (b *BadgerEngine) checkEmbeddingSourceInTxn(ctx context.Context, txn *badger.Txn, embedded *Node, logicalSource ...*Node) error {
	_, err := b.embeddingSourceInTxn(ctx, txn, embedded, logicalSource...)
	return err
}

// embeddingSourceInTxn is checkEmbeddingSourceInTxn, and returns the stored body.
func (b *BadgerEngine) embeddingSourceInTxn(ctx context.Context, txn *badger.Txn, embedded *Node, logicalSource ...*Node) (stored *Node, err error) {
	attempt := embedded.EmbeddingAttempt()
	if owner := embedded.runtimeState().embeddingOwner; attempt != nil && owner != nil && owner != b {
		return nil, ErrEmbeddingSourceChanged
	}
	var physical uint64
	if len(logicalSource) > 0 {
		stored = logicalSource[0]
		if stored == nil {
			return nil, ErrNotFound
		}
	} else {
		item, err := txn.Get(nodeKey(embedded.ID))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		physical = item.Version()
		if err := item.Value(func(value []byte) error {
			var err error
			stored, err = b.decodeNodeProjected(txn, namespaceForNodeID(embedded.ID), value, nil)
			return err
		}); err != nil {
			return nil, err
		}
	}

	if !b.sameEmbeddingSource(embedded, stored) {
		return nil, ErrEmbeddingSourceChanged
	}
	failed, _ := embedded.EmbedMeta["embedding_failed"].(bool)
	if attempt != nil && (attempt.RequireExactBody || failed || len(embedded.EmbedMeta) == 0) {
		var matches bool
		var err error
		if len(logicalSource) > 0 {
			matches, err = b.embeddingRevisionIsCurrent(ctx, embedded.ID, attempt.BodyRevision)
		} else {
			matches, err = attempt.BodyRevision.matches(b, txn, embedded.ID, physical)
		}
		if err != nil {
			return nil, err
		}
		if !matches {
			return nil, ErrEmbeddingSourceChanged
		}
	}
	vectors, meta := embedded.ChunkEmbeddings, embedded.EmbedMeta
	*embedded = *stored
	embedded.ChunkEmbeddings, embedded.EmbedMeta = vectors, meta
	state := embedded.runtimeState()
	state.metadata.EmbeddingsStoredSeparately = false // Published vectors are already hydrated.
	if len(logicalSource) > 0 {
		state.embeddingRevision = stored.EmbeddingRevision()
	} else {
		state.embeddingRevision = EmbeddingBodyRevision{physical: physical}
	}
	state.embeddingAttempt = attempt
	embedded.setRuntimeState(state)
	return stored, nil
}

// sameStoredValue compares two property values as stored values: numbers by
// value, lists and maps element by element, times as instants.
func sameStoredValue(a, b any) bool {
	// A stored NaN remains the same image when its bits have not changed.
	// Ordinary numeric comparison is deliberately unordered for NaNs, which
	// must not make an unchanged property look like a concurrent mutation.
	switch x := a.(type) {
	case float64:
		if y, ok := b.(float64); ok && math.IsNaN(x) && math.IsNaN(y) {
			return math.Float64bits(x) == math.Float64bits(y)
		}
	case float32:
		if y, ok := b.(float32); ok && math.IsNaN(float64(x)) && math.IsNaN(float64(y)) {
			return math.Float32bits(x) == math.Float32bits(y)
		}
	}
	if _, ok := numericConstraintValue(a); ok {
		// Exactly, so an edit between integers beyond 2^53 is a change.
		order, numeric, ordered := compareConstraintNumbers(reflect.ValueOf(a), reflect.ValueOf(b))
		return numeric && ordered && order == 0
	}
	if x, ok := a.(time.Time); ok {
		y, ok := b.(time.Time)
		return ok && x.Equal(y)
	}
	va, vb := reflect.ValueOf(a), reflect.ValueOf(b)
	if !va.IsValid() || !vb.IsValid() {
		return !va.IsValid() && !vb.IsValid()
	}
	list := func(v reflect.Value) bool { return v.Kind() == reflect.Slice || v.Kind() == reflect.Array }
	switch {
	case list(va) && list(vb):
		if va.Len() != vb.Len() {
			return false
		}
		for i := 0; i < va.Len(); i++ {
			if !sameStoredValue(va.Index(i).Interface(), vb.Index(i).Interface()) {
				return false
			}
		}
		return true
	case va.Kind() == reflect.Map && vb.Kind() == reflect.Map:
		if va.Len() != vb.Len() {
			return false
		}
		for _, key := range va.MapKeys() {
			other := vb.MapIndex(key)
			if !other.IsValid() || !sameStoredValue(va.MapIndex(key).Interface(), other.Interface()) {
				return false
			}
		}
		return true
	}
	return reflect.DeepEqual(a, b)
}

// freshEmbeddingSidecarMeta is the embedding metadata node reads as: the
// sidecar record when it is fresh for node's body, without the internal
// content stamp; nil when the record holds nothing else.
func (b *BadgerEngine) freshEmbeddingSidecarMeta(read embeddingRecordReader, node *Node, nodeID NodeID) (map[string]any, bool, error) {
	meta, fresh, err := b.loadEmbeddingSidecar(read, node, nodeID)
	if err != nil || !fresh {
		return nil, false, err
	}
	delete(meta, embeddingContentUpdatedAtKey) // internal only
	delete(meta, embeddingRangeManifestKey)
	if len(meta) == 0 {
		meta = nil // empty metadata reads as no embedding state
	}
	return meta, true, nil
}

// GetNodeEmbeddingMeta returns a node's embedding metadata without its
// vectors, as GetNode reads it: the fresh sidecar record, else the body's
// own. An embedding-free read (GetNodeWithoutEmbeddings) leaves the sidecar
// out; a search hit's chunk places and kept chunk texts are read here. A
// node buffered by write-behind answers with its buffered state, as GetNode
// does; a buffered delete is gone.
func (b *BadgerEngine) GetNodeEmbeddingMeta(ctx context.Context, id NodeID) (map[string]any, error) {
	// ctx is the caller's read context: it owns admission and the buffered
	// overlay capture, so a canceled read never answers with metadata.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := b.pendingNamespaceConflict(namespaceForNodeID(id)); err != nil {
		return nil, err
	}

	if id == "" {
		return nil, ErrInvalidID
	}
	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}
	var state bufferedEntityState
	var meta map[string]any
	err := b.withReadView(ctx, func(w *WriteBehindBuffer) {
		state = w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: storedRead})
	}, func(txn *badger.Txn) error {
		if state.found {
			if state.deleted {
				return ErrNotFound
			}
			if counted := EmbedMetaWithoutVectors(state.node); counted != nil {
				meta = ownedEntries(nil, counted)
			}
			return nil
		}
		item, err := txn.Get(nodeKey(id))
		if err == badger.ErrKeyNotFound {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return item.Value(func(val []byte) error {
			namespace, _, _ := ParseDatabasePrefix(string(id))
			node, err := b.decodeNodeProjected(txn, namespace, val, nil)
			if err != nil {
				return err
			}
			node, err = b.loadNodeEmbeddingState(embeddingRecordReader{txn: txn}, node, id, false)
			if err != nil {
				return err
			}
			meta = EmbedMetaWithoutVectors(node)
			return nil
		})
	})
	if err != nil {
		return nil, err
	}
	return meta, nil
}

// loadEmbeddingSidecar returns the sidecar metadata for nodeID, or
// (nil, false, nil) when no sidecar exists or the sidecar is stale (the body
// changed after the embedding was generated). Sidecar state takes precedence
// over body-inline embedding state when present and fresh.
func (b *BadgerEngine) loadEmbeddingSidecar(read embeddingRecordReader, node *Node, nodeID NodeID) (map[string]any, bool, error) {
	record, err := read.record(embeddingMetaKey(nodeID))
	if err == badger.ErrKeyNotFound {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to get embedding metadata for node %s: %w", nodeID, err)
	}
	var meta map[string]any
	if err := record.value(func(data []byte) error { return decodeValue(data, &meta) }); err != nil {
		return nil, false, fmt.Errorf("failed to decode embedding metadata for node %s: %w", nodeID, err)
	}
	return validateEmbeddingSidecarMeta(meta, node)
}

func validateEmbeddingSidecarMeta(meta map[string]any, node *Node) (map[string]any, bool, error) {
	if meta == nil {
		return nil, false, nil
	}
	// msgpack may decode chunk_count as int8/uint16/... — canonicalize it to
	// int so callers observe the same type the legacy cached writeback left
	// in memory.
	if _, present := meta["chunk_count"]; present {
		meta["chunk_count"] = chunkCountFromMeta(meta)
	}
	if contentAt, ok := meta[embeddingContentUpdatedAtKey].(string); ok {
		if node.UpdatedAt.IsZero() || contentAt != node.UpdatedAt.UTC().Format(time.RFC3339Nano) {
			// The body moved on after the embedding was generated; the
			// sidecar describes stale content and must not be served.
			return nil, false, nil
		}
	}
	return meta, true, nil
}

// StreamParkedEmbeddingFailures visits only parked failure keys once the
// durable index is ready. Older stores use the authoritative metadata scan
// until their one-time backfill finishes. Neither path decodes node bodies.
func (b *BadgerEngine) StreamParkedEmbeddingFailures(ctx context.Context, visit func(nodeID NodeID, meta map[string]any) error) (int, error) {
	if err := b.pendingNamespaceConflict(""); err != nil {
		return 0, err
	}

	if err := b.ensureOpen(false); err != nil {
		return 0, err
	}
	count := 0
	err := b.withView(func(txn *badger.Txn) error {
		indexed, err := embeddingFailureIndexReady(txn)
		if err != nil {
			return err
		}
		prefix := []byte{prefixEmbedding}
		if indexed {
			prefix[0] = prefixEmbeddingFailure
		}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			item := it.Item()
			var nodeID NodeID
			if indexed {
				nodeID = NodeID(item.Key()[1:])
				item, err = txn.Get(embeddingMetaKey(nodeID))
				if errors.Is(err, badger.ErrKeyNotFound) {
					continue // A stale derived key cannot invent a failure.
				}
				if err != nil {
					return err
				}
			} else {
				var ok bool
				nodeID, ok = embeddingMetaFromKey(item.Key())
				if !ok {
					continue // A chunk vector (or shard part), not metadata.
				}
			}
			var meta map[string]any
			if err := item.Value(func(val []byte) error {
				return decodeValue(val, &meta)
			}); err != nil {
				continue
			}
			if failed, _ := meta["embedding_failed"].(bool); !failed {
				continue
			}
			delete(meta, embeddingRangeManifestKey)
			count++
			if err := visit(nodeID, meta); err != nil {
				if errors.Is(err, ErrIterationStopped) {
					return ErrIterationStopped
				}
				return err
			}
		}
		return nil
	})
	if err == ErrIterationStopped {
		err = nil
	}
	return count, err
}

func embeddingFailureIndexReady(txn *badger.Txn) (bool, error) {
	item, err := txn.Get(embeddingFailureIndexReadyKey)
	if errors.Is(err, badger.ErrKeyNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var ready bool
	err = item.Value(func(value []byte) error {
		ready = len(value) == 1 && value[0] == 1
		return nil
	})
	return ready, err
}
