// Package storage provides storage engine implementations for NornicDB.
package storage

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/localization"
)

// Node Operations
// ============================================================================

// CreateNode creates a new node in persistent storage.
// REQUIRES: node.ID must be prefixed with namespace (e.g., "nornic:node-123").
// This enforces that all nodes are namespaced at the storage layer.
func (b *BadgerEngine) CreateNode(ctx context.Context, node *Node) (NodeID, error) {
	return b.createNodeWithWriteContext(ctx, node, nil)
}

func (b *BadgerEngine) createNodeWithWriteContext(ctx context.Context, node *Node, inherited *entityWriteContext) (NodeID, error) {
	if node != nil {
		if handled, err := b.inMutationTransaction(ctx, string(node.ID), false, func(tx *BadgerTransaction) error {
			_, err := tx.CreateNode(ctx, node)
			return err
		}); handled {
			if err != nil {
				return "", err
			}
			return node.ID, nil
		}
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurPut)
	var entityID string
	if node != nil {
		entityID = string(node.ID)
	}
	write, releaseWrite, barrierErr := b.beginEntityWrite(ctx, entityID, false, inherited)
	if barrierErr != nil {
		return "", barrierErr
	}
	notification := b.queueCommitOperations(nil, nil, notificationAtCommit)
	defer func() { releaseWrite(); b.completeCommitNotification(notification) }()
	dbName, err := b.admitCreatedNode(node, nil)
	if err != nil {
		return "", err
	}
	schema := b.GetSchemaForNamespace(dbName)

	// The constraint keys' commit locks cover the check, the write and the
	// publication to the constraint cache, as for a transaction's commit.
	releaseUniqueLocks, lockErr := lockEngineWriteKeys(write.ctx, schema, node, write.owner)
	if lockErr != nil {
		return "", lockErr
	}
	defer releaseUniqueLocks()
	var persistSeparateEmbeddings bool
	var embeddingsToPersist [][]float32
	var image *Node
	// Ordered after the write-behind commits acknowledged before it
	// (orderAfterBufferedCommits), so their replay cannot undo it.
	var order orderHold
	if b.writeBehind != nil {
		_, orderErr := b.orderAfterBufferedCommits(write.ctx, &order, writtenEntities{nodes: []NodeID{node.ID}})
		if orderErr != nil {
			return "", orderErr
		}
		defer order.release()
	}
	// Capture before physical assembly can acquire the commit gate.
	constraints, preparationErr := capturePublicationConstraintView(write.ctx, schema)
	if preparationErr != nil {
		return "", preparationErr
	}
	var publicationFrame commitFrame
	publish := func(images *commitCacheImages) {
		b.publishCommitOperations(publicationFrame, true, true, images)
	}
	keys := func(preparationContext context.Context) ([]any, error) {
		operations := []Operation{{Type: OpCreateNode, Node: image}}
		// The frame publication reads is prepared here, once the commit's final
		// operations exist.
		frame, err := prepareCommitFrame(preparationContext, operations)
		if err != nil {
			return nil, err
		}
		publicationFrame = frame
		capturePublicationOperations(notification, operations)
		return appendNodePublicationKeys(preparationContext, nil, &constraints, node.ID, nil, image, true)
	}
	err = b.withPublishingUpdate(write.ctx, func(txn *badger.Txn) error {
		version, err := b.allocateMVCCVersion(ctx, txn, namespaceForNodeID(node.ID), time.Now())
		if err != nil {
			return err
		}
		key := nodeKey(node.ID)
		_, getErr := txn.Get(key)
		if getErr == nil {
			return ErrAlreadyExists
		}
		if getErr != badger.ErrKeyNotFound {
			return getErr
		}
		if err := b.validateNodeConstraintsInTxn(write.ctx, txn, node, schema, dbName, node.ID); err != nil {
			return err
		}
		data, embeddingsSeparate, err := b.writeCreatedNode(txn, txn, key, node)
		if err != nil {
			return err
		}
		if image, err = b.writtenNodeImage(data, node); err != nil {
			return err
		}
		if embeddingsSeparate {
			persistSeparateEmbeddings = true
			embeddingsToPersist = node.ChunkEmbeddings
		}
		if err := b.adjustNodeLabelCountsInTxn(txn, dbName, nil, node.Labels); err != nil {
			return err
		}
		if err := putIndexEntryCatalogInTxn(txn, string(node.ID), &IndexEntryCatalog{
			TargetID:    string(node.ID),
			TargetScope: "NODE",
			IndexKeys:   b.collectNodeIndexKeys(node.ID, node.Labels),
		}); err != nil {
			return localizedError(localization.StorageClientNodeIndexCatalogWriteFailed(err), err)
		}
		if b.shouldIndexPendingEmbed(node) {
			if err := b.setPendingEmbeddingInTxn(txn, node.ID); err != nil {
				return localizedError(localization.StorageClientNodePendingEmbedIndexWriteFailed(err), err)
			}
		}
		if err := b.applyTemporalIndexesForNodeChangeInTxn(write.ctx, txn, dbName, schema, nil, node); err != nil {
			return err
		}
		// Create-only path: primary key IS the current head body.
		return b.writeNodeMVCCHeadInTxn(txn, node.ID, version, false)
	}, publish, keys, notification, &publicationFrame.ops, func(cw *commitWriter) error {
		if persistSeparateEmbeddings {
			if err := cw.replaceEmbeddingRange(node.ID, embeddingsToPersist, nil); err != nil {
				return err
			}
		}
		return write.stagePublication(cw)
	})
	if err != nil {
		return "", err
	}

	return node.ID, nil
}

// admitCreatedNode owns the shared node-create input/namespace admission.
// The transactional caller holds tx.mu and already checked write admission;
// its snapshot pin and its later timestamp position remain transactional.
func (b *BadgerEngine) admitCreatedNode(node *Node, tx *BadgerTransaction) (string, error) {
	if node == nil {
		if tx != nil {
			return "", ErrInvalidID
		}
		return "", ErrInvalidData
	}
	if node.ID == "" || IsReservedNodeID(node.ID) {
		return "", ErrInvalidID
	}
	if tx == nil {
		if !strings.Contains(string(node.ID), ":") {
			return "", localizedError(localization.StorageClientNodeIDNamespaceUnprefixed(string(node.ID)), nil)
		}
		if err := b.ensureOpen(false); err != nil {
			return "", err
		}
		initializeCreationTimes(&node.CreatedAt, &node.UpdatedAt)
	} else {
		if err := tx.pinNamespaceFromIDLocked(string(node.ID)); err != nil {
			return "", err
		}
		return tx.namespace, nil
	}
	namespace, _, ok := ParseDatabasePrefix(string(node.ID))
	if !ok {
		return "", localizedError(localization.StorageClientNodeIDNamespaceRequired(string(node.ID)), nil)
	}
	return namespace, nil
}

// writeCreatedNode owns the encoded body and label writes of a node create.
// Direct writes and transaction staging supply their existing KV owner; their
// admission, counts, sidecar persistence and publication remain in that owner.
func (b *BadgerEngine) writeCreatedNode(codec *badger.Txn, target kvWriter, key []byte, node *Node) ([]byte, bool, error) {
	data, separate, err := b.encodeNodeInTxn(codec, namespaceForNodeID(node.ID), node)
	if err != nil {
		return nil, false, localizedError(localization.StorageClientNodeEncodeFailed(err), err)
	}
	if err := target.Set(key, data); err != nil {
		return nil, false, localizedError(localization.StorageClientNodeWriteFailed(err), err)
	}
	for _, label := range node.Labels {
		key, err := b.labelIndexKeyString(target, label, node.ID)
		if err != nil {
			if _, staged := target.(*stagedKV); staged {
				return nil, false, fmt.Errorf("label index: %w", err)
			}
			return nil, false, localizedError(localization.StorageClientNodeLabelIndexKeyBuildFailed(err), err)
		}
		if err := target.Set(key, []byte{}); err != nil {
			return nil, false, localizedError(localization.StorageClientNodeLabelIndexWriteFailed(err), err)
		}
	}
	return data, separate, nil
}

type nodeReadCacheMode uint8

const (
	nodeReadCacheFull        nodeReadCacheMode = iota
	nodeReadCacheFullNoAdmit                   // same full read, without populating either node cache
	nodeReadCacheQuery
	nodeReadCacheSnapshot
	nodeReadCacheWorkerProjection // bind the current revision without caching partial data
	nodeReadCacheProjection       // reads of the body alone: any cached image, never publish a partial decoded body
)

// getNodeByID is the shared cached node read: cache hit (copy via hitCopy),
// miss decode via decode, per-read visibility and optional cache store. GetNode and
// GetNodeWithoutEmbeddings differ only in the decode function, the cache-hit
// copy shape and whether the decoded node is cached. A nil hitCopy is reserved
// for a stored existence check: it avoids materializing a cache hit and returns
// no node image, while preserving the same admission, decode, and error behavior.
func (b *BadgerEngine) getNodeByID(ctx context.Context, id NodeID, v readVisibility, decode func(txn *badger.Txn, item *badger.Item) (*Node, error), hitCopy func(*Node) *Node, cacheMode nodeReadCacheMode, projection ...[]string) (*Node, error) {
	if id == "" {
		return nil, ErrInvalidID
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurGet)
	if err := b.ensureOpen(false); err != nil {
		return nil, err
	}

	gen := b.nodeCacheGen.current()
	var node *Node
	var bodyVersion uint64
	currentBody := b.projected && cacheMode == nodeReadCacheProjection && len(projection) > 0 && projection[0] != nil && !slices.Contains(projection[0], hasEmbeddingProperty)
	cached := func(w *WriteBehindBuffer) (bool, error) {
		node = nil
		bodyVersion = 0
		if w != nil {
			state := w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: v})
			if state.found {
				if state.deleted {
					return true, ErrNotFound
				}
				node = state.node
				return true, nil
			}
		}
		if cacheMode == nodeReadCacheSnapshot || cacheMode == nodeReadCacheWorkerProjection {
			return false, nil
		}
		b.nodeCacheMu.RLock()
		value, found := b.nodeReadCacheImageLocked(id, cacheMode)
		if found {
			node = value
		}
		b.nodeCacheMu.RUnlock()
		if !found && currentBody {
			read := b.readNodeBodyCache(id, 0, projection[0], nodeBodyBorrowed, false, true)
			node, bodyVersion, found = read.node, read.version, read.complete
		}
		return found, nil
	}
	// The cached callback resolves the requested buffered key while the owner
	// holds the retirement lock. Only a miss needs a transaction; no overlay
	// for this key remains to capture, and no decode closure is built on a hit.
	view, err := b.captureReadView(ctx, nil, readViewOptions{scope: namespaceForNodeID(id), cached: cached})
	loaded := view != nil
	var sourceTs uint64
	if view != nil {
		sourceTs = view.readTs
	}
	if err == nil && view != nil {
		err = view.readAndClose(ctx, func(txn *badger.Txn) error {
			item, err := txn.Get(nodeKey(id))
			if err == badger.ErrKeyNotFound {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			node, err = decode(txn, item)
			b.bindNodeReadSource(node, id, item.Version())
			return err
		})
	}
	if err != nil {
		return nil, err
	}
	if node == nil {
		return nil, ErrNotFound
	}
	if !loaded {
		// Captured cache and overlay versions are immutable. Materialize after
		// capture so copying does not extend either read lock or its hot frame.
		node = hitCopy(node)
	}
	b.bindNodeReadOwner(node, id)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if b.filterEntityByDecay(v, node, DecayScoringTime()) {
		return nil, ErrNotFound
	}
	if loaded {
		atomic.AddInt64(&b.cacheMisses, 1)
	} else {
		atomic.AddInt64(&b.cacheHits, 1)
	}
	if currentBody {
		if loaded {
			b.markNodeBodyCurrent(id, node.runtime.embeddingRevision.physical, sourceTs, gen)
		} else if bodyVersion != 0 {
			b.bindNodeReadSource(node, id, bodyVersion)
		}
	}
	if loaded && (cacheMode == nodeReadCacheFull || cacheMode == nodeReadCacheQuery || cacheMode == nodeReadCacheSnapshot) {
		b.cacheFillNode(gen, node, cacheMode, sourceTs)
	}
	return node, nil
}

// bindNodeReadOwner preserves a read image's existing revision while binding
// an acknowledged body that did not need to read a physical item.
func (b *BadgerEngine) bindNodeReadOwner(node *Node, id NodeID) {
	if node.runtime == nil || node.runtime.embeddingOwner != b || node.runtime.embeddingOwnerID != id {
		state := node.runtimeState()
		state.embeddingOwner, state.embeddingOwnerID = b, id
		node.setRuntimeState(state)
	}
}

// GetNode retrieves a node by ID.
func (b *BadgerEngine) GetNode(ctx context.Context, id NodeID) (*Node, error) {
	return b.getNode(ctx, id, visibleRead)
}

// GetStoredNode returns the physical body through the same captured read view.
func (b *BadgerEngine) GetStoredNode(ctx context.Context, id NodeID) (*Node, error) {
	return b.getNode(ctx, id, storedRead)
}

func (b *BadgerEngine) getNode(ctx context.Context, id NodeID, v readVisibility) (*Node, error) {
	return b.getNodeSnapshotForRead(ctx, id, false, v)
}

func (b *BadgerEngine) getNodeSnapshot(ctx context.Context, id NodeID, force bool) (*Node, error) {
	return b.getNodeSnapshotForRead(ctx, id, force, visibleRead)
}

func (b *BadgerEngine) getNodeSnapshotForRead(ctx context.Context, id NodeID, force bool, v readVisibility) (*Node, error) {
	mode := nodeReadCacheFull
	if force {
		mode = nodeReadCacheSnapshot
	}
	return b.readFullNodeWithCopy(ctx, id, v, mode, copyNode)
}

func (b *BadgerEngine) readFullNodeWithCopy(ctx context.Context, id NodeID, v readVisibility, mode nodeReadCacheMode, hitCopy func(*Node) *Node) (*Node, error) {
	admission := nodeBodyCacheAdmit
	if mode == nodeReadCacheFull && ctx.Value(nodeCacheAdmissionKey{}) == nodeBodyCacheNoAdmit {
		mode, admission = nodeReadCacheFullNoAdmit, nodeBodyCacheNoAdmit
	}
	return b.getNodeByID(ctx, id, v, func(txn *badger.Txn, item *badger.Item) (*Node, error) {
		return b.readNodeItemInTxn(txn, item, id, nodeItemFullEmbeddings, admission, false, nil)
	}, hitCopy, mode)
}

// GetQueryNode implements QueryNodeReader with GetNode's reads (the
// write-behind overlay, the node cache, the stored body) and its embedding
// metadata, without reading separately stored chunk vectors. In-memory
// inline vectors belong to the returned caller-owned copy. The lightweight
// image is cached apart from the full image (queryNodeCache), so warming a
// full read cannot make later metadata reads copy separately stored chunks;
// full reads never take the lightweight entry and still return all vectors.
func (b *BadgerEngine) GetQueryNode(ctx context.Context, id NodeID) (*Node, error) {
	return b.readNodeMetadata(ctx, id, visibleRead, nodeItemQueryMetadata)
}

// readNodeMetadata binds hydration, copy ownership and cache publication together.
// Query metadata keeps its own cache and caller-owned view; body-only reads
// strip vectors from overlay/cache hits and never publish partial bodies.
func (b *BadgerEngine) readNodeMetadata(ctx context.Context, id NodeID, v readVisibility, hydration nodeItemHydration) (*Node, error) {
	copyImage, cache := copyNode, nodeReadCacheQuery
	if hydration == nodeItemBodyOnly {
		copyImage, cache = func(node *Node) *Node { return copyNodeForStrippedRead(node, nil) }, nodeReadCacheProjection
	}
	return b.getNodeByID(ctx, id, v, func(txn *badger.Txn, item *badger.Item) (*Node, error) {
		return b.readNodeItemInTxn(txn, item, id, hydration, nodeBodyCacheAdmit, false, nil)
	}, copyImage, cache)
}

// RelationshipEndpointVisible implements RelationshipEndpointChecker with the
// lookups GetNode starts with: the node caches, else whether the node's record
// key exists, without reading or decoding the record. It doesn't answer while
// decay filtering can hide a node at read time, or when the lookup fails.
func (b *BadgerEngine) RelationshipEndpointVisible(id NodeID) (visible, answered bool) {
	// This context-free owner has no request cancellation; its read capture
	// shares the synchronous operation's lifetime.

	if err := b.pendingNamespaceConflict(namespaceForNodeID(id)); err != nil {
		return false, false
	}

	if id == "" || b.visibilityFiltered() || b.ensureOpen(false) != nil {
		return false, false
	}
	if b.writeBehind != nil {
		var state bufferedEntityState
		err := b.withReadView(context.Background(), func(w *WriteBehindBuffer) {
			state = w.entityStateLocked(bufferedNodeEntity, string(id), bufferedReadVisibility{engine: b, visibility: storedRead})
		}, func(txn *badger.Txn) error {
			if state.found {
				if state.deleted {
					return ErrNotFound
				}
				return nil
			}
			_, err := txn.Get(nodeKey(id))
			return err
		})
		if err == ErrNotFound || err == badger.ErrKeyNotFound {
			return false, true
		}
		return err == nil, err == nil
	}
	b.nodeCacheMu.RLock()
	_, cached := b.nodeCache[id]
	if !cached {
		// GetQueryNode's entries are invalidated with nodeCache's.
		_, cached = b.queryNodeCache[id]
	}
	b.nodeCacheMu.RUnlock()
	if cached {
		return true, true
	}
	err := b.withView(func(txn *badger.Txn) error {
		_, err := txn.Get(nodeKey(id))
		return err
	})
	if err == badger.ErrKeyNotFound {
		return false, true
	}
	return err == nil, err == nil
}

// GetNodeProjected retrieves a node while decoding only the requested user
// properties. Metadata fields such as ID, labels, timestamps, and embedding
// metadata are still decoded from the node body. A nil properties slice falls
// back to the full GetNode path; an empty non-nil slice returns no user
// properties.
func (b *BadgerEngine) GetNodeProjected(ctx context.Context, id NodeID, properties []string) (*Node, error) {
	return b.getNodeProjected(ctx, id, properties, visibleRead)
}

func (b *BadgerEngine) getNodeProjected(ctx context.Context, id NodeID, properties []string, v readVisibility) (*Node, error) {
	if properties == nil {
		return b.getNode(ctx, id, v)
	}
	if v == visibleRead && b.decayEnabled && b.visibilityFiltered() {
		node, err := b.readNodeMetadata(ctx, id, v, nodeItemQueryMetadata)
		return projectCachedNodeForRead(node, properties, true), err
	}
	include := propertyProjectionSet(properties)
	return b.getNodeByID(ctx, id, v, func(txn *badger.Txn, item *badger.Item) (*Node, error) {
		return b.readProjectedNodeItemInTxn(txn, item, id, properties, include, nodeBodyDetached)
	}, func(node *Node) *Node { return projectCachedNodeForRead(node, properties, true) }, nodeReadCacheProjection, properties)
}

// GetNodeWithoutEmbeddings retrieves a node without following separately
// stored embedding vectors. User properties and node metadata are preserved.
// The decoded node is not cached, so an embedding-free read can never poison
// the cache for later full reads.
func (b *BadgerEngine) GetNodeWithoutEmbeddings(ctx context.Context, id NodeID) (*Node, error) {
	return b.readNodeMetadata(ctx, id, visibleRead, nodeItemBodyOnly)
}

// UpdateNode updates an existing node or creates it if it doesn't exist (upsert).
func (b *BadgerEngine) UpdateNode(ctx context.Context, updateRequest NodeUpdateRequest) error {
	node := updateRequest.After
	if node != nil {
		if handled, err := b.inMutationTransaction(ctx, string(node.ID), updateRequest.Before != nil || updateRequest.Policy == StoredNodeImages, func(tx *BadgerTransaction) error {
			return ApplyNodeUpdate(ctx, tx, updateRequest)
		}); handled {
			return err
		}
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurPut)
	var entityID string
	if node != nil {
		entityID = string(node.ID)
	}
	write, releaseWrite, barrierErr := b.beginEntityWrite(ctx, entityID, false, nil)
	if barrierErr != nil {
		return barrierErr
	}
	notification := b.queueCommitOperations(nil, nil, notificationAtCommit)
	defer func() { releaseWrite(); b.completeCommitNotification(notification) }()
	if node == nil {
		return ErrInvalidData
	}
	if node.ID == "" {
		return ErrInvalidID
	}
	// Enforce namespace prefix at storage layer - all node IDs must be prefixed
	if !strings.Contains(string(node.ID), ":") {
		return localizedError(localization.StorageClientNodeIDNamespaceUnprefixed(string(node.ID)), nil)
	}

	if err := b.ensureOpen(false); err != nil {
		return err
	}

	dbName, _, ok := ParseDatabasePrefix(string(node.ID))
	if !ok {
		return localizedError(localization.StorageClientNodeIDNamespaceRequired(string(node.ID)), nil)
	}
	schema := b.GetSchemaForNamespace(dbName)

	// The constraint keys' commit locks cover the check, the write and the
	// publication to the constraint cache, as for a transaction's commit.
	releaseUniqueLocks, lockErr := lockEngineWriteKeys(write.ctx, schema, node, write.owner)
	if lockErr != nil {
		return lockErr
	}
	defer releaseUniqueLocks()

	// Track if this is an insert (new node) or update (existing node)
	wasInsert := false
	var existingNode *Node

	var persistSeparateEmbeddings bool
	var embeddingsToPersist [][]float32
	var written []byte
	var image *Node
	// Ordered after the write-behind commits acknowledged before it
	// (orderAfterBufferedCommits), so their replay cannot undo it.
	var order orderHold
	if b.writeBehind != nil {
		_, orderErr := b.orderAfterBufferedCommits(write.ctx, &order, writtenEntities{nodes: []NodeID{node.ID}, labelWrites: []nodeLabelWrite{{id: node.ID, labels: node.Labels}}})
		if orderErr != nil {
			return orderErr
		}
		defer order.release()
	}
	// Capture before physical assembly can acquire the commit gate.
	constraints, preparationErr := capturePublicationConstraintView(write.ctx, schema)
	if preparationErr != nil {
		return preparationErr
	}
	var publicationFrame commitFrame
	publish := func(images *commitCacheImages) {
		b.publishCommitOperations(publicationFrame, true, true, images)
	}
	keys := func(preparationContext context.Context) ([]any, error) {
		operations := []Operation{{Type: OpUpdateNode, Node: image, OldNode: existingNode, nodeAnchorEligible: true}}
		if wasInsert {
			operations[0].Type = OpCreateNode
		}
		// The frame publication reads is prepared here, once the commit's final
		// operations exist.
		frame, err := prepareCommitFrame(preparationContext, operations)
		if err != nil {
			return nil, err
		}
		publicationFrame = frame
		capturePublicationOperations(notification, operations)
		return appendNodePublicationKeys(preparationContext, nil, &constraints, node.ID, existingNode, image, wasInsert)
	}
	err := b.withPublishingUpdate(write.ctx, func(txn *badger.Txn) error {
		version, err := b.allocateMVCCVersion(ctx, txn, namespaceForNodeID(node.ID), time.Now())
		if err != nil {
			return err
		}
		key := nodeKey(node.ID)

		// Get existing node for label index updates (if exists)
		item, err := txn.Get(key)
		if err == badger.ErrKeyNotFound {
			// Node doesn't exist - do an insert (upsert behavior)
			wasInsert = true
			if err := b.validateNodeConstraintsInTxn(write.ctx, txn, node, schema, dbName, node.ID); err != nil {
				return err
			}
			data, embeddingsSeparate, err := b.encodeNodeInTxn(txn, dbName, node)
			if err != nil {
				return localizedError(localization.StorageClientNodeEncodeFailed(err), err)
			}
			if err := txn.Set(key, data); err != nil {
				return err
			}
			written = data
			if image, err = b.writtenNodeImage(written, node); err != nil {
				return err
			}

			// Persist separate embeddings in bounded txns after this txn commits.
			if embeddingsSeparate {
				persistSeparateEmbeddings = true
				embeddingsToPersist = node.ChunkEmbeddings
			}
			// Create label indexes
			for _, label := range node.Labels {
				lblKey, err := b.labelIndexKeyString(txn, label, node.ID)
				if err != nil {
					return err
				}
				if err := txn.Set(lblKey, []byte{}); err != nil {
					return err
				}
			}
			if err := b.adjustNodeLabelCountsInTxn(txn, dbName, nil, node.Labels); err != nil {
				return err
			}
			// Add to pending embeddings index if needed (same as CreateNode)
			if b.shouldIndexPendingEmbed(node) {
				if err := b.setPendingEmbeddingInTxn(txn, node.ID); err != nil {
					return err
				}
			}
			// Insert-branch of upsert: primary key IS the current head body.
			return b.writeNodeMVCCHeadInTxn(txn, node.ID, version, false)
		}
		if err != nil {
			return err
		}

		// Node exists - update it.
		if err := item.Value(func(val []byte) error {
			var decodeErr error
			existingNode, decodeErr = b.decodeNodeWithEmbeddings(txn, val, node.ID)
			return decodeErr
		}); err != nil {
			return err
		}

		if node.CreatedAt.IsZero() {
			node.CreatedAt = existingNode.CreatedAt
		}
		if node.UpdatedAt.IsZero() {
			node.UpdatedAt = time.Now()
		}
		node = carryStoredNamedEmbeddings(node, existingNode, updateRequest.PreserveStoredNamedEmbeddings)
		// The body write is authoritative: nil embeddings clear them and new
		// ones replace them; ones carried over unchanged are dropped when the
		// embedding source changed, and the sidecar cleanup below removes
		// them from storage too (#963).
		keptManagedEmbeddings := dropStaleCarriedEmbeddings(b, existingNode, node)

		if err := b.validateNodeConstraintsInTxn(write.ctx, txn, node, schema, dbName, node.ID); err != nil {
			return err
		}

		// Validate policy constraints on label changes.
		if err := b.validatePolicyOnNodeLabelChangeInTxn(write.ctx, txn, node, existingNode, schema, dbName); err != nil {
			return err
		}

		// Remove old label indexes (lookup-only; numID must have existed)
		for _, label := range existingNode.Labels {
			oldLblKey := b.labelIndexKeyStringLookup(label, node.ID)
			if oldLblKey == nil {
				continue
			}
			if err := txn.Delete(oldLblKey); err != nil {
				return err
			}
		}

		// Archive the previous head body into a version record BEFORE we
		// overwrite the primary key so snapshot reads at the old version can
		// still resolve it. node is the state written at version.
		if err := b.archiveNodeOnUpdateInTxn(txn, node.ID, node, version); err != nil {
			return err
		}

		// Serialize and store updated node (may store embeddings separately if too large)
		data, embeddingsSeparate, err := b.encodeNodeInTxn(txn, dbName, node)
		if err != nil {
			return localizedError(localization.StorageClientNodeEncodeFailed(err), err)
		}

		if err := txn.Set(key, data); err != nil {
			return err
		}
		written = data

		// If embeddings are stored separately, write them after commit in bounded txns.
		if embeddingsSeparate {
			persistSeparateEmbeddings = true
			if keptManagedEmbeddings {
				// Reuse only the sidecar that supplied this exact stored
				// image. Presence alone cannot prove freshness or metadata.
				meta, fresh, err := b.freshEmbeddingSidecarMeta(embeddingRecordReader{txn: txn}, existingNode, node.ID)
				if err != nil {
					return err
				}
				persistSeparateEmbeddings = !fresh || !sameStoredValue(meta, node.EmbedMeta)
			}
			embeddingsToPersist = node.ChunkEmbeddings
		} else {
			// Node fits inline - clean up any old separately stored embeddings
			if err := visitEmbeddingKeys(txn, node.ID, txn.Delete); err != nil {
				return localizedError(localization.StorageClientNodeEmbeddingChunkDeleteFailed(err), err)
			}
		}

		// Create new label indexes
		for _, label := range node.Labels {
			lblKey, err := b.labelIndexKeyString(txn, label, node.ID)
			if err != nil {
				return err
			}
			if err := txn.Set(lblKey, []byte{}); err != nil {
				return err
			}
		}
		if err := b.adjustNodeLabelCountsInTxn(txn, dbName, existingNode.Labels, node.Labels); err != nil {
			return err
		}
		// Positional (label, type) counters follow the node's relabel: its
		// incident edges move between label buckets (issue #638).
		added, removed := nodeLabelChangeDeltas(existingNode.Labels, node.Labels)
		if err := b.adjustEdgeTypeLabelCountsForNodeLabelChangeInTxn(txn, &write.positional, dbName, string(node.ID), added, removed); err != nil {
			return err
		}
		if err := putIndexEntryCatalogInTxn(txn, string(node.ID), &IndexEntryCatalog{
			TargetID:    string(node.ID),
			TargetScope: "NODE",
			IndexKeys:   b.collectNodeIndexKeys(node.ID, node.Labels),
		}); err != nil {
			return err
		}

		// Manage pending embeddings index atomically
		if len(node.ChunkEmbeddings) > 0 && len(node.ChunkEmbeddings[0]) > 0 {
			// Node has embedding - remove from pending index
			txn.Delete(pendingEmbedKey(node.ID))
		} else if b.shouldIndexPendingEmbed(node) {
			// Node needs embedding - ensure it's in pending index
			b.setPendingEmbeddingInTxn(txn, node.ID)
		} else {
			// Never embed system database nodes.
			txn.Delete(pendingEmbedKey(node.ID))
		}

		if err := b.applyTemporalIndexesForNodeChangeInTxn(write.ctx, txn, dbName, schema, existingNode, node); err != nil {
			return err
		}
		// Label changes may rebind the node to a different decay profile (or
		// none at all). The body we just wrote carries node.VisibilitySuppressed
		// from the caller; if labels changed we must rescore against the new
		// label set and rewrite the body so the persisted flag reflects the
		// rebind. Without this, a node previously suppressed under one binding
		// stays suppressed forever after rotating to an unbound label.
		if !labelsEqual(node.Labels, existingNode.Labels) {
			mutation, err := b.evaluateSuppressionInTxn(txn, suppressionEvaluation{staged: true, node: node})
			if err != nil {
				return err
			}
			if mutation.written != nil {
				written = mutation.written
			}
		}
		if image, err = b.writtenNodeImage(written, node); err != nil {
			return err
		}
		// Primary key now holds the new head body; archive of old body
		// into mvccNodeVersionKey(oldHead.Version) happened above.
		return b.writeNodeMVCCHeadInTxn(txn, node.ID, version, false)
	}, publish, keys, notification, &publicationFrame.ops, func(cw *commitWriter) error {
		if persistSeparateEmbeddings {
			if err := cw.replaceEmbeddingRange(node.ID, embeddingsToPersist, nil); err != nil {
				return err
			}
		}
		return write.stagePublication(cw)
	})

	return err
}

// DeleteNode removes a node and all its edges.
func (b *BadgerEngine) DeleteNode(ctx context.Context, id NodeID) error {
	if handled, err := b.inMutationTransaction(ctx, string(id), false, func(tx *BadgerTransaction) error {
		return tx.DeleteGraphNode(ctx, id, CascadeEdges)
	}); handled {
		return err
	}
	start := time.Now()
	defer b.observeStorageOp(start, b.opDurDelete)
	write, releaseWrite, barrierErr := b.beginEntityWrite(ctx, string(id), false, nil, entityWritePlan{read: func() (writtenEntities, error) { return b.nativeDeletionFootprint(ctx, string(id), false) }})
	if barrierErr != nil {
		return barrierErr
	}
	notification := b.queueCommitOperations(nil, nil, notificationAtCommit)
	defer func() { releaseWrite(); b.completeCommitNotification(notification) }()
	if id == "" {
		return ErrInvalidID
	}

	if err := b.ensureOpen(false); err != nil {
		return err
	}

	var result nodeDeletionResult

	err := b.validateNativeDeletionFootprint(write, string(id), false)
	if err != nil {
		return err
	}

	// Ordered after the write-behind commits acknowledged before it
	// (orderAfterBufferedCommits), so their replay cannot undo it.
	var order orderHold
	if b.writeBehind != nil {
		if err := b.orderCovering(write.ctx, &order, writtenEntities{deletedNodes: []NodeID{id}}, b.cascadeEndpoints(id)); err != nil {
			return err
		}
		defer order.release()
	}
	var publicationFrame commitFrame
	schema := b.schemaForNodeID(id)
	// Capture before physical assembly can acquire the commit gate.
	constraints, preparationErr := capturePublicationConstraintView(write.ctx, schema)
	if preparationErr != nil {
		return preparationErr
	}
	publish := func(images *commitCacheImages) {
		b.publishCommitOperations(publicationFrame, true, true, images)
	}
	keys := func(preparationContext context.Context) ([]any, error) {
		operations := []Operation{result.operation(id)}
		// The frame publication reads is prepared here, once the commit's final
		// operations exist.
		frame, err := prepareCommitFrame(preparationContext, operations)
		if err != nil {
			return nil, err
		}
		publicationFrame = frame
		capturePublicationOperations(notification, operations)
		return appendOperationPublicationKeys(preparationContext, nil, &constraints, operations)
	}

	err = b.withPublishingUpdate(write.ctx, func(txn *badger.Txn) error {
		var err error
		result, err = b.executeNodeDeletion(write.ctx, txn, id, nil)
		write.positional = result.positional
		return err
	}, publish, keys, notification, &publicationFrame.ops, write.stagePublication)

	return err
}

// removeNodeRecordKeys is the durable node-record deletion owner for direct
// and staged writers. Cascades and history use their existing snapshot owners;
// numeric IDs stay until pruning because tombstones and heads still use them.
func (b *BadgerEngine) removeNodeRecordKeys(w kvWriter, node *Node) error {
	for _, label := range node.Labels {
		if key := b.labelIndexKeyStringLookup(label, node.ID); key != nil {
			if err := w.Delete(key); err != nil {
				return err
			}
		}
	}
	if err := w.Delete(pendingEmbedKey(node.ID)); err != nil {
		return err
	}
	return w.Delete(nodeKey(node.ID))
}

// ============================================================================

// lockEngineWriteKeys takes node's constraint key locks for a direct engine
// write, under an owner of its own (a variable so tests can make it fail).
var lockEngineWriteKeys = func(ctx context.Context, schema *SchemaManager, node *Node, owner string) (func(), error) {
	keys, err := schema.appendConstraintValueKeys(ctx, nil, []nodeValueImage{{node: node}}, nil)
	if err != nil {
		return nil, err
	}
	return schema.acquireUniqueConstraintCommitLocks(ctx, owner, keys)
}
