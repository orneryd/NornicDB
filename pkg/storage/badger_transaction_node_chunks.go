package storage

import (
	"context"
	"strings"
	"time"
)

// UpdateGraphNode stages a node using the supplied image interpretation.
// ClientNodeEdits reconciles managed embeddings; StoredNodeImages installs a
// complete authoritative image. Policies may differ between operations in one frame.
func (tx *BadgerTransaction) UpdateGraphNode(ctx context.Context, request NodeUpdateRequest) error {
	return tx.updateGraphNode(ctx, request, false)
}

// UpdateGraphNodeInScope stages a private copy of a query mutation under
// a physical prefix, e.g. "tenant:". The caller keeps its unqualified node.
// Empty scope preserves the direct UpdateGraphNode contract.
func (tx *BadgerTransaction) UpdateGraphNodeInScope(ctx context.Context, scope string, request NodeUpdateRequest) error {
	if scope == "" || request.After == nil {
		return tx.UpdateGraphNode(ctx, request)
	}
	input := copyNode(request.After)
	input.ID = NodeID(qualifyEntityID(scope, string(input.ID)))
	request.After = input
	return tx.updateGraphNode(ctx, request, true)
}

// bufferNodeChunksLocked is the staging owner shared by native creates and
// updates whenever the destination codec chooses separate chunk storage.
func (tx *BadgerTransaction) bufferNodeChunksLocked(node *Node) error {
	for i, embedding := range node.ChunkEmbeddings {
		writes, err := buildEmbeddingChunkWriteKVs(node.ID, i, embedding)
		if err != nil {
			return err
		}
		for _, write := range writes {
			tx.bufferSet(write.key, write.val)
		}
	}
	return nil
}

// clearNodeEmbeddingRangeLocked replaces both the stored range and any writes
// staged earlier in this transaction. The existing scan includes manifests,
// metadata and chunk shards; no post-commit repair is needed.
func (tx *BadgerTransaction) clearNodeEmbeddingRangeLocked(ctx context.Context, id NodeID) error {
	if err := tx.scanCommittedEmbeddingKeysLocked(ctx, id, func(key []byte) error { tx.bufferDelete(key); return nil }); err != nil {
		return err
	}
	tx.clearPendingNodeEmbeddingRangeLocked(id)
	return nil
}

func (tx *BadgerTransaction) clearPendingNodeEmbeddingRangeLocked(id NodeID) {
	// Chunk/sidecar writes accompany the staged node image. Without such an
	// image there is no pending embedding range; scanning every other staged
	// key for each ordinary delete would make a batch quadratic.
	pending := tx.pendingNodes[id]
	if pending == nil || (len(pending.ChunkEmbeddings) == 0 && pending.EmbedMeta == nil && !pending.RuntimeMetadata().EmbeddingsStoredSeparately) {
		return
	}
	prefix := string(embeddingPrefix(id))
	for key := range tx.pendingWrites {
		if strings.HasPrefix(key, prefix) {
			tx.bufferDelete([]byte(key))
		}
	}
}

// reconcileManagedEmbeddingsLocked keeps or invalidates node's managed
// embeddings across an update from oldNode, and returns the node to encode as
// the stored body (#963):
//   - an update that leaves the embedding source unchanged (every property
//     and label the embedding text policy feeds, sameEmbeddingSource) keeps
//     oldNode's embeddings on node, so readers, the node cache and the search
//     index keep its vectors. When they live in the embedding sidecar, the
//     sidecar stays their source while the body has a freshness stamp;
//   - an update that changes the source invalidates them: node loses them,
//     and the sidecar is deleted with the update, so the embed worker finds
//     the node unembedded and embeds the new text.
//
// Embeddings the caller set on node itself (different vectors) are kept as
// written. The second result requests replacement of the embedding range,
// and the third reports whether we carried the exact predecessor vectors.
func (tx *BadgerTransaction) reconcileManagedEmbeddingsLocked(ctx context.Context, oldNode, node *Node, privateInput bool) (_ *Node, replaceEmbeddingRange, carriedVectors bool, _ error) {
	if len(oldNode.ChunkEmbeddings) == 0 && oldNode.EmbedMeta == nil {
		// Embeddings this transaction already invalidated, carried back by a
		// copy of the node read before (REMOVE n:Embedded, n.text SET n.x =
		// 1 writes the row's node twice), stay invalidated.
		if dropped, invalidated := tx.droppedEmbeddings[node.ID]; invalidated && carriesDroppedEmbeddings(node, dropped) {
			node.ChunkEmbeddings = nil
			node.EmbedMeta = nil
		}
		return node, false, false, nil
	}
	if len(node.ChunkEmbeddings) > 0 && !sameChunkEmbeddings(node.ChunkEmbeddings, oldNode.ChunkEmbeddings) {
		return node, true, false, nil
	}
	meta, sidecar, err := tx.retainedSidecarMetadataLocked(oldNode)
	if err != nil {
		return nil, false, false, err
	}
	if canCarryManagedEmbeddings(tx.engine, oldNode, node) {
		// Explicit updates preserve zero timestamps. A stamped sidecar cannot
		// prove freshness against such a body after reopen. Move these verified
		// embeddings into the body-owned layout instead of weakening validation.
		if sidecar && node.UpdatedAt.IsZero() {
			replaceEmbeddingRange = true
			sidecar = false
		}
		// A private query image never escapes to the caller. The sidecar
		// and oversized body codecs omit these vectors, so neither can
		// expose the predecessor to a registered encoder. Direct inputs
		// and inline bodies still require an independently mutable copy.
		if privateInput && (sidecar || chunkEmbeddingsExceedInlineBudget(oldNode.ChunkEmbeddings)) {
			node.ChunkEmbeddings = oldNode.ChunkEmbeddings
		} else {
			node.ChunkEmbeddings = copyChunkVectors(oldNode.ChunkEmbeddings)
		}
		node.EmbedMeta = nil
		if oldNode.EmbedMeta != nil {
			node.EmbedMeta = ownedEntries(nil, oldNode.EmbedMeta)
		}
		if !sidecar {
			return node, replaceEmbeddingRange, true, nil
		}
		// An unrelated user mutation advances the body version without
		// changing the embedded source. Publish the retained sidecar's new
		// freshness stamp atomically with that body, including repeated writes.
		if !oldNode.UpdatedAt.Equal(node.UpdatedAt) {
			meta[embeddingContentUpdatedAtKey] = node.UpdatedAt.UTC().Format(time.RFC3339Nano)
			data, err := encodeValue(meta)
			if err != nil {
				return nil, false, false, err
			}
			tx.bufferSet(embeddingMetaKey(node.ID), data)
		}
		body := *node
		body.ChunkEmbeddings = nil
		body.EmbedMeta = nil
		return &body, false, true, nil
	}
	if tx.droppedEmbeddings == nil {
		tx.droppedEmbeddings = make(map[NodeID]*Node)
	}
	tx.droppedEmbeddings[node.ID] = &Node{ChunkEmbeddings: oldNode.ChunkEmbeddings, EmbedMeta: oldNode.EmbedMeta}
	node.ChunkEmbeddings = nil
	node.EmbedMeta = nil
	if err := tx.scanCommittedEmbeddingKeysLocked(ctx, node.ID, func(key []byte) error {
		tx.bufferDelete(key)
		return nil
	}); err != nil {
		return nil, false, false, err
	}
	return node, false, false, nil
}

// carriesDroppedEmbeddings reports whether node carries the embeddings an
// earlier update invalidated: their vectors (or none, with their metadata),
// rather than new vectors its caller set.
func carriesDroppedEmbeddings(node, dropped *Node) bool {
	if len(node.ChunkEmbeddings) == 0 {
		return node.EmbedMeta != nil
	}
	return sameChunkEmbeddings(node.ChunkEmbeddings, dropped.ChunkEmbeddings)
}

// stagedChunkRecordsUntouched checks the write set once for a capture with
// pinned vectors. Metadata updates are permitted: the after-image
// still validates its own metadata against its stored body before loading chunks.
func (tx *BadgerTransaction) stagedChunkRecordsUntouched() bool {
	for key := range tx.pendingDeletes {
		if len(key) > 0 && key[0] == prefixEmbedding {
			return false
		}
	}
	for key := range tx.pendingWrites {
		if len(key) > 0 && key[0] == prefixEmbedding {
			if _, meta := embeddingMetaFromKey([]byte(key)); !meta {
				return false
			}
		}
	}
	return true
}
