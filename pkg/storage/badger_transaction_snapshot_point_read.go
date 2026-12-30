package storage

import (
	"context"
	"errors"

	"github.com/dgraph-io/badger/v4"
)

// readCommittedNodeAtSnapshotLocked answers one committed node read at the
// transaction's read version.
//
// A transaction that holds an actually pinned physical snapshot owns the
// version-qualified body of every node that snapshot contains, so it reads the
// body from that snapshot through the existing body owner (readNodeItemInTxn)
// instead of resolving the node's logical MVCC head again per node. This is
// the same physical cut the pinned label scan
// (streamNodesByLabelFromPhysicalSnapshotAfterRead) already reads its
// candidates from, and it holds for point reads because:
//
//   - the physical snapshot is pinned before the namespace boundary that
//     produced readTS, so nothing the snapshot holds is newer than that
//     boundary (TestTransactionSnapshotPhysicalStateDoesNotAdvancePastLogicalBoundary);
//   - a commit writes a node's body, its history record and its head in one
//     Badger commit, so a snapshot never holds a live body next to a tombstone,
//     nor a body whose head resolves to a different version;
//   - the transaction's own lifetime snapshot-reader registration already
//     protects readTS — the very version this route reads — against a prune
//     floor for as long as the snapshot is readable, so no head-floor decision
//     can differ between the two owners and no history record this read never
//     touches can disappear underneath it.
//
// Every other read keeps the logical owner: write-behind (whose heads are
// backdated to their acknowledgement), a transaction without a pinned snapshot
// (legacy/manual construction, or a read version of zero), and a read version
// that is not this namespace's begin-time boundary — a late pin binds to
// sequence zero on purpose so that namespace's commits stay post-begin, and a
// read version rewound or replaced behind the boundary is not the snapshot's
// own version.
func (tx *BadgerTransaction) readCommittedNodeAtSnapshotLocked(ctx context.Context, nodeID NodeID, vectors bool, v readVisibility) (*Node, error) {
	if tx.readsPinnedSnapshotBodyLocked() {
		return tx.readPinnedSnapshotNodeLocked(ctx, nodeID, vectors, v, nil)
	}
	return readEntityAtWithView(ctx, tx.engine, nodeID, tx.readTS, mvccEntityRead{vectors: vectors, visibility: v}, tx.withSnapshotViewLocked, (*BadgerEngine).getNodeAtInTxn)
}

// readsPinnedSnapshotBodyLocked reports whether the transaction's pinned
// physical snapshot is the authoritative owner of every committed node body it
// holds, as readCommittedNodeAtSnapshotLocked documents. Caller must hold
// tx.mu.
func (tx *BadgerTransaction) readsPinnedSnapshotBodyLocked() bool {
	if tx.engine == nil || tx.readsLiveWriteBehindLocked() || tx.snapshotTx == nil || tx.namespace == "" {
		return false
	}
	// The namespace's begin-time boundary is what bound readTS at pin time
	// (refreshReadVersionForNamespaceLocked). Only while readTS still is that
	// boundary does the snapshot own the read: a namespace the boundary did
	// not contain, a zero read version and a version rewound or replaced
	// behind it all keep the logical owner.
	boundary, pinned := tx.beginSnapshot[tx.namespace]
	if !pinned || tx.readTS.IsZero() {
		return false
	}
	return boundary.Compare(tx.readTS) == 0
}

// readPinnedSnapshotNodeLocked reads one node body from the transaction's
// pinned physical snapshot: the body this read's version resolves to, with the
// same hydration the logical owner applies (full embeddings for a caller that
// asked for vectors, settled query metadata otherwise), the same decay
// visibility decision, and the same body-cache and read-source provenance the
// engine's point and scan reads share. Caller must hold tx.mu and
// readsPinnedSnapshotBodyLocked must hold. A non-nil property selection
// uses the projected body owner through the same pinned transaction.
//
// The snapshot this read runs on is also what its embedding hydration is
// asked about: a snapshot whose whole embedding range holds no record has no
// separately stored embedding state for any node it contains, so the read
// passes that absence proof to the body owner instead of making one missing
// sidecar and chunk lookup per node (snapshotEmbeddingAbsence.recordsAbsent on
// the transaction's own record). The proof belongs to this snapshot's read
// version and only ever claims absence for it, so a node whose vectors this
// transaction staged itself is unaffected: the pending overlay answers that
// read before this route runs.
func (tx *BadgerTransaction) readPinnedSnapshotNodeLocked(ctx context.Context, nodeID NodeID, vectors bool, v readVisibility, properties []string) (*Node, error) {
	hydration := nodeItemQueryMetadata
	var reader *embeddingRecordReader
	if vectors {
		hydration = nodeItemFullEmbeddings
		// A write target's chunks may be read again by its commit's
		// stored-entity captures, which decode through the same memo
		// (embeddingChunkDecodes).
		if tx.readingWriteTarget {
			reader = &embeddingRecordReader{decodes: &tx.chunkDecodes, chunkMode: retainPredecessorChunk}
		}
	}
	include := propertyProjectionSet(properties)
	var node *Node
	err := tx.withSnapshotViewLocked(func(snapshot *badger.Txn) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if properties != nil {
			item, err := tx.readBodyItemLocked(snapshot, nodeKey(nodeID))
			if err != nil {
				return err
			}
			node, err = tx.engine.readProjectedNodeItemInTxn(snapshot, item, nodeID, properties, include, nodeBodyDetached)
			if err == nil && (node == nil || tx.engine.filterEntityByDecay(v, node, DecayScoringTime())) {
				return ErrNotFound
			}
			return err
		}
		embeddingRecordsAbsent, probeErr := tx.embeddingAbsence.recordsAbsent(ctx, snapshot)
		if probeErr != nil {
			return probeErr
		}
		var decoded *Node
		if embeddingRecordsAbsent {
			decoded = tx.engine.pinnedBodyAtCut(nodeID, snapshot.ReadTs(), reader != nil)
		}
		if decoded == nil {
			item, getErr := tx.readBodyItemLocked(snapshot, nodeKey(nodeID))
			if getErr != nil {
				return getErr
			}
			var readErr error
			decoded, readErr = tx.engine.readNodeItemInTxn(snapshot, item, nodeID, hydration, nodeBodyCacheSecondChance, embeddingRecordsAbsent, reader)
			if readErr != nil {
				return readErr
			}
		}
		// The logical owner hides an image at read time; this route answers
		// the same question at the same point so both owners return the same
		// value/error pair and the read exit keeps its own completion.
		if tx.engine.filterEntityByDecay(v, decoded, DecayScoringTime()) {
			return ErrNotFound
		}
		node = decoded
		return nil
	})
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	return node, nil
}

// readBodyItemLocked preserves the supplied transaction's snapshot and read
// set. The returned item expires at the next call. Oversized reads should not
// hold scratch for the rest of a long-lived transaction.
func (tx *BadgerTransaction) readBodyItemLocked(view *badger.Txn, key []byte) (*badger.Item, error) {
	if tx.bodyReader == nil {
		tx.bodyReader = new(badger.PointReader)
	}
	item, err := tx.bodyReader.Get(view, key)
	if err != nil || item.ValueSize() > 1<<20 {
		tx.bodyReader = nil
	}
	return item, err
}
