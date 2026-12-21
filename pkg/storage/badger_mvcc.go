package storage

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/orneryd/nornicdb/pkg/util"
	"github.com/vmihailenco/msgpack/v5"
)

type mvccNodeRecord struct {
	Node       *Node
	Tombstoned bool
	// undo is set, and Node nil, for an undo record (badger_mvcc_undo.go)
	// until the loaders resolve it.
	undo *mvccNodeUndo
}

type mvccEdgeRecord struct {
	Edge       *Edge
	Tombstoned bool
	// undo is the relationship analogue of mvccNodeRecord.undo.
	undo *mvccEdgeUndo
}

type mvccAdjacencyRecord struct {
	Tombstoned bool
}

func encodeMVCCNodeRecord(node *Node, tombstoned bool) ([]byte, error) {
	return msgpack.Marshal(mvccNodeRecord{Node: mvccSnapshotNode(node), Tombstoned: tombstoned})
}

func decodeMVCCNodeRecord(data []byte) (mvccNodeRecord, error) {
	if isMVCCUndoRecord(data) {
		undo, err := decodeMVCCNodeUndo(data)
		return mvccNodeRecord{undo: undo}, err
	}
	var record mvccNodeRecord
	if err := util.DecodeMsgpackBytes(data, &record); err != nil {
		return mvccNodeRecord{}, err
	}
	return record, nil
}

func encodeMVCCEdgeRecord(edge *Edge, tombstoned bool) ([]byte, error) {
	return msgpack.Marshal(mvccEdgeRecord{Edge: copyEdge(edge), Tombstoned: tombstoned})
}

func mvccSnapshotNode(node *Node) *Node {
	if node == nil {
		return nil
	}
	// The historical record drops vector payloads, so detach only the fields
	// that it retains. A full copy transiently duplicates every chunk vector.
	snapshot := copyNodeWithoutEmbeddings(node)
	// Historical MVCC records keep logical graph state but do not inline large
	// embedding payloads. The materialized current row continues to store full
	// embeddings using the existing separate-chunk path.
	snapshot.ChunkEmbeddings = nil
	snapshot.NamedEmbeddings = nil
	{
		metadata := snapshot.RuntimeMetadata()
		metadata.EmbeddingsStoredSeparately = false
		snapshot.SetRuntimeMetadata(metadata)
	}
	return snapshot
}

func decodeMVCCEdgeRecord(data []byte) (mvccEdgeRecord, error) {
	if isMVCCUndoRecord(data) {
		undo, err := decodeMVCCEdgeUndo(data)
		return mvccEdgeRecord{undo: undo}, err
	}
	var record mvccEdgeRecord
	if err := util.DecodeMsgpackBytes(data, &record); err != nil {
		return mvccEdgeRecord{}, err
	}
	return record, nil
}

func encodeMVCCAdjacencyRecord(tombstoned bool) []byte {
	if tombstoned {
		return []byte{1}
	}
	return []byte{0}
}

func decodeMVCCAdjacencyRecord(data []byte) (mvccAdjacencyRecord, error) {
	if len(data) != 1 {
		return mvccAdjacencyRecord{}, fmt.Errorf("invalid mvcc adjacency record length: %d", len(data))
	}
	return mvccAdjacencyRecord{Tombstoned: data[0] != 0}, nil
}

// MVCCHead is written once per entity, updated on every commit, and
// consulted on every read. Encoded as a compact binary blob to minimize
// on-disk footprint and allocation pressure:
//
//	[0]        : version byte (currently 1 for compact binary)
//	[1]        : flags (bit 0 = tombstoned, bit 1 = floor != version)
//	[2..9]     : Version.CommitTimestamp nanos (big-endian int64 UTC)
//	[10..17]   : Version.CommitSequence (big-endian uint64)
//	[18..25]   : FloorVersion.CommitTimestamp nanos (only if flag bit 1)
//	[26..33]   : FloorVersion.CommitSequence (only if flag bit 1)
//
// The common case — a fresh CREATE or an update where floor==version —
// emits only 18 bytes. Prior msgpack encoding was ~170 bytes per head.
//
// Legacy msgpack-encoded heads are still decodable via fallback so
// existing data directories continue to work across the format change.
const (
	mvccHeadCompactVersion byte = 1
	mvccHeadFlagTombstoned byte = 1 << 0
	mvccHeadFlagHasFloor   byte = 1 << 1

	mvccHeadCompactMinLen  = 18
	mvccHeadCompactFullLen = 34
)

func encodeMVCCHead(head MVCCHead) ([]byte, error) {
	head = normalizeMVCCHead(head)
	flags := byte(0)
	if head.Tombstoned {
		flags |= mvccHeadFlagTombstoned
	}
	hasFloor := head.FloorVersion.Compare(head.Version) != 0
	if hasFloor {
		flags |= mvccHeadFlagHasFloor
	}
	size := mvccHeadCompactMinLen
	if hasFloor {
		size = mvccHeadCompactFullLen
	}
	buf := make([]byte, size)
	buf[0] = mvccHeadCompactVersion
	buf[1] = flags
	binary.BigEndian.PutUint64(buf[2:10], uint64(head.Version.CommitTimestamp.UTC().UnixNano()))
	binary.BigEndian.PutUint64(buf[10:18], head.Version.CommitSequence)
	if hasFloor {
		binary.BigEndian.PutUint64(buf[18:26], uint64(head.FloorVersion.CommitTimestamp.UTC().UnixNano()))
		binary.BigEndian.PutUint64(buf[26:34], head.FloorVersion.CommitSequence)
	}
	return buf, nil
}

func decodeMVCCHead(data []byte) (MVCCHead, error) {
	if len(data) >= 1 && data[0] == mvccHeadCompactVersion {
		if len(data) < mvccHeadCompactMinLen {
			return MVCCHead{}, fmt.Errorf("mvcc head truncated: %d bytes", len(data))
		}
		flags := data[1]
		head := MVCCHead{
			Version: MVCCVersion{
				CommitTimestamp: time.Unix(0, int64(binary.BigEndian.Uint64(data[2:10]))).UTC(),
				CommitSequence:  binary.BigEndian.Uint64(data[10:18]),
			},
			Tombstoned: flags&mvccHeadFlagTombstoned != 0,
		}
		if flags&mvccHeadFlagHasFloor != 0 {
			if len(data) < mvccHeadCompactFullLen {
				return MVCCHead{}, fmt.Errorf("mvcc head missing floor: %d bytes", len(data))
			}
			head.FloorVersion = MVCCVersion{
				CommitTimestamp: time.Unix(0, int64(binary.BigEndian.Uint64(data[18:26]))).UTC(),
				CommitSequence:  binary.BigEndian.Uint64(data[26:34]),
			}
		}
		return normalizeMVCCHead(head), nil
	}
	// Legacy msgpack fallback for pre-compact data directories.
	var head MVCCHead
	if err := util.DecodeMsgpackBytes(data, &head); err != nil {
		return MVCCHead{}, err
	}
	return normalizeMVCCHead(head), nil
}

func mvccPruneFloorKey(logical []byte) []byte {
	key := make([]byte, 1+len(logical))
	key[0] = prefixMVCCPruneFloor
	copy(key[1:], logical)
	return key
}

func (b *BadgerEngine) loadMVCCFloorKeys(db badgerViewer) error {
	keys := make(map[[9]byte]struct{})
	err := db.View(func(txn *badger.Txn) error {
		prefix := []byte{prefixMVCCPruneFloor}
		it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
		defer it.Close()
		for it.Rewind(); it.ValidForPrefix(prefix); it.Next() {
			key := it.Item().Key()
			if len(key) != 10 || (key[1] != prefixMVCCNode && key[1] != prefixMVCCEdge) {
				continue
			}
			var logical [9]byte
			copy(logical[:], key[1:])
			keys[logical] = struct{}{}
		}
		return nil
	})
	if err != nil {
		return err
	}
	b.mvccFloorKeysMu.Lock()
	b.mvccFloorKeys = keys
	b.mvccFloorKeysMu.Unlock()
	return nil
}

func (b *BadgerEngine) markMVCCFloorKey(logical []byte) {
	var key [9]byte
	copy(key[:], logical)
	b.mvccFloorKeysMu.Lock()
	if b.mvccFloorKeys == nil {
		b.mvccFloorKeys = make(map[[9]byte]struct{})
	}
	b.mvccFloorKeys[key] = struct{}{}
	b.mvccFloorKeysMu.Unlock()
}

func (b *BadgerEngine) hasMVCCFloor(kind byte, numID uint64) bool {
	var key [9]byte
	key[0] = kind
	binary.BigEndian.PutUint64(key[1:], numID)
	b.mvccFloorKeysMu.RLock()
	_, known := b.mvccFloorKeys[key]
	b.mvccFloorKeysMu.RUnlock()
	return known
}

func (b *BadgerEngine) applyMVCCPruneFloorInTxn(txn *badger.Txn, logical []byte, head *MVCCHead) error {
	if len(logical) == 9 && !b.hasMVCCFloor(logical[0], binary.BigEndian.Uint64(logical[1:])) {
		return nil
	}
	item, err := txn.Get(mvccPruneFloorKey(logical))
	if err == badger.ErrKeyNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	return item.Value(func(value []byte) error {
		if len(value) != 16 {
			return ErrInvalidData
		}
		floor, err := decodeMVCCSortVersion(value)
		if err != nil {
			return err
		}
		if floor.Compare(head.FloorVersion) > 0 {
			head.FloorVersion = floor
		}
		return nil
	})
}

func normalizeMVCCHead(head MVCCHead) MVCCHead {
	if head.FloorVersion.IsZero() {
		head.FloorVersion = head.Version
	}
	return head
}

func (b *BadgerEngine) effectiveMVCCPruneOptions(opts MVCCPruneOptions) MVCCPruneOptions {
	policy := normalizeRetentionPolicy(b.retentionPolicy)
	effective := opts
	if effective.MaxVersionsPerKey <= 0 {
		effective.MaxVersionsPerKey = policy.MaxVersionsPerKey
	}
	if effective.MaxChainHardCap > 0 && effective.MaxVersionsPerKey > effective.MaxChainHardCap-1 {
		effective.MaxVersionsPerKey = effective.MaxChainHardCap - 1
	}
	if effective.MinRetentionAge <= 0 {
		effective.MinRetentionAge = policy.TTL
	}
	if effective.MinRetentionAge < 0 {
		effective.MinRetentionAge = 0
	}
	return effective
}

func (b *BadgerEngine) writeNodeMVCCVersionInTxn(txn kvWriter, node *Node, version MVCCVersion) error {
	return writeMVCCVersionInTxn[*Node, nodeMVCCVersionKeyer](b, txn, string(node.ID), node, false, version, encodeMVCCNodeRecord)
}

// writeMVCCVersionInTxn encodes and writes one entity kind's versioned record
// (or tombstone) within txn. The record type parameter and the plain encode
// function keep the instantiation allocation-free; the marker keyer selects
// the node or edge keyspace, so the version writers cannot drift apart.
func writeMVCCVersionInTxn[R any, K mvccVersionKeyer](b *BadgerEngine, txn kvWriter, id string, body R, tombstoned bool, version MVCCVersion, encode func(R, bool) ([]byte, error)) error {
	var keyer K
	encoded, err := encode(body, tombstoned)
	if err != nil {
		return err
	}
	key, err := keyer.versionKey(b, txn, id, version)
	if err != nil {
		return err
	}
	return txn.Set(key, encoded)
}

func (b *BadgerEngine) writeNodeMVCCTombstoneInTxn(txn kvWriter, id NodeID, version MVCCVersion) error {
	return writeMVCCVersionInTxn[*Node, nodeMVCCVersionKeyer](b, txn, string(id), (*Node)(nil), true, version, encodeMVCCNodeRecord)
}

func (b *BadgerEngine) writeEdgeMVCCVersionInTxn(txn kvWriter, edge *Edge, version MVCCVersion) error {
	return writeMVCCVersionInTxn[*Edge, edgeMVCCVersionKeyer](b, txn, string(edge.ID), edge, false, version, encodeMVCCEdgeRecord)
}

func (b *BadgerEngine) writeEdgeMVCCTombstoneInTxn(txn kvWriter, id EdgeID, version MVCCVersion) error {
	return writeMVCCVersionInTxn[*Edge, edgeMVCCVersionKeyer](b, txn, string(id), (*Edge)(nil), true, version, encodeMVCCEdgeRecord)
}

func (b *BadgerEngine) writeAdjacencyMVCCVersionInTxn(direction mvccAdjacencyKeyDirection, txn *badger.Txn, nodeID NodeID, edgeID EdgeID, version MVCCVersion, tombstoned bool) error {
	key, err := b.mvccAdjacencyKeyString(direction, txn, nodeID, edgeID, version)
	if err != nil {
		return err
	}
	return txn.Set(key, encodeMVCCAdjacencyRecord(tombstoned))
}

func (b *BadgerEngine) writeEdgeAdjacencyDeltaInTxn(txn *badger.Txn, oldEdge, newEdge *Edge, version MVCCVersion) error {
	write := func(edge *Edge, tombstone bool) error {
		if err := b.writeAdjacencyMVCCVersionInTxn(mvccAdjacencyOutgoing, txn, edge.StartNode, edge.ID, version, tombstone); err != nil {
			return err
		}
		return b.writeAdjacencyMVCCVersionInTxn(mvccAdjacencyIncoming, txn, edge.EndNode, edge.ID, version, tombstone)
	}
	if oldEdge != nil {
		if err := write(oldEdge, true); err != nil {
			return err
		}
	}
	if newEdge != nil {
		if err := write(newEdge, false); err != nil {
			return err
		}
	}
	return nil
}

func (b *BadgerEngine) loadEdgeForAdjacencyTombstoneInTxn(txn *badger.Txn, id EdgeID) (*Edge, error) {
	item, err := txn.Get(edgeKey(id))
	if err == nil {
		var edge *Edge
		if err := item.Value(func(val []byte) error {
			var decodeErr error
			edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(id), val, id)
			return decodeErr
		}); err != nil {
			return nil, err
		}
		return edge, nil
	}
	if err != badger.ErrKeyNotFound {
		return nil, err
	}
	head, err := b.loadEdgeMVCCHeadInTxn(txn, id)
	if err != nil {
		return nil, err
	}
	record, _, err := b.loadEdgeMVCCRecordAtOrBeforeInTxn(txn, id, head.Version)
	if err != nil {
		return nil, err
	}
	if record.Tombstoned || record.Edge == nil {
		return nil, ErrNotFound
	}
	return copyEdge(record.Edge), nil
}

// getEdgeAtInTxn resolves the edge's state at version in txn, through the
// visibility layer when v applies it.
func (b *BadgerEngine) getEdgeAtInTxn(txn *badger.Txn, id EdgeID, version MVCCVersion, policy mvccEntityRead) (*Edge, error) {
	v := policy.visibility
	head, err := b.loadEdgeMVCCHeadInTxn(txn, id)
	if err != nil {
		return nil, err
	}
	if version.Compare(head.FloorVersion) < 0 {
		return nil, ErrNotVisibleAtSnapshot
	}

	if version.Compare(head.Version) >= 0 && !head.Tombstoned {
		edge, ok, readErr := b.readEdgeBodyInTxn(txn, id, v)
		if readErr != nil {
			return nil, readErr
		}
		if ok {
			return edge, nil
		}
	}
	if head.Tombstoned && version.Compare(head.Version) >= 0 {
		return nil, ErrNotFound
	}

	var record mvccEdgeRecord
	switch {
	case version.Compare(head.Version) >= 0:
		record, err = b.loadEdgeMVCCRecordExactInTxn(txn, id, head.Version)
	case version.Compare(head.FloorVersion) == 0:
		record, err = b.loadEdgeMVCCRecordExactInTxn(txn, id, head.FloorVersion)
	default:
		record, _, err = b.loadEdgeMVCCRecordAtOrBeforeInTxn(txn, id, version)
	}
	if err != nil {
		if err == ErrNotFound && version.Compare(head.Version) >= 0 {
			record, _, err = b.loadEdgeMVCCRecordAtOrBeforeInTxn(txn, id, head.Version)
		}
		if err != nil {
			return nil, err
		}
	}
	if record.Tombstoned || record.Edge == nil {
		return nil, ErrNotFound
	}
	edge := copyEdge(record.Edge)
	if b.filterEntityByDecay(v, edge, DecayScoringTime()) {
		return nil, ErrNotFound
	}
	return edge, nil
}

// collectVisibleAdjacencyEdgeIDsInTxn lists the edges in one node's MVCC
// adjacency prefix whose latest record at or before version is live, newest
// edge first. Keys are [prefix][edgeNum][version], ascending, so a forward
// scan bounded to the prefix meets each edge's versions oldest first and the
// last one at or before version decides. (A reverse scan read past the prefix
// over deleted keys; see badgerPrefixIteratorOptions.)
func (b *BadgerEngine) collectVisibleAdjacencyEdgeIDsInTxn(ctx context.Context, txn *badger.Txn, prefix []byte, version MVCCVersion) ([]EdgeID, error) {
	if len(prefix) == 0 {
		return nil, nil
	}
	edgeIDs := make([]EdgeID, 0)
	var (
		edgeNum uint64
		have    bool // edgeNum has a record at or before version
		live    bool // and the latest such record is not a tombstone
	)
	flush := func() {
		if !have || !live {
			return
		}
		if edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum); ok && edgeID != "" {
			edgeIDs = append(edgeIDs, edgeID)
		}
	}
	it := txn.NewIterator(badgerPrefixIteratorOptions(prefix))
	defer it.Close()
	// The adjacency record walk observes the caller's cancellation once per
	// entry, so a canceled snapshot traversal retires with its own error.
	var cancel bulkReadCancellation
	for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		keyEdgeNum, recordVersion, err := extractEdgeNumIDAndMVCCVersionFromAdjacencyKey(it.Item().Key())
		if err != nil {
			return nil, err
		}
		if keyEdgeNum != edgeNum {
			flush()
			edgeNum, have = keyEdgeNum, false
		}
		if recordVersion.Compare(version) > 0 {
			continue
		}
		var record mvccAdjacencyRecord
		if err := it.Item().Value(func(val []byte) error {
			var decodeErr error
			record, decodeErr = decodeMVCCAdjacencyRecord(val)
			return decodeErr
		}); err != nil {
			return nil, err
		}
		have, live = true, !record.Tombstoned
	}
	flush()
	slices.Reverse(edgeIDs)
	return edgeIDs, nil
}

func (b *BadgerEngine) writeNodeMVCCHeadInTxn(txn *badger.Txn, id NodeID, version MVCCVersion, tombstoned bool) error {
	return writeMVCCHeadInTxn[nodeMVCCHeadKeyLookup, nodeMVCCHeadKeyWriter](b, txn, string(id), version, tombstoned)
}

// mvccHeadKeyLookup derives the MVCC head key for one entity kind without a
// transaction (the fresh-read paths).
type mvccHeadKeyLookup interface {
	headKeyLookup(b *BadgerEngine, id string) []byte
}

type nodeMVCCHeadKeyLookup struct{}

func (nodeMVCCHeadKeyLookup) headKeyLookup(b *BadgerEngine, id string) []byte {
	return b.mvccNodeHeadKeyStringLookup(NodeID(id))
}

type edgeMVCCHeadKeyLookup struct{}

func (edgeMVCCHeadKeyLookup) headKeyLookup(b *BadgerEngine, id string) []byte {
	return b.mvccEdgeHeadKeyStringLookup(EdgeID(id))
}

// mvccHeadKeyWriter derives the MVCC head key for one entity kind within a
// transaction (the write paths).
type mvccHeadKeyWriter interface {
	headKey(b *BadgerEngine, txn *badger.Txn, id string) ([]byte, error)
}

type nodeMVCCHeadKeyWriter struct{}

func (nodeMVCCHeadKeyWriter) headKey(b *BadgerEngine, txn *badger.Txn, id string) ([]byte, error) {
	return b.mvccNodeHeadKeyString(txn, NodeID(id))
}

type edgeMVCCHeadKeyWriter struct{}

func (edgeMVCCHeadKeyWriter) headKey(b *BadgerEngine, txn *badger.Txn, id string) ([]byte, error) {
	return b.mvccEdgeHeadKeyString(txn, EdgeID(id))
}

// loadMVCCHead reads one entity kind's MVCC head via a fresh read transaction.
// The type argument selects the node or edge key lookup; the rest of the
// read — key derivation, view, decode and not-found mapping — is shared, so
// the node and edge head readers cannot drift apart.
func loadMVCCHead[K mvccHeadKeyLookup](b *BadgerEngine, id string) (MVCCHead, error) {
	var keyer K
	key := keyer.headKeyLookup(b, id)
	if key == nil {
		return MVCCHead{}, ErrNotFound
	}
	var head MVCCHead
	err := b.db.View(func(rtxn *badger.Txn) error {
		item, err := rtxn.Get(key)
		if err != nil {
			return err
		}
		if err := item.Value(func(val []byte) error {
			var decodeErr error
			head, decodeErr = decodeMVCCHead(val)
			return decodeErr
		}); err != nil {
			return err
		}
		kind := prefixMVCCNode
		if key[0] == prefixMVCCEdgeHead {
			kind = prefixMVCCEdge
		}
		if !b.hasMVCCFloor(kind, binary.BigEndian.Uint64(key[1:])) {
			return nil
		}
		logical := append([]byte{kind}, key[1:]...)
		return b.applyMVCCPruneFloorInTxn(rtxn, logical, &head)
	})
	if err == badger.ErrKeyNotFound {
		return MVCCHead{}, ErrNotFound
	}
	if err != nil {
		return MVCCHead{}, err
	}
	return head, nil
}

// writeMVCCHeadWithFloorInTxn encodes and writes one entity kind's MVCC head
// with an explicit floor version. The type argument selects the node or edge
// key derivation; encoding and the set are shared.
func writeMVCCHeadWithFloorInTxn[K mvccHeadKeyWriter](b *BadgerEngine, txn *badger.Txn, id string, version MVCCVersion, tombstoned bool, floorVersion MVCCVersion) error {
	var keyer K
	encoded, err := encodeMVCCHead(MVCCHead{Version: version, Tombstoned: tombstoned, FloorVersion: floorVersion})
	if err != nil {
		return err
	}
	key, err := keyer.headKey(b, txn, id)
	if err != nil {
		return err
	}
	return txn.Set(key, encoded)
}

// retentionRetainsHistory reports whether the engine is configured to keep
// any closed historical MVCC versions. When false, every archival call is a
// no-op — updates overwrite in place, deletes drop the primary key outright,
// and there's no write amplification from duplicating bodies into the MVCC
// keyspace.
func (b *BadgerEngine) retentionRetainsHistory() bool {
	return normalizeRetentionPolicy(b.retentionPolicy).RetainsHistory()
}

// mustArchiveForHistory reports whether an in-flight write MUST archive the
// superseded body before overwriting the primary key. This is true when
// either retention is configured OR there's an active snapshot reader that
// may need to resolve reads at the pre-update version. The latter keeps
// snapshot isolation correct even when retention is head-only (the
// archived body stays until pruning fires after all readers drain).
func (b *BadgerEngine) mustArchiveForHistory() bool {
	if b.retentionRetainsHistory() {
		return true
	}
	return b.activeMVCCSnapshotReaders.Load() > 0
}

// archiveNodePrimaryIntoMVCCVersionInTxn moves the current primary-key body
// into a versioned MVCC record so snapshot reads at prior versions can still
// resolve it. Callers must invoke this BEFORE overwriting or deleting the
// primary key. If the primary key doesn't exist yet (brand-new entity, or
// already archived), this is a no-op. When retention is disabled
// (MaxVersionsPerKey <= 0) this is also a no-op — callers can invoke
// unconditionally and pay only a single bool check.
//
// Storage-layout invariant (post-refactor): the primary key always holds the
// CURRENT head body. Historical bodies live at mvccNodeVersionKey(id, v) for
// each past head version v. A fresh CREATE writes only the primary key + head;
// UPDATE and DELETE migrate the superseded body here before overwriting.
func (b *BadgerEngine) archiveNodePrimaryIntoMVCCVersionInTxn(txn *badger.Txn, id NodeID, oldVersion MVCCVersion, next *Node, nextVersion MVCCVersion) error {
	if !b.mustArchiveForHistory() {
		return nil
	}
	item, err := txn.Get(nodeKey(id))
	if err == badger.ErrKeyNotFound {
		return nil
	}
	if err != nil {
		return fmt.Errorf("archiving node %s: reading primary: %w", id, err)
	}
	// If a version record already exists at oldVersion (e.g. test seeded both
	// forms, or legacy data), don't stomp it.
	if existingKey := b.mvccNodeVersionKeyStringLookup(id, oldVersion); existingKey != nil {
		if _, existsErr := txn.Get(existingKey); existsErr == nil {
			return nil
		} else if existsErr != badger.ErrKeyNotFound {
			return fmt.Errorf("archiving node %s: probing version: %w", id, existsErr)
		}
	}
	var node *Node
	if err := item.Value(func(val []byte) error {
		var decodeErr error
		// Historical records retain embedding metadata, not vector payloads.
		// Keep sidecar freshness handling without materializing the chunks.
		node, decodeErr = b.decodeNodeEmbeddingState(txn, val, id, false)
		return decodeErr
	}); err != nil {
		return fmt.Errorf("archiving node %s: decoding primary: %w", id, err)
	}
	if node == nil {
		return nil
	}
	return b.archiveNodeUpdateBodyInTxn(txn, id, node, next, oldVersion, nextVersion)
}

// archiveEdgePrimaryIntoMVCCVersionInTxn is the edge analogue of
// archiveNodePrimaryIntoMVCCVersionInTxn. See that function's doc for invariant.
func (b *BadgerEngine) archiveEdgePrimaryIntoMVCCVersionInTxn(txn *badger.Txn, id EdgeID, oldVersion MVCCVersion, next *Edge, nextVersion MVCCVersion) error {
	if !b.mustArchiveForHistory() {
		return nil
	}
	item, err := txn.Get(edgeKey(id))
	if err == badger.ErrKeyNotFound {
		return nil
	}
	if err != nil {
		return fmt.Errorf("archiving edge %s: reading primary: %w", id, err)
	}
	if existingKey := b.mvccEdgeVersionKeyStringLookup(id, oldVersion); existingKey != nil {
		if _, existsErr := txn.Get(existingKey); existsErr == nil {
			return nil
		} else if existsErr != badger.ErrKeyNotFound {
			return fmt.Errorf("archiving edge %s: probing version: %w", id, existsErr)
		}
	}
	var edge *Edge
	if err := item.Value(func(val []byte) error {
		var decodeErr error
		edge, decodeErr = b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(id), val, id)
		return decodeErr
	}); err != nil {
		return fmt.Errorf("archiving edge %s: decoding primary: %w", id, err)
	}
	if edge == nil {
		return nil
	}
	edge.ID = id
	return b.archiveEdgeUpdateBodyInTxn(txn, id, edge, next, oldVersion, nextVersion)
}

// archiveNodeOnUpdateInTxn archives the current primary-key body (if any) and
// then writes the new head. Used by update/delete paths. When no prior head
// exists (fresh insert via upsert), this is equivalent to writing the head.
// Becomes a pure no-op when retention is disabled.
func (b *BadgerEngine) archiveNodeOnUpdateInTxn(txn *badger.Txn, id NodeID, next *Node, nextVersion MVCCVersion) error {
	if !b.mustArchiveForHistory() {
		return nil
	}
	numID, ok := b.idDict.lookupNodeNumID(id)
	if !ok {
		return nil
	}
	existing, err := b.loadMVCCHeadForLogicalKeyInTxn(txn, append([]byte{prefixMVCCNode}, encodeNumID(numID)...))
	if err == ErrNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.Tombstoned {
		return nil
	}
	return b.archiveNodePrimaryIntoMVCCVersionInTxn(txn, id, existing.Version, next, nextVersion)
}

// archiveEdgeOnUpdateInTxn is the edge analogue of archiveNodeOnUpdateInTxn.
func (b *BadgerEngine) archiveEdgeOnUpdateInTxn(txn *badger.Txn, id EdgeID, next *Edge, nextVersion MVCCVersion) error {
	if !b.mustArchiveForHistory() {
		return nil
	}
	numID, ok := b.idDict.lookupEdgeNumID(id)
	if !ok {
		return nil
	}
	existing, err := b.loadMVCCHeadForLogicalKeyInTxn(txn, append([]byte{prefixMVCCEdge}, encodeNumID(numID)...))
	if err == ErrNotFound {
		return nil
	}
	if err != nil {
		return err
	}
	if existing.Tombstoned {
		return nil
	}
	return b.archiveEdgePrimaryIntoMVCCVersionInTxn(txn, id, existing.Version, next, nextVersion)
}

func (b *BadgerEngine) writeEdgeMVCCHeadInTxn(txn *badger.Txn, id EdgeID, version MVCCVersion, tombstoned bool) error {
	return writeMVCCHeadInTxn[edgeMVCCHeadKeyLookup, edgeMVCCHeadKeyWriter](b, txn, string(id), version, tombstoned)
}

// loadEdgeMVCCHead is the edge analogue of loadNodeMVCCHead: the same fresh-
// transaction head read over the edge key lookup.
func (b *BadgerEngine) loadEdgeMVCCHead(id EdgeID) (MVCCHead, error) {
	return loadMVCCHead[edgeMVCCHeadKeyLookup](b, string(id))
}

// writeEdgeMVCCHeadForFreshCreateInTxn is the edge analogue of
// writeNodeMVCCHeadForFreshCreateInTxn. Skips the pre-read for OpCreateEdge in
// the commit loop — fresh edge IDs cannot have an existing head.
func (b *BadgerEngine) writeEdgeMVCCHeadForFreshCreateInTxn(txn *badger.Txn, id EdgeID, version MVCCVersion) error {
	return b.writeEdgeMVCCHeadWithFloorInTxn(txn, id, version, false, version)
}

func (b *BadgerEngine) writeNodeMVCCHeadWithFloorInTxn(txn *badger.Txn, id NodeID, version MVCCVersion, tombstoned bool, floorVersion MVCCVersion) error {
	return writeMVCCHeadWithFloorInTxn[nodeMVCCHeadKeyWriter](b, txn, string(id), version, tombstoned, floorVersion)
}

func (b *BadgerEngine) writeEdgeMVCCHeadWithFloorInTxn(txn *badger.Txn, id EdgeID, version MVCCVersion, tombstoned bool, floorVersion MVCCVersion) error {
	return writeMVCCHeadWithFloorInTxn[edgeMVCCHeadKeyWriter](b, txn, string(id), version, tombstoned, floorVersion)
}

// loadNodeMVCCHead reads the MVCC head record via a fresh read-only
// transaction. Use this on the writer-side commit path to keep the
// FloorVersion-carry-forward read out of the user txn's SSI read set
// (see writeMVCCHeadInTxn). Read-after-write within the SAME
// transaction is rare for MVCC heads in practice — the user txn writes
// the head once at materialize time — but if you need it, use
// loadNodeMVCCHeadInTxn instead.
func (b *BadgerEngine) loadNodeMVCCHead(id NodeID) (MVCCHead, error) {
	return loadMVCCHead[nodeMVCCHeadKeyLookup](b, string(id))
}

func (b *BadgerEngine) loadNodeMVCCHeadInTxn(txn *badger.Txn, id NodeID) (MVCCHead, error) {
	head, _, err := b.loadNodeMVCCHeadWithPhysicalVersionInTxn(txn, id)
	return head, err
}

func (b *BadgerEngine) loadNodeMVCCHeadWithPhysicalVersionInTxn(txn *badger.Txn, id NodeID) (MVCCHead, uint64, error) {
	key := b.mvccNodeHeadKeyStringLookup(id)
	if key == nil {
		return MVCCHead{}, 0, ErrNotFound
	}
	head, physicalVersion, err := loadMVCCHeadRecordInTxn(txn, key)
	if err != nil {
		return MVCCHead{}, 0, err
	}
	if b.hasMVCCFloor(prefixMVCCNode, binary.BigEndian.Uint64(key[1:])) {
		logical := append([]byte{prefixMVCCNode}, key[1:]...)
		if err := b.applyMVCCPruneFloorInTxn(txn, logical, &head); err != nil {
			return MVCCHead{}, 0, err
		}
	}
	return head, physicalVersion, nil
}

func (b *BadgerEngine) loadEdgeMVCCHeadInTxn(txn *badger.Txn, id EdgeID) (MVCCHead, error) {
	head, _, err := b.loadEdgeMVCCHeadWithPhysicalVersionInTxn(txn, id)
	return head, err
}

func (b *BadgerEngine) loadEdgeMVCCHeadWithPhysicalVersionInTxn(txn *badger.Txn, id EdgeID) (MVCCHead, uint64, error) {
	numID, ok := b.idDict.lookupEdgeNumID(id)
	if !ok {
		return MVCCHead{}, 0, ErrNotFound
	}
	return b.loadEdgeMVCCHeadByNumWithPhysicalVersionInTxn(txn, numID)
}

func (b *BadgerEngine) loadEdgeMVCCHeadByNumWithPhysicalVersionInTxn(txn *badger.Txn, numID uint64) (MVCCHead, uint64, error) {
	head, physicalVersion, err := b.loadEdgeMVCCHeadByNumRawWithPhysicalVersionInTxn(txn, numID)
	if err != nil {
		return MVCCHead{}, 0, err
	}
	if b.hasMVCCFloor(prefixMVCCEdge, numID) {
		logical := append([]byte{prefixMVCCEdge}, encodeNumID(numID)...)
		if err := b.applyMVCCPruneFloorInTxn(txn, logical, &head); err != nil {
			return MVCCHead{}, 0, err
		}
	}
	return head, physicalVersion, nil
}

func (b *BadgerEngine) loadEdgeMVCCHeadByNumRawWithPhysicalVersionInTxn(txn *badger.Txn, numID uint64) (MVCCHead, uint64, error) {
	var key [1 + 8]byte
	key[0] = prefixMVCCEdgeHead
	binary.BigEndian.PutUint64(key[1:], numID)
	return loadMVCCHeadRecordInTxn(txn, key[:])
}

func loadMVCCHeadRecordInTxn(txn *badger.Txn, key []byte) (MVCCHead, uint64, error) {
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return MVCCHead{}, 0, ErrNotFound
	}
	if err != nil {
		return MVCCHead{}, 0, err
	}
	physicalVersion := item.Version()
	var head MVCCHead
	err = item.Value(func(val []byte) error {
		var decodeErr error
		head, decodeErr = decodeMVCCHead(val)
		return decodeErr
	})
	if err != nil {
		return MVCCHead{}, 0, err
	}
	return head, physicalVersion, nil
}

// loadNodeMVCCRecordExactInTxn reads the node version record at version,
// rebuilding it when it is an undo record (resolveNodeUndoInTxn).
func (b *BadgerEngine) loadNodeMVCCRecordExactInTxn(txn *badger.Txn, id NodeID, version MVCCVersion) (mvccNodeRecord, error) {
	record, err := loadMVCCRecordExactInTxn[mvccNodeRecord, nodeMVCCVersionKeyer](b, txn, string(id), version, decodeMVCCNodeRecord)
	if err != nil || record.undo == nil {
		return record, err
	}
	return b.resolveNodeUndoInTxn(txn, id, version, record.undo)
}

// mvccVersionKeyer derives the exact version key and the version prefix for one
// entity kind.
type mvccVersionKeyer interface {
	versionKeyLookup(b *BadgerEngine, id string, version MVCCVersion) []byte
	versionPrefix(b *BadgerEngine, id string) []byte
	versionKey(b *BadgerEngine, txn kvWriter, id string, version MVCCVersion) ([]byte, error)
}

type nodeMVCCVersionKeyer struct{}

func (nodeMVCCVersionKeyer) versionKeyLookup(b *BadgerEngine, id string, version MVCCVersion) []byte {
	return b.mvccNodeVersionKeyStringLookup(NodeID(id), version)
}

func (nodeMVCCVersionKeyer) versionPrefix(b *BadgerEngine, id string) []byte {
	return b.mvccNodeVersionPrefixString(NodeID(id))
}

func (nodeMVCCVersionKeyer) versionKey(b *BadgerEngine, txn kvWriter, id string, version MVCCVersion) ([]byte, error) {
	return b.mvccNodeVersionKeyString(txn, NodeID(id), version)
}

type edgeMVCCVersionKeyer struct{}

func (edgeMVCCVersionKeyer) versionKeyLookup(b *BadgerEngine, id string, version MVCCVersion) []byte {
	return b.mvccEdgeVersionKeyStringLookup(EdgeID(id), version)
}

func (edgeMVCCVersionKeyer) versionPrefix(b *BadgerEngine, id string) []byte {
	return b.mvccEdgeVersionPrefixString(EdgeID(id))
}

func (edgeMVCCVersionKeyer) versionKey(b *BadgerEngine, txn kvWriter, id string, version MVCCVersion) ([]byte, error) {
	return b.mvccEdgeVersionKeyString(txn, EdgeID(id), version)
}

// loadMVCCRecordExactInTxn reads one entity kind's MVCC record at an exact
// version within txn. The record type parameter and the plain decode function
// keep the instantiation allocation-free; the marker keyer selects the node or
// edge keyspace, so the exact readers cannot drift apart.
func loadMVCCRecordExactInTxn[R any, K mvccVersionKeyer](b *BadgerEngine, txn *badger.Txn, id string, version MVCCVersion, decode func([]byte) (R, error)) (R, error) {
	var zero R
	var keyer K
	key := keyer.versionKeyLookup(b, id, version)
	if key == nil {
		return zero, ErrNotFound
	}
	item, err := txn.Get(key)
	if err == badger.ErrKeyNotFound {
		return zero, ErrNotFound
	}
	if err != nil {
		return zero, err
	}
	var record R
	err = item.Value(func(val []byte) error {
		var decodeErr error
		record, decodeErr = decode(val)
		return decodeErr
	})
	if err != nil {
		return zero, err
	}
	return record, nil
}

// loadEdgeMVCCRecordExactInTxn is the relationship analogue of
// loadNodeMVCCRecordExactInTxn.
func (b *BadgerEngine) loadEdgeMVCCRecordExactInTxn(txn *badger.Txn, id EdgeID, version MVCCVersion) (mvccEdgeRecord, error) {
	record, err := loadMVCCRecordExactInTxn[mvccEdgeRecord, edgeMVCCVersionKeyer](b, txn, string(id), version, decodeMVCCEdgeRecord)
	if err != nil || record.undo == nil {
		return record, err
	}
	return b.resolveEdgeUndoInTxn(txn, id, version, record.undo)
}

// loadNodeMVCCRecordAtOrBeforeInTxn reads the node version record at or
// before version, rebuilding it when it is an undo record.
func (b *BadgerEngine) loadNodeMVCCRecordAtOrBeforeInTxn(txn *badger.Txn, id NodeID, version MVCCVersion) (mvccNodeRecord, MVCCVersion, error) {
	record, at, err := loadMVCCRecordAtOrBeforeInTxn[mvccNodeRecord, nodeMVCCVersionKeyer](b, txn, string(id), version, decodeMVCCNodeRecord)
	if err != nil || record.undo == nil {
		return record, at, err
	}
	record, err = b.resolveNodeUndoInTxn(txn, id, at, record.undo)
	return record, at, err
}

// loadMVCCRecordAtOrBeforeInTxn reads one entity kind's MVCC record at or
// before a version within txn: the greatest version key of the entity's
// prefix at or below the version, found by descendingPrefixKeys (a plain
// reverse seek read past the prefix when fewer than two versions lay at or
// below the target). The record type parameter and the plain decode function
// keep the instantiation allocation-free; the marker keyer selects the node
// or edge keyspace.
func loadMVCCRecordAtOrBeforeInTxn[R any, K mvccVersionKeyer](b *BadgerEngine, txn *badger.Txn, id string, version MVCCVersion, decode func([]byte) (R, error)) (R, MVCCVersion, error) {
	var zero R
	var keyer K
	prefix := keyer.versionPrefix(b, id)
	if prefix == nil {
		return zero, MVCCVersion{}, ErrNotFound
	}
	upper := append(append([]byte{}, prefix...), encodeMVCCSortVersion(version)...)
	var (
		record        R
		parsedVersion MVCCVersion
		found         bool
	)
	err := descendingPrefixKeys(txn, prefix, upper, func(item *badger.Item) (bool, error) {
		found = true
		var err error
		if parsedVersion, err = extractMVCCVersionFromKey(item.Key()); err != nil {
			return false, err
		}
		return false, item.Value(func(val []byte) error {
			record, err = decode(val)
			return err
		})
	})
	if err != nil {
		return zero, MVCCVersion{}, err
	}
	if !found {
		return zero, MVCCVersion{}, ErrNotFound
	}
	return record, parsedVersion, nil
}

// loadEdgeMVCCRecordAtOrBeforeInTxn is the relationship analogue of
// loadNodeMVCCRecordAtOrBeforeInTxn.
func (b *BadgerEngine) loadEdgeMVCCRecordAtOrBeforeInTxn(txn *badger.Txn, id EdgeID, version MVCCVersion) (mvccEdgeRecord, MVCCVersion, error) {
	record, at, err := loadMVCCRecordAtOrBeforeInTxn[mvccEdgeRecord, edgeMVCCVersionKeyer](b, txn, string(id), version, decodeMVCCEdgeRecord)
	if err != nil || record.undo == nil {
		return record, at, err
	}
	record, err = b.resolveEdgeUndoInTxn(txn, id, at, record.undo)
	return record, at, err
}

func (b *BadgerEngine) latestNodeMVCCVersionInTxn(txn *badger.Txn, id NodeID) (mvccNodeRecord, MVCCVersion, error) {
	return b.loadNodeMVCCRecordAtOrBeforeInTxn(txn, id, maxMVCCVersion())
}

func (b *BadgerEngine) latestEdgeMVCCVersionInTxn(txn *badger.Txn, id EdgeID) (mvccEdgeRecord, MVCCVersion, error) {
	return b.loadEdgeMVCCRecordAtOrBeforeInTxn(txn, id, maxMVCCVersion())
}

// The MVCCAppendEngine methods below are the exported, context-free append
// contract: each is its own entry, so each passes its own explicit unbounded
// lifetime rather than a caller's request context, which the interface does
// not carry. Extending them to a request lifetime is a separate public
// contract decision.
func (b *BadgerEngine) AppendNodeVersion(node *Node, version MVCCVersion) error {
	if node == nil {
		return ErrInvalidData
	}
	return b.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		if err := b.writeNodeMVCCVersionInTxn(txn, node, version); err != nil {
			return err
		}
		return b.writeNodeMVCCHeadInTxn(txn, node.ID, version, false)
	}, writtenEntities{nodes: []NodeID{node.ID}})
}

func (b *BadgerEngine) AppendNodeTombstone(id NodeID, version MVCCVersion) error {
	return b.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		if err := b.writeNodeMVCCTombstoneInTxn(txn, id, version); err != nil {
			return err
		}
		return b.writeNodeMVCCHeadInTxn(txn, id, version, true)
	}, writtenEntities{nodes: []NodeID{id}})
}

func (b *BadgerEngine) AppendEdgeVersion(edge *Edge, version MVCCVersion) error {
	if edge == nil {
		return ErrInvalidData
	}
	return b.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		if err := b.writeEdgeMVCCVersionInTxn(txn, edge, version); err != nil {
			return err
		}
		return b.writeEdgeMVCCHeadInTxn(txn, edge.ID, version, false)
	}, writtenEntities{edges: []EdgeID{edge.ID}})
}

func (b *BadgerEngine) AppendEdgeTombstone(id EdgeID, version MVCCVersion) error {
	return b.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		if err := b.writeEdgeMVCCTombstoneInTxn(txn, id, version); err != nil {
			return err
		}
		return b.writeEdgeMVCCHeadInTxn(txn, id, version, true)
	}, writtenEntities{edges: []EdgeID{id}})
}

func (b *BadgerEngine) UpdateNodeCurrentHead(id NodeID, version MVCCVersion, tombstoned bool) error {
	return b.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		return b.writeNodeMVCCHeadInTxn(txn, id, version, tombstoned)
	}, writtenEntities{nodes: []NodeID{id}})
}

func (b *BadgerEngine) UpdateEdgeCurrentHead(id EdgeID, version MVCCVersion, tombstoned bool) error {
	return b.withUpdate(context.Background(), updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		return b.writeEdgeMVCCHeadInTxn(txn, id, version, tombstoned)
	}, writtenEntities{edges: []EdgeID{id}})
}

// GetNodeCurrentHead reads the node's persisted head under the caller's
// context, which owns admission of the point read.
func (b *BadgerEngine) GetNodeCurrentHead(ctx context.Context, id NodeID) (MVCCHead, error) {
	head, _, err := b.getNodeCurrentHeadWithPhysicalVersion(ctx, id)
	return head, err
}

func (b *BadgerEngine) getNodeCurrentHeadWithPhysicalVersion(ctx context.Context, id NodeID) (MVCCHead, uint64, error) {
	if err := ctx.Err(); err != nil {
		return MVCCHead{}, 0, err
	}
	if err := b.pendingNamespaceConflict(namespaceForNodeID(id)); err != nil {
		return MVCCHead{}, 0, err
	}

	var head MVCCHead
	var physicalVersion uint64
	err := b.withView(func(txn *badger.Txn) error {
		var innerErr error
		head, physicalVersion, innerErr = b.loadNodeMVCCHeadWithPhysicalVersionInTxn(txn, id)
		return innerErr
	})
	return head, physicalVersion, err
}

// GetEdgeCurrentHead reads the edge's persisted head under the caller's context.
func (b *BadgerEngine) GetEdgeCurrentHead(ctx context.Context, id EdgeID) (MVCCHead, error) {
	if err := ctx.Err(); err != nil {
		return MVCCHead{}, err
	}
	if err := b.pendingNamespaceConflict(namespaceForEdgeID(id)); err != nil {
		return MVCCHead{}, err
	}

	var head MVCCHead
	err := b.withView(func(txn *badger.Txn) error {
		var innerErr error
		head, innerErr = b.loadEdgeMVCCHeadInTxn(txn, id)
		return innerErr
	})
	return head, err
}

func (b *BadgerEngine) GetNodeLatestVisible(ctx context.Context, id NodeID) (*Node, error) {
	node, _, err := b.readLatestEntity(ctx, string(id), false, visibleRead)
	return node, err
}

func (b *BadgerEngine) GetEdgeLatestVisible(ctx context.Context, id EdgeID) (*Edge, error) {
	_, edge, err := b.readLatestEntity(ctx, string(id), true, visibleRead)
	return edge, err
}

// readLatestEntity first uses the captured current-body owner. Only a missing
// body consults the committed MVCC head and its retained version records, as
// required for older persisted stores. All paths apply the same read policy.
func (b *BadgerEngine) readLatestEntity(ctx context.Context, id string, isEdge bool, v readVisibility) (*Node, *Edge, error) {
	var node *Node
	var edge *Edge
	var err error
	if isEdge {
		edge, err = b.getEdge(ctx, EdgeID(id), v)
	} else {
		node, err = b.getNode(ctx, NodeID(id), v)
	}
	if err == nil {
		return node, edge, nil
	}
	if !errors.Is(err, ErrNotFound) {
		return nil, nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	node, edge = nil, nil
	err = b.withView(func(txn *badger.Txn) error {
		var head MVCCHead
		var err error
		if isEdge {
			head, err = b.loadEdgeMVCCHeadInTxn(txn, EdgeID(id))
		} else {
			head, err = b.loadNodeMVCCHeadInTxn(txn, NodeID(id))
		}
		if err != nil {
			return err
		}
		if head.Tombstoned {
			return ErrNotFound
		}
		var entity any
		if isEdge {
			record, _, err := b.loadEdgeMVCCRecordAtOrBeforeInTxn(txn, EdgeID(id), head.Version)
			if err != nil {
				return err
			}
			if record.Tombstoned || record.Edge == nil {
				return ErrNotFound
			}
			edge = copyEdge(record.Edge)
			entity = edge
		} else {
			record, _, err := b.loadNodeMVCCRecordAtOrBeforeInTxn(txn, NodeID(id), head.Version)
			if err != nil {
				return err
			}
			if record.Tombstoned || record.Node == nil {
				return ErrNotFound
			}
			node = copyNode(record.Node)
			entity = node
		}
		if b.filterEntityByDecay(v, entity, DecayScoringTime()) {
			node, edge = nil, nil
			return ErrNotFound
		}
		return nil
	})
	if err == nil {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
	}
	return node, edge, err
}

func (b *BadgerEngine) GetEdgeVisibleAt(ctx context.Context, id EdgeID, version MVCCVersion) (*Edge, error) {
	return readEntityAtWithView(ctx, b, id, version, mvccEntityRead{visibility: visibleRead}, nil, (*BadgerEngine).getEdgeAtInTxn)
}

// ReadAdjacentEdgesVisibleAt answers one adjacent-edge request at the exact
// requested version.
func (b *BadgerEngine) ReadAdjacentEdgesVisibleAt(ctx context.Context, request AdjacentEdgeRead, version MVCCVersion) ([]*Edge, error) {
	return b.readAdjacentEdgesAtWithView(ctx, request, version, nil)
}

func (b *BadgerEngine) BatchGetNodesLatestVisible(ctx context.Context, ids []NodeID) (map[NodeID]*Node, error) {
	// Author: storage-format-owners lane (Codex), 1 November 2026.
	if err := b.pendingReadConflict(readNodeIDsScope, "", ids, ctx); err != nil {
		return nil, err
	}

	result := make(map[NodeID]*Node, len(ids))
	var cancel bulkReadCancellation
	for _, id := range ids {
		if err := cancel.check(ctx); err != nil {
			return nil, err
		}
		node, _, err := b.readLatestEntity(ctx, string(id), false, visibleRead)
		if err != nil {
			if cancellation := ctx.Err(); cancellation != nil {
				return nil, cancellation
			}
			continue
		}
		if node != nil {
			result[id] = node
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// iterateNodesVisibleAtInScopeInTxn walks MVCC heads in the pinned physical
// snapshot; an empty scope scans all database namespaces.
func (b *BadgerEngine) iterateNodesVisibleAtInScopeInTxn(ctx context.Context, txn *badger.Txn, scope string, version MVCCVersion, yield func(*Node) error, readOptions ...StreamNodesOptions) error {
	opts := nodeScanOptions(readOptions)
	// Post-refactor: we walk the head keyspace (the definitive list of
	// live node IDs) and resolve each ID to a body. If the request is at
	// or after the current head version and the entity is live, the body
	// comes from the primary nodeKey. Otherwise we fall back to historic
	// mvccNodeVersionKey records (only present when retention > 0).
	it := b.newNodeIndexReader(ctx, txn, scope, []byte{prefixMVCCNodeHead}, "")
	defer it.Close()

	nowNanos := DecayScoringTime()
	var headBuf []byte
	// Every head is resolved under the caller's own context: a canceled
	// read retires here instead of walking the whole node population.
	var cancel bulkReadCancellation
	for it.Next() {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		// it.Item().Key() stays valid until the next Next(); parse in place
		// instead of copying a fresh slice per entry.
		key := it.Item().Key()
		nodeNum := binary.BigEndian.Uint64(key[1:])
		nodeID := it.NodeID()
		// Reuse a scratch buffer across entries: ValueCopy allocates only
		// while the buffer is still growing (#48).
		var err error
		headBuf, err = it.Item().ValueCopy(headBuf[:0])
		if err != nil {
			return err
		}
		head, err := decodeMVCCHead(headBuf)
		if err != nil {
			return err
		}
		if b.hasMVCCFloor(prefixMVCCNode, nodeNum) {
			logical := append([]byte{prefixMVCCNode}, key[1:]...)
			if err := b.applyMVCCPruneFloorInTxn(txn, logical, &head); err != nil {
				return err
			}
		}
		if version.Compare(head.FloorVersion) < 0 {
			continue
		}
		var body *Node
		if version.Compare(head.Version) >= 0 {
			if head.Tombstoned {
				continue
			}
			item, getErr := txn.Get(nodeKey(nodeID))
			if getErr == badger.ErrKeyNotFound {
				// Primary missing — fall through to version-record lookup.
			} else if getErr != nil {
				return getErr
			} else {
				if opts.QueryNodes && opts.Projection == nil && !opts.WithEmbeddings {
					var readErr error
					body, readErr = b.readNodeItemInTxn(txn, item, nodeID, nodeItemQueryMetadata, nodeBodyCacheAdmit, false, nil)
					if readErr != nil {
						return readErr
					}
				} else if err := item.Value(func(val []byte) error {
					decoded, decodeErr := b.decodeNodeWithEmbeddings(txn, val, nodeID)
					if decodeErr != nil {
						return decodeErr
					}
					body = decoded
					return nil
				}); err != nil {
					return err
				}
			}
		}
		if body == nil {
			record, _, err := b.loadNodeMVCCRecordAtOrBeforeInTxn(txn, nodeID, version)
			if err == ErrNotFound {
				continue
			}
			if err != nil {
				return err
			}
			if record.Tombstoned || record.Node == nil {
				continue
			}
			body = copyNode(record.Node)
		}
		if body == nil {
			continue
		}
		if opts.ApplyDecayFilter && b.filterEntityByDecay(visibleRead, body, nowNanos) {
			continue
		}
		if err := yield(body); err != nil {
			return err
		}
	}
	return it.Err()
}

func (b *BadgerEngine) iterateEdgesAtInTxn(ctx context.Context, txn *badger.Txn, version MVCCVersion, v readVisibility, yield func(*Edge) error, prefixes ...string) error {
	// See iterateNodesVisibleAtInScopeInTxn for the walk-heads pattern and why
	// we can't just scan the version prefix post-refactor.
	headPrefix := []byte{prefixMVCCEdgeHead}
	opts := badgerIteratorOptions()
	// PrefetchValues stays off: badger v4.9.6 spawns a goroutine per entry
	// when prefetching, which made TCK allocation churn worse (#48).
	opts.Prefix = headPrefix
	it := txn.NewIterator(opts)
	defer it.Close()

	nowNanos := DecayScoringTime()
	var headBuf []byte
	var cancel bulkReadCancellation
	for it.Rewind(); it.Valid(); it.Next() {
		if err := cancel.check(ctx); err != nil {
			return err
		}
		key := it.Item().Key()
		if len(key) != 1+8 {
			continue
		}
		edgeNum := binary.BigEndian.Uint64(key[1:])
		edgeID, ok := b.idDict.lookupEdgeIDByNum(edgeNum)
		if len(prefixes) > 0 && !edgeIDInScope(edgeID, prefixes[0]) {
			continue
		}
		if !ok {
			continue
		}
		// Reuse a scratch buffer across entries: ValueCopy allocates only
		// while the buffer is still growing (#48).
		var err error
		headBuf, err = it.Item().ValueCopy(headBuf[:0])
		if err != nil {
			return err
		}
		head, err := decodeMVCCHead(headBuf)
		if err != nil {
			return err
		}
		if b.hasMVCCFloor(prefixMVCCEdge, edgeNum) {
			logical := append([]byte{prefixMVCCEdge}, key[1:]...)
			if err := b.applyMVCCPruneFloorInTxn(txn, logical, &head); err != nil {
				return err
			}
		}
		if version.Compare(head.FloorVersion) < 0 {
			continue
		}
		var body *Edge
		if version.Compare(head.Version) >= 0 {
			if head.Tombstoned {
				continue
			}
			item, getErr := txn.Get(edgeKey(edgeID))
			if getErr == badger.ErrKeyNotFound {
				// Primary missing — fall through to version-record lookup.
			} else if getErr != nil {
				return getErr
			} else {
				if err := item.Value(func(val []byte) error {
					decoded, decodeErr := b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(edgeID), val, edgeID)
					if decodeErr != nil {
						return decodeErr
					}
					if decoded != nil {
						decoded.ID = edgeID
					}
					body = decoded
					return nil
				}); err != nil {
					return err
				}
			}
		}
		if body == nil {
			record, _, err := b.loadEdgeMVCCRecordAtOrBeforeInTxn(txn, edgeID, version)
			if err == ErrNotFound {
				continue
			}
			if err != nil {
				return err
			}
			if record.Tombstoned || record.Edge == nil {
				continue
			}
			body = copyEdge(record.Edge)
		}
		if body == nil {
			continue
		}
		if b.filterEntityByDecay(v, body, nowNanos) {
			continue
		}
		if err := yield(body); err != nil {
			return err
		}
	}
	return nil
}

const mvccRebuildScanBatchSize = 512

func nextScanStart(key []byte) []byte {
	return append(append([]byte(nil), key...), 0x00)
}

// RebuildMVCCHeads rebuilds every MVCC head from the stored versions and
// bodies. It replaces the heads wholesale, so it runs as a maintenance write
// (beginMaintenanceWrite): no write runs across it, and every write-behind
// commit acknowledged before it is applied first.
func (b *BadgerEngine) RebuildMVCCHeads(ctx context.Context) error {
	lifecycle, err := b.beginMaintenanceWrite(ctx, nil)
	if err != nil {
		return err
	}
	defer lifecycle.finish()
	if err := b.clearBadgerPrefix(ctx, prefixMVCCNodeHead); err != nil {
		return err
	}
	if err := b.clearBadgerPrefix(ctx, prefixMVCCEdgeHead); err != nil {
		return err
	}
	if err := b.rebuildMVCCHeadsFromVersionRecords(ctx); err != nil {
		return err
	}
	if err := b.bootstrapMVCCHeadsFromCurrentState(ctx); err != nil {
		return err
	}
	b.startupLiveEdgeHeadsVerified.Store(true)
	return nil
}

// repairLiveEdgeHeads is the clean-upgrade form of the live-body bootstrap
// used by RebuildMVCCHeads. Earlier clean markers cannot certify that a
// tombstoned head beside a live relationship body has been reconciled.
func (b *BadgerEngine) repairLiveEdgeHeads(ctx context.Context) error {
	lifecycle, err := b.beginMaintenanceWrite(ctx, nil)
	if err != nil {
		return err
	}
	defer lifecycle.finish()
	if err := bootstrapMVCCFromCurrentState[*Edge, EdgeID, edgeMVCCBootstrapKind](b, ctx); err != nil {
		return err
	}
	b.startupLiveEdgeHeadsVerified.Store(true)
	return nil
}

func (b *BadgerEngine) rebuildMVCCHeadsFromVersionRecords(ctx context.Context) error {
	if err := rebuildMVCCHeadsFromVersionsOf[NodeID, nodeMVCCRebuildKind](b, ctx); err != nil {
		return err
	}
	return rebuildMVCCHeadsFromVersionsOf[EdgeID, edgeMVCCRebuildKind](b, ctx)
}

type mvccHeadWrite[ID ~string] struct {
	id           ID
	version      MVCCVersion
	tombstoned   bool
	floorVersion MVCCVersion
}

// mvccHeadRebuildKind is the per-entity-kind specialization for rebuilding
// MVCC heads from version records. Each method selects the node or edge
// keyspace and reuses the existing generic head writer; the scan and batch
// algorithm in rebuildMVCCHeadsFromVersionsOf is the one implementation for
// both kinds.
type mvccHeadRebuildKind[ID ~string] interface {
	mvccHeadKeyWriter
	versionKeyspacePrefix() byte
	versionIdentity(b *BadgerEngine, key []byte) (ID, MVCCVersion, bool, error)
	versionTombstoned(data []byte) (bool, error)
}

type nodeMVCCRebuildKind struct{ nodeMVCCHeadKeyWriter }

func (nodeMVCCRebuildKind) versionKeyspacePrefix() byte { return prefixMVCCNode }

func (nodeMVCCRebuildKind) versionIdentity(b *BadgerEngine, key []byte) (NodeID, MVCCVersion, bool, error) {
	return b.nodeVersionKeyIdentity(key)
}

func (nodeMVCCRebuildKind) versionTombstoned(data []byte) (bool, error) {
	record, err := decodeMVCCNodeRecord(data)
	return record.Tombstoned, err
}

type edgeMVCCRebuildKind struct{ edgeMVCCHeadKeyWriter }

func (edgeMVCCRebuildKind) versionKeyspacePrefix() byte { return prefixMVCCEdge }

func (edgeMVCCRebuildKind) versionIdentity(b *BadgerEngine, key []byte) (EdgeID, MVCCVersion, bool, error) {
	return b.edgeVersionKeyIdentity(key)
}

func (edgeMVCCRebuildKind) versionTombstoned(data []byte) (bool, error) {
	record, err := decodeMVCCEdgeRecord(data)
	return record.Tombstoned, err
}

// rebuildMVCCHeadsFromVersionsOf is the single implementation of the
// head-rebuild sweep. Each entity's earliest observed version becomes its
// FloorVersion and its latest observed version becomes the head. The scanner
// pages across transactions, but the last (possibly partial) entity's state is
// carried between pages so a page boundary never splits an entity's
// floor/head pair into two heads.
func rebuildMVCCHeadsFromVersionsOf[ID ~string, M mvccHeadRebuildKind[ID]](b *BadgerEngine, ctx context.Context) error {
	var kind M
	start := []byte{kind.versionKeyspacePrefix()}
	var lastID ID
	var lastHead MVCCHead
	var firstVersion MVCCVersion
	var haveLast bool
	batch := make([]mvccHeadWrite[ID], 0, mvccRebuildScanBatchSize)
	flush := func() {
		if !haveLast {
			return
		}
		batch = append(batch, mvccHeadWrite[ID]{
			id:           lastID,
			version:      lastHead.Version,
			tombstoned:   lastHead.Tombstoned,
			floorVersion: firstVersion,
		})
		firstVersion = MVCCVersion{}
	}

	for {
		lastScanned, reachedEnd, err := withViewMVCCVersionsFromKey[ID, M](b, start, mvccRebuildScanBatchSize, func(entityID ID, version MVCCVersion, tombstoned bool) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			if haveLast && entityID != lastID {
				flush()
			}
			if firstVersion.IsZero() {
				firstVersion = version
			}
			lastID = entityID
			lastHead = MVCCHead{Version: version, Tombstoned: tombstoned}
			haveLast = true
			return nil
		})
		if err != nil {
			return err
		}
		if len(batch) > 0 {
			if err := applyMVCCHeadBatch[ID, M](b, ctx, batch); err != nil {
				return err
			}
			batch = batch[:0]
		}
		if reachedEnd {
			flush()
			if len(batch) > 0 {
				if err := applyMVCCHeadBatch[ID, M](b, ctx, batch); err != nil {
					return err
				}
			}
			return nil
		}
		start = nextScanStart(lastScanned)
	}
}

func applyMVCCHeadBatch[ID ~string, M mvccHeadRebuildKind[ID]](b *BadgerEngine, ctx context.Context, batch []mvccHeadWrite[ID]) error {
	return b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		for _, write := range batch {
			if err := writeMVCCHeadWithFloorInTxn[M](b, txn, string(write.id), write.version, write.tombstoned, write.floorVersion); err != nil {
				return err
			}
		}
		return nil
	})
}

// withViewMVCCVersionsFromKey scans one entity kind's MVCC version keyspace
// from start, decoding the ID/version identity and tombstone flag through the
// kind marker. Legacy variable-length and fixed-width keys are both accepted
// by the kind's existing identity decoder.
func withViewMVCCVersionsFromKey[ID ~string, M mvccHeadRebuildKind[ID]](b *BadgerEngine, start []byte, limit int, yield func(ID, MVCCVersion, bool) error) ([]byte, bool, error) {
	var kind M
	prefix := []byte{kind.versionKeyspacePrefix()}
	var lastScanned []byte
	reachedEnd := true
	err := b.withView(func(txn *badger.Txn) error {
		opts := badgerIteratorOptions()
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		count := 0
		for it.Seek(start); it.ValidForPrefix(opts.Prefix); it.Next() {
			key := append([]byte(nil), it.Item().Key()...)
			entityID, version, ok, err := kind.versionIdentity(b, key)
			if err != nil {
				return err
			}
			if !ok {
				lastScanned = key
				count++
				if count >= limit {
					reachedEnd = false
					break
				}
				continue
			}
			var tombstoned bool
			if err := it.Item().Value(func(val []byte) error {
				var decodeErr error
				tombstoned, decodeErr = kind.versionTombstoned(val)
				return decodeErr
			}); err != nil {
				return err
			}
			if err := yield(entityID, version, tombstoned); err != nil {
				return err
			}
			lastScanned = key
			count++
			if count >= limit {
				reachedEnd = false
				break
			}
		}
		return nil
	})
	return lastScanned, reachedEnd, err
}

func (b *BadgerEngine) bootstrapMVCCHeadsFromCurrentState(ctx context.Context) error {
	if err := bootstrapMVCCFromCurrentState[*Node, NodeID, nodeMVCCBootstrapKind](b, ctx); err != nil {
		return err
	}
	return bootstrapMVCCFromCurrentState[*Edge, EdgeID, edgeMVCCBootstrapKind](b, ctx)
}

// mvccBootstrapKind is the per-entity-kind specialization for seeding MVCC
// heads from the materialized current state. The methods select the node or
// edge body decoder, head loader/writer and timestamp/namespace source; the
// batching, cancellation-checked scan, nil skip and live-head repair in the
// functions below are shared by both kinds.
type mvccBootstrapKind[E any, ID ~string] interface {
	entityKeyspacePrefix() byte
	decodeBody(b *BadgerEngine, txn *badger.Txn, data []byte, id ID) (E, bool, error)
	entityIsNil(entity E) bool
	entityID(entity E) ID
	entityNamespace(entity E) string
	entityTimes(entity E) (createdAt, updatedAt time.Time)
	loadHead(b *BadgerEngine, txn *badger.Txn, id ID) (MVCCHead, error)
	writeHead(b *BadgerEngine, txn *badger.Txn, id ID, version MVCCVersion) error
}

type nodeMVCCBootstrapKind struct{}

func (nodeMVCCBootstrapKind) entityKeyspacePrefix() byte { return prefixNode }

func (nodeMVCCBootstrapKind) decodeBody(b *BadgerEngine, txn *badger.Txn, data []byte, id NodeID) (*Node, bool, error) {
	node, err := b.decodeNodeWithEmbeddings(txn, data, id)
	return node, false, err
}

func (nodeMVCCBootstrapKind) entityIsNil(node *Node) bool { return node == nil }

func (nodeMVCCBootstrapKind) entityID(node *Node) NodeID { return node.ID }

func (nodeMVCCBootstrapKind) entityNamespace(node *Node) string {
	return namespaceForNodeID(node.ID)
}

func (nodeMVCCBootstrapKind) entityTimes(node *Node) (time.Time, time.Time) {
	return node.CreatedAt, node.UpdatedAt
}

func (nodeMVCCBootstrapKind) loadHead(b *BadgerEngine, txn *badger.Txn, id NodeID) (MVCCHead, error) {
	return b.loadNodeMVCCHeadInTxn(txn, id)
}

func (nodeMVCCBootstrapKind) writeHead(b *BadgerEngine, txn *badger.Txn, id NodeID, version MVCCVersion) error {
	return b.writeNodeMVCCHeadInTxn(txn, id, version, false)
}

type edgeMVCCBootstrapKind struct{}

func (edgeMVCCBootstrapKind) entityKeyspacePrefix() byte { return prefixEdge }

func (edgeMVCCBootstrapKind) decodeBody(b *BadgerEngine, txn *badger.Txn, data []byte, id EdgeID) (*Edge, bool, error) {
	edge, err := b.decodeEdgeBodyWithID(txn, namespaceForEdgeID(id), data, id)
	if err != nil || edge == nil {
		return edge, edge == nil, err
	}
	edge.ID = id
	return edge, false, nil
}

func (edgeMVCCBootstrapKind) entityIsNil(edge *Edge) bool { return edge == nil }

func (edgeMVCCBootstrapKind) entityID(edge *Edge) EdgeID { return edge.ID }

func (edgeMVCCBootstrapKind) entityNamespace(edge *Edge) string {
	return namespaceForEdgeID(edge.ID)
}

func (edgeMVCCBootstrapKind) entityTimes(edge *Edge) (time.Time, time.Time) {
	return edge.CreatedAt, edge.UpdatedAt
}

func (edgeMVCCBootstrapKind) loadHead(b *BadgerEngine, txn *badger.Txn, id EdgeID) (MVCCHead, error) {
	return b.loadEdgeMVCCHeadInTxn(txn, id)
}

func (edgeMVCCBootstrapKind) writeHead(b *BadgerEngine, txn *badger.Txn, id EdgeID, version MVCCVersion) error {
	return b.writeEdgeMVCCHeadInTxn(txn, id, version, false)
}

func bootstrapMVCCFromCurrentState[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, ctx context.Context) error {
	var kind M
	start := []byte{kind.entityKeyspacePrefix()}
	for {
		batch, lastScanned, reachedEnd, err := collectMVCCPendingBootstrapBatch[E, ID, M](b, ctx, start, mvccRebuildScanBatchSize)
		if err != nil {
			return err
		}
		if len(batch) > 0 {
			if err := applyMVCCBootstrapBatch[E, ID, M](b, ctx, batch); err != nil {
				return err
			}
		}
		if reachedEnd {
			return nil
		}
		start = nextScanStart(lastScanned)
	}
}

func collectMVCCBootstrapBatch[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, ctx context.Context, start []byte, limit int) ([]E, []byte, bool, error) {
	return collectMVCCBootstrapBatchWithMode[E, ID, M](b, ctx, start, limit, false)
}

// The adjacency migration needs every body, while live-head reconciliation
// needs only bodies whose heads are missing or tombstoned. Both use the same
// bounded keyspace scan and body decoder.
func collectMVCCPendingBootstrapBatch[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, ctx context.Context, start []byte, limit int) ([]E, []byte, bool, error) {
	return collectMVCCBootstrapBatchWithMode[E, ID, M](b, ctx, start, limit, true)
}

func collectMVCCBootstrapBatchWithMode[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, ctx context.Context, start []byte, limit int, pendingOnly bool) ([]E, []byte, bool, error) {
	var kind M
	prefix := []byte{kind.entityKeyspacePrefix()}
	entities := make([]E, 0, util.SafePreallocCap(limit))
	var lastScanned []byte
	reachedEnd := true
	err := b.withView(func(txn *badger.Txn) error {
		opts := badgerIteratorOptions()
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		scanned := 0
		for it.Seek(start); it.ValidForPrefix(opts.Prefix); it.Next() {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			key := append([]byte(nil), it.Item().Key()...)
			if len(key) <= 1 {
				continue
			}
			lastScanned = key
			scanned++
			id := ID(key[1:])
			if pendingOnly {
				// A certified clean store needs only key/head reads. Decode
				// the body only when its head needs repair.
				pending, err := mvccBootstrapHeadPending[E, ID, M](b, txn, id)
				if err != nil {
					return err
				}
				if !pending {
					if scanned >= limit {
						reachedEnd = false
						break
					}
					continue
				}
			}
			var entity E
			var skip bool
			if err := it.Item().Value(func(val []byte) error {
				var decodeErr error
				entity, skip, decodeErr = kind.decodeBody(b, txn, val, id)
				return decodeErr
			}); err != nil {
				return err
			}
			if skip {
				if pendingOnly && scanned >= limit {
					reachedEnd = false
					break
				}
				continue
			}
			entities = append(entities, entity)
			if (pendingOnly && scanned >= limit) || (!pendingOnly && len(entities) >= limit) {
				reachedEnd = false
				break
			}
		}
		return nil
	})
	return entities, lastScanned, reachedEnd, err
}

func applyMVCCBootstrapBatch[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, ctx context.Context, entities []E) error {
	var kind M
	return b.withUpdate(ctx, updateRequest{scope: cacheWriteScope{known: true}, metadata: true}, func(txn *badger.Txn) error {
		for _, entity := range entities {
			if kind.entityIsNil(entity) {
				continue
			}
			id := kind.entityID(entity)
			pending, err := mvccBootstrapHeadPending[E, ID, M](b, txn, id)
			if err != nil {
				return err
			}
			if !pending {
				continue
			}
			if err := writeMVCCBootstrapHead[E, ID, M](b, ctx, txn, id, entity); err != nil {
				return err
			}
		}
		return nil
	})
}

// mvccBootstrapHeadPending reports whether the bootstrap must write a live
// entity's head: none exists yet, or the stored head reports the entity as
// deleted. A stored body is the entity's current state, so a tombstoned head
// beside it is stale; keeping it would let pruning reclaim the recreated
// entity's identity, removing the ID dictionary entry that its compact
// relationship bodies address.
func mvccBootstrapHeadPending[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, txn *badger.Txn, id ID) (bool, error) {
	var kind M
	head, err := kind.loadHead(b, txn, id)
	switch {
	case errors.Is(err, ErrNotFound):
		return true, nil
	case err != nil:
		return false, err
	}
	return head.Tombstoned, nil
}

// writeMVCCBootstrapHead seeds one entity's head after the caller has
// established that no head exists, or that the stored head reports the live
// body as deleted. Version allocation keeps the existing per-namespace
// sequence and the body's timestamps.
func writeMVCCBootstrapHead[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, ctx context.Context, txn *badger.Txn, id ID, entity E) error {
	var kind M
	createdAt, updatedAt := kind.entityTimes(entity)
	version, err := b.allocateHistoricalMVCCVersion(ctx, txn, kind.entityNamespace(entity), mvccBootstrapTime(createdAt, updatedAt))
	if err != nil {
		return err
	}
	return kind.writeHead(b, txn, id, version)
}

// bootstrapMVCCFromCurrentStateInTxn is the single-transaction form used by
// callers that already own a write transaction. It keeps the head-repair
// decision before body decoding, matching the batched collector's skip
// behavior without opening a second transaction.
func bootstrapMVCCFromCurrentStateInTxn[E any, ID ~string, M mvccBootstrapKind[E, ID]](b *BadgerEngine, txn *badger.Txn) error {
	var kind M
	opts := badgerIteratorOptions()
	opts.Prefix = []byte{kind.entityKeyspacePrefix()}
	it := txn.NewIterator(opts)
	defer it.Close()
	for it.Rewind(); it.Valid(); it.Next() {
		key := append([]byte(nil), it.Item().Key()...)
		if len(key) <= 1 {
			continue
		}
		id := ID(key[1:])
		pending, err := mvccBootstrapHeadPending[E, ID, M](b, txn, id)
		if err != nil {
			return err
		}
		if !pending {
			continue
		}
		var entity E
		var skip bool
		if err := it.Item().Value(func(val []byte) error {
			var decodeErr error
			entity, skip, decodeErr = kind.decodeBody(b, txn, val, id)
			return decodeErr
		}); err != nil {
			return err
		}
		if skip {
			continue
		}
		if err := writeMVCCBootstrapHead[E, ID, M](b, context.Background(), txn, id, entity); err != nil {
			return err
		}
	}
	return nil
}

// pruneMVCCKeyspaceInTxn is the kernel that decides which version records of
// the logical keys under prefix go. Besides the retention rules it never
// deletes a record that any registered reader of the key's database sees
// (readers.keepFrom), and never reclaims a tombstoned identity while such a
// reader exists. nil readers means no reader is registered.
//
// It deletes up to limit version records (no bound if limit <= 0), plus the
// final tombstone marker of an entity it reclaims; more reports that records
// it would delete remain. A key's deletions are always
// its oldest records, so the floor it then writes is the oldest record left,
// and a later call decides the rest again from what is stored then.
func (b *BadgerEngine) pruneMVCCKeyspaceInTxn(ctx context.Context, txn *badger.Txn, prefix []byte, opts MVCCPruneOptions, readers *mvccPruneReaders, limit int) (int64, bool, error) {
	optsIter := badgerIteratorOptions()
	optsIter.Prefix = prefix
	it := txn.NewIterator(optsIter)
	defer it.Close()

	type versionKey struct {
		size       int64
		logical    []byte
		full       []byte
		version    MVCCVersion
		tombstoned bool
	}

	currentGroup := make([]versionKey, 0)
	var currentLogical []byte
	var deleted int64
	more := false
	// room reports whether this call may delete one more version record.
	room := func() bool { return limit <= 0 || deleted < int64(limit) }
	protectedAfter := time.Time{}
	if opts.MinRetentionAge > 0 {
		protectedAfter = time.Now().UTC().Add(-opts.MinRetentionAge)
	}
	flush := func() error {
		if len(currentGroup) == 0 {
			currentGroup = currentGroup[:0]
			return nil
		}
		deletedBefore := deleted
		hasExternalHead := len(currentGroup[0].logical) == 1+8
		var head MVCCHead
		if hasExternalHead {
			var err error
			head, err = b.loadMVCCHeadForLogicalKeyInTxn(txn, currentGroup[0].logical)
			if err != nil {
				if err != ErrNotFound {
					return err
				}
				latest := currentGroup[len(currentGroup)-1]
				head = MVCCHead{Version: latest.version, Tombstoned: latest.tombstoned, FloorVersion: latest.version}
			}
		} else {
			latest := currentGroup[len(currentGroup)-1]
			head = MVCCHead{Version: latest.version, Tombstoned: latest.tombstoned, FloorVersion: latest.version}
		}

		readerKeep, hasReader := len(currentGroup), false
		if readers != nil && readers.any {
			records := make([]MVCCVersion, len(currentGroup))
			for i := range currentGroup {
				records[i] = currentGroup[i].version
			}
			readerKeep, hasReader = readers.keepFrom(b, currentGroup[0].logical, records, head.Version)
		}

		if head.Tombstoned && !hasReader && protectedAfter.IsZero() {
			for _, entry := range currentGroup {
				if entry.version.Compare(head.Version) == 0 {
					continue
				}
				if !room() {
					// The rest of this key's records go in a later call;
					// entry is the oldest record left.
					more = true
					if hasExternalHead && deleted > deletedBefore {
						b.markMVCCFloorKey(currentGroup[0].logical)
						if err := txn.Set(mvccPruneFloorKey(currentGroup[0].logical), encodeMVCCSortVersion(entry.version)); err != nil {
							return err
						}
					}
					currentGroup = currentGroup[:0]
					return nil
				}
				if err := txn.Delete(entry.full); err != nil {
					return err
				}
				deleted++
				if readers != nil {
					readers.freed += entry.size
				}
			}
			// Also drop the tombstone marker + head + dict entry so the
			// numID is fully reclaimable. This runs only when retention
			// is not being requested (opts.MaxVersionsPerKey == 0 or the
			// group is already at one tombstone marker).
			if opts.MaxVersionsPerKey <= 0 {
				// Delete the tombstone marker (head.Version entry).
				for _, entry := range currentGroup {
					if entry.version.Compare(head.Version) == 0 {
						if err := txn.Delete(entry.full); err != nil {
							return err
						}
						deleted++
						if readers != nil {
							readers.freed += entry.size
						}
						break
					}
				}
				// Delete the MVCC head itself, drop the dict entry, and
				// push the numID onto the debounced freelist so future
				// allocations can recycle it after the TTL window.
				if hasExternalHead {
					logical := currentGroup[0].logical
					switch logical[0] {
					case prefixMVCCNode:
						numID := binary.BigEndian.Uint64(logical[1:])
						if err := txn.Delete(mvccPruneFloorKey(logical)); err != nil {
							return err
						}
						if err := txn.Delete(mvccNodeHeadKey(numID)); err != nil {
							return err
						}
						if err := deleteIDEntryInTxn(txn, &b.idDict.nodes, nodeForwardShard, nodeReverseShard, nodeIDForwardKey, prefixIDDictNodeReverse, NodeID(""), numID, idPairByNumber); err != nil {
							return err
						}
						if err := b.idDict.pushFreeNodeInTxn(txn, numID); err != nil {
							return err
						}
					case prefixMVCCEdge:
						numID := binary.BigEndian.Uint64(logical[1:])
						if err := txn.Delete(mvccPruneFloorKey(logical)); err != nil {
							return err
						}
						if err := txn.Delete(mvccEdgeHeadKey(numID)); err != nil {
							return err
						}
						if err := deleteIDEntryInTxn(txn, &b.idDict.edges, edgeForwardShard, edgeReverseShard, edgeIDForwardKey, prefixIDDictEdgeReverse, EdgeID(""), numID, idPairByNumber); err != nil {
							return err
						}
						if err := b.idDict.pushFreeEdgeInTxn(txn, numID); err != nil {
							return err
						}
					}
				}
				currentGroup = currentGroup[:0]
				return nil
			}
			if hasExternalHead && deleted > deletedBefore {
				b.markMVCCFloorKey(currentGroup[0].logical)
				if err := txn.Set(mvccPruneFloorKey(currentGroup[0].logical), encodeMVCCSortVersion(head.Version)); err != nil {
					return err
				}
			}
			currentGroup = currentGroup[:0]
			return nil
		}

		// headInGroup is true when the current head version has a
		// matching record in the version keyspace. Post-refactor this
		// is no longer guaranteed — the live body lives at the primary
		// key and the version keyspace holds only archived predecessors
		// (plus tombstone markers on delete).
		headInGroup := false
		for i := range currentGroup {
			if currentGroup[i].version.Compare(head.Version) == 0 {
				headInGroup = true
				break
			}
		}

		if len(currentGroup) <= 1 && headInGroup {
			currentGroup = currentGroup[:0]
			return nil
		}

		keepHistorical := opts.MaxVersionsPerKey
		// maxDeleteIndex bounds the range of entries eligible for
		// deletion. When the head IS in the group, the last entry is
		// the head (never delete it here). When the head is NOT in the
		// group (post-refactor head-only or head-only-plus-archives),
		// every entry is historical and eligible.
		maxDeleteIndex := len(currentGroup)
		if headInGroup {
			maxDeleteIndex = len(currentGroup) - 1
		}
		retainFrom := maxDeleteIndex - keepHistorical
		if retainFrom < 0 {
			retainFrom = 0
		}
		if hasReader {
			// Charge only records that this pass would otherwise remove.
			// Without a TTL, reclamation drops all predecessors but keeps
			// the marker when a positive version count is requested.
			start, end := readerKeep, retainFrom
			if head.Tombstoned && protectedAfter.IsZero() {
				end = maxDeleteIndex
				if opts.MaxVersionsPerKey <= 0 {
					end = len(currentGroup)
				}
				start = min(readerKeep, retainFrom)
			}
			for i := start; i < end; i++ {
				entry := currentGroup[i]
				if protectedAfter.IsZero() || !entry.version.CommitTimestamp.After(protectedAfter) {
					readers.pinned += entry.size
				}
			}
		}
		if readerKeep < retainFrom {
			// Keep every record a registered reader sees, and everything
			// newer; older records are invisible to every reader
			// (mvccPruneReaders.keepFrom).
			retainFrom = readerKeep
		}
		floorVersion := MVCCVersion{}
		groupDeleted := false
		for i := 0; i < maxDeleteIndex; i++ {
			if currentGroup[i].version.Compare(head.Version) == 0 {
				if floorVersion.IsZero() {
					floorVersion = currentGroup[i].version
				}
				continue
			}
			if i >= retainFrom {
				if floorVersion.IsZero() {
					floorVersion = currentGroup[i].version
				}
				continue
			}
			if !protectedAfter.IsZero() && currentGroup[i].version.CommitTimestamp.After(protectedAfter) {
				if floorVersion.IsZero() {
					floorVersion = currentGroup[i].version
				}
				continue
			}
			if !room() {
				// The rest of this key's records go in a later call; this
				// one is the oldest record left.
				more = true
				if floorVersion.IsZero() {
					floorVersion = currentGroup[i].version
				}
				break
			}
			if err := txn.Delete(currentGroup[i].full); err != nil {
				return err
			}
			deleted++
			if readers != nil {
				readers.freed += currentGroup[i].size
			}
			groupDeleted = true
		}
		if floorVersion.IsZero() {
			floorVersion = head.Version
		}
		if hasExternalHead && groupDeleted {
			b.markMVCCFloorKey(currentGroup[0].logical)
			if err := txn.Set(mvccPruneFloorKey(currentGroup[0].logical), encodeMVCCSortVersion(floorVersion)); err != nil {
				return err
			}
		}
		currentGroup = currentGroup[:0]
		return nil
	}

	for it.Rewind(); it.Valid(); it.Next() {
		select {
		case <-ctx.Done():
			return 0, false, ctx.Err()
		default:
		}
		key := append([]byte(nil), it.Item().Key()...)
		logical, version, err := extractMVCCLogicalKeyAndVersion(key)
		if err != nil {
			return 0, false, err
		}
		tombstoned, err := mvccItemTombstoned(prefix[0], it.Item())
		if err != nil {
			return 0, false, err
		}
		if currentLogical != nil && !bytes.Equal(currentLogical, logical) {
			if err := flush(); err != nil {
				return 0, false, err
			}
			if more {
				return deleted, true, nil
			}
		}
		currentLogical = logical
		entry := versionKey{logical: logical, full: key, version: version, tombstoned: tombstoned}
		if readers != nil && (readers.any || opts.Stats != nil) {
			entry.size = int64(it.Item().ValueSize())
		}
		currentGroup = append(currentGroup, entry)
	}
	if err := flush(); err != nil {
		return 0, false, err
	}
	return deleted, more, nil
}

func (b *BadgerEngine) loadMVCCHeadForLogicalKeyInTxn(txn *badger.Txn, logical []byte) (MVCCHead, error) {
	if len(logical) != 1+8 {
		return MVCCHead{}, ErrInvalidData
	}
	numID := binary.BigEndian.Uint64(logical[1:])
	switch logical[0] {
	case prefixMVCCNode:
		headKey := mvccNodeHeadKey(numID)
		item, err := txn.Get(headKey)
		if err == badger.ErrKeyNotFound {
			return MVCCHead{}, ErrNotFound
		}
		if err != nil {
			return MVCCHead{}, err
		}
		var head MVCCHead
		err = item.Value(func(val []byte) error {
			var decodeErr error
			head, decodeErr = decodeMVCCHead(val)
			return decodeErr
		})
		return head, err
	case prefixMVCCEdge:
		headKey := mvccEdgeHeadKey(numID)
		item, err := txn.Get(headKey)
		if err == badger.ErrKeyNotFound {
			return MVCCHead{}, ErrNotFound
		}
		if err != nil {
			return MVCCHead{}, err
		}
		var head MVCCHead
		err = item.Value(func(val []byte) error {
			var decodeErr error
			head, decodeErr = decodeMVCCHead(val)
			return decodeErr
		})
		return head, err
	default:
		return MVCCHead{}, fmt.Errorf("unknown mvcc logical key prefix: %x", logical[0])
	}
}

func (b *BadgerEngine) writeMVCCHeadForLogicalKeyInTxn(txn *badger.Txn, logical []byte, version MVCCVersion, tombstoned bool, floorVersion MVCCVersion) error {
	if len(logical) != 1+8 {
		return ErrInvalidData
	}
	numID := binary.BigEndian.Uint64(logical[1:])
	encoded, err := encodeMVCCHead(MVCCHead{Version: version, Tombstoned: tombstoned, FloorVersion: floorVersion})
	if err != nil {
		return err
	}
	switch logical[0] {
	case prefixMVCCNode:
		return txn.Set(mvccNodeHeadKey(numID), encoded)
	case prefixMVCCEdge:
		return txn.Set(mvccEdgeHeadKey(numID), encoded)
	default:
		return fmt.Errorf("unknown mvcc logical key prefix: %x", logical[0])
	}
}

func mvccBootstrapTime(createdAt, updatedAt time.Time) time.Time {
	if !updatedAt.IsZero() {
		return updatedAt.UTC()
	}
	if !createdAt.IsZero() {
		return createdAt.UTC()
	}
	return time.Now().UTC()
}

// ----- Plan 04-04-01 RISK-2: read-only accessors for observability D-15b ---
//
// PinnedBytes / OldestReaderAgeSeconds / ActiveReaders are pure-read
// accessors used by the observability MVCC bag's GaugeFunc callbacks
// (pkg/observability/catalog_mvcc.go). They satisfy the MVCCProbe interface
// declared next to NewMVCCMetrics — D-02d leaf-package boundary preserved
// because pkg/observability never imports pkg/storage; the engine here
// merely satisfies an interface that the observability layer declares.
//
// Concurrency: each method either reads an atomic counter or takes the
// existing reader-registry RWMutex via the lifecycle controller's
// SnapshotReaderRegistry. No new lock surface is introduced; all three
// methods are safe to call concurrently with reader open/close and with
// each other.
//
// Fallback path (no lifecycle controller wired): the engine tracks an
// atomic counter only. PinnedBytes returns 0 (no per-reader byte
// accounting in fallback); OldestReaderAgeSeconds returns 0 (no per-reader
// StartTime tracked in fallback); ActiveReaders returns the atomic count.
// Per RESEARCH RISK-2 the GaugeFunc callbacks tolerate 0 — the metric
// surface is what matters, not numeric fidelity in the unconfigured path.

// ActiveReaders returns the count of currently-open MVCC reader snapshots.
// Always non-nil; returns 0 when the engine has no active readers.
//
// Plan 04-04-01 RISK-2 fix — used by the observability MVCC bag's
// active_readers GaugeFunc callback.
func (b *BadgerEngine) ActiveReaders() int64 {
	b.mu.RLock()
	controller := b.lifecycleController
	b.mu.RUnlock()
	if controller != nil {
		if reg := controller.ReaderRegistry(); reg != nil {
			return reg.ActiveCount()
		}
	}
	return b.activeMVCCSnapshotReaders.Load()
}

// PinnedBytes estimates the stored history bytes retained solely for readers
// during the last completed prune traversal. It returns zero without a controller.
func (b *BadgerEngine) PinnedBytes() int64 {
	b.mu.RLock()
	controller := b.lifecycleController
	b.mu.RUnlock()
	if controller == nil {
		return 0
	}
	// Optional accessor: not every controller implementation tracks bytes.
	// We probe via the optional interface to avoid coupling the storage
	// types.go MVCCLifecycleController surface to a metric-only accessor.
	if probe, ok := controller.(interface{ PinnedBytes() int64 }); ok {
		return probe.PinnedBytes()
	}
	return 0
}

// OldestReaderAgeSeconds returns the wall-clock age (in seconds) of the
// oldest still-open MVCC reader snapshot. Returns 0 when no readers are
// active or no controller is wired (atomic-counter fallback does not
// track per-reader StartTime).
//
// Plan 04-04-01 RISK-2 fix — used by the observability MVCC bag's
// oldest_reader_age_seconds GaugeFunc callback.
func (b *BadgerEngine) OldestReaderAgeSeconds() float64 {
	b.mu.RLock()
	controller := b.lifecycleController
	b.mu.RUnlock()
	if controller == nil {
		return 0
	}
	// Probe via optional interface: the lifecycle.ReaderRegistry exposes
	// OldestReaderAge(); the observability layer wants seconds as float64.
	type ageProvider interface{ OldestReaderAge() time.Duration }
	if probe, ok := controller.(ageProvider); ok {
		return probe.OldestReaderAge().Seconds()
	}
	if reg := controller.ReaderRegistry(); reg != nil {
		if probe, ok := reg.(ageProvider); ok {
			return probe.OldestReaderAge().Seconds()
		}
	}
	return 0
}
