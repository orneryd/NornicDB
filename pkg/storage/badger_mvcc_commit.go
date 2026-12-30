package storage

import (
	"context"
	"github.com/orneryd/hbdb"
)

// writeMVCCHeadInTxn writes one entity kind's head, carrying an existing
// FloorVersion forward via a fresh read transaction so the lookup stays out
// of the user txn's SSI read set (see the docs/plans consumer-pinned-error
// contract rationale). The type arguments select the node or edge key
// lookups; the node and edge head writers are one implementation.
func writeMVCCHeadInTxn[KL mvccHeadKeyLookup, KW mvccHeadKeyWriter](b *BadgerEngine, txn *badger.Txn, id string, version MVCCVersion, tombstoned bool) error {
	floorVersion := version
	if existing, err := loadMVCCHead[KL](b, id); err == nil {
		floorVersion = existing.FloorVersion
	} else if err != ErrNotFound {
		return err
	}
	return writeMVCCHeadWithFloorInTxn[KW](b, txn, id, version, tombstoned, floorVersion)
}

// archiveNodeBodyInTxn writes a known node body to mvccNodeVersionKey(id,
// atVersion). Used by the delete path where the caller already has the old
// body in memory — avoids re-reading the primary key.
func (b *BadgerEngine) archiveNodeBodyInTxn(txn kvWriter, id NodeID, body *Node, atVersion MVCCVersion) error {
	if body == nil {
		return nil
	}
	return archiveMVCCBodyInTxn[*Node, nodeMVCCVersionKeyer](b, txn, string(id), body, atVersion, encodeMVCCNodeRecord)
}

// archiveEdgeBodyInTxn is the edge analogue of archiveNodeBodyInTxn.
func (b *BadgerEngine) archiveEdgeBodyInTxn(txn kvWriter, id EdgeID, body *Edge, atVersion MVCCVersion) error {
	if body == nil {
		return nil
	}
	return archiveMVCCBodyInTxn[*Edge, edgeMVCCVersionKeyer](b, txn, string(id), body, atVersion, encodeMVCCEdgeRecord)
}

// archiveMVCCBodyInTxn archives one entity kind's superseded body at
// atVersion, unless history is not needed or the version is already
// archived (staged writes included). The node and edge archivers are this
// one implementation.
func archiveMVCCBodyInTxn[R any, K mvccVersionKeyer](b *BadgerEngine, txn kvWriter, id string, body R, atVersion MVCCVersion, encode func(R, bool) ([]byte, error)) error {
	if measure, ok := txn.(*storeValueMeasure); ok {
		// Commit admission measures the record instead of writing it
		// (measureSupersededHistory): it encodes body with the same encoder
		// and skips the two checks below, whether history is needed and
		// whether the version is already archived.
		encoded, err := encode(body, false)
		if err != nil {
			return err
		}
		return measure.Set(nil, encoded)
	}
	if !b.mustArchiveForHistory() {
		return nil
	}
	var keyer K
	if existing := keyer.versionKeyLookup(b, id, atVersion); existing != nil {
		if has, err := kvHas(txn, existing); err != nil || has {
			return err
		}
	}
	return writeMVCCVersionInTxn[R, K](b, txn, id, body, false, atVersion, encode)
}

// mvccCommitMaterialization is one request to materialize a prepared commit
// frame: the frame, the version it commits at, and the batch writer it writes
// through. staged marks a write-behind generation, whose materialization heads
// and archives against the previous staged head instead of the externally
// published one.
type mvccCommitMaterialization struct {
	writer  *batchWriter
	version MVCCVersion
	frame   commitFrame
	staged  bool
}

// materializeMVCCCommit writes MVCC head metadata for every committed
// operation. Post-refactor invariant: primary keys (nodeKey/edgeKey) hold
// the current head body; historical bodies live only at mvccVersionKey for
// the version they were superseded at. This function stores only heads on
// the create path, and archives op.OldNode / op.OldEdge into a version
// record on update/delete (gated on retentionRetainsHistory). No-op arcs
// vanish when the engine runs head-only retention — the common case.
//
// It materializes one prepared frame: the frame's own folded states select
// every entity's committed predecessor and final image, and its operations
// order the units. It never folds the operations again; the frame's owner
// prepared them once for every consumer of that same frame (its publication
// included).
//
// Each entity's writes are one unit written through the request's writer, so
// a commit larger than one Badger batch moves to the next batch between units
// (#703). A node deletion's relationships are units of their own, so deleting
// a node with any number of relationships fits. A unit repeated in a new
// batch after it did not fit writes the same keys and values again.
func (b *BadgerEngine) materializeMVCCCommit(ctx context.Context, request mvccCommitMaterialization) error {
	w, version, frame, staged := request.writer, request.version, request.frame, request.staged
	heads := commitMVCCHeads{b: b, staged: staged}
	states, operations := frame.states, frame.ops
	// Bodies of edges created in this commit are already known. Reading their
	// nonexistent committed body during a cascade opens a Badger history
	// iterator per edge and repeatedly sorts the growing pending-write set.
	// Keep the operation-ordered body until deletion; it has no committed
	// predecessor to archive. Existing/replaced edges retain the normal reader.
	var createdEdgeBodies map[EdgeID]*Edge
	hasCascade := false
	for _, op := range operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(op.DeletedEdgeIDs) > 0 {
			hasCascade = true
			break
		}
	}
	// Archive superseded bodies when retention policy demands history OR
	// when an active snapshot reader needs to resolve the old version —
	// snapshot isolation must hold regardless of retention config.
	retainsHistory := b.mustArchiveForHistory()
	if staged && retainsHistory {
		heads.nodes = make(map[NodeID]commitMVCCHeadResult, len(states.nodes))
		heads.edges = make(map[EdgeID]commitMVCCHeadResult, len(states.edges))
		// All operations in this statement archive the same predecessor, even
		// when the statement updates the same entity repeatedly.
		for id := range states.nodes {
			if _, err := heads.node(w.txn, id); err != nil && err != ErrNotFound {
				return err
			}
		}
		// The fold carries a node delete's cascaded relationships too, so every
		// edge this statement archives has its committed head read here once.
		for id := range states.edges {
			if _, err := heads.edge(w.txn, id); err != nil && err != ErrNotFound {
				return err
			}
		}
	}
	for i := range operations {
		op := &operations[i]
		var err error
		switch op.Type {
		case OpCreateNode:
			if op.Node == nil {
				continue
			}
			err = w.write(ctx, func(txn *badger.Txn) error {
				// FreshID proves there is no head whose floor must
				// carry through a tombstone and recreate.
				if op.FreshID {
					return b.writeNodeMVCCHeadForFreshCreateInTxn(txn, op.Node.ID, version)
				}
				return heads.writeNode(txn, op.Node.ID, version, false)
			})
		case OpUpdateNode:
			if op.Node == nil {
				continue
			}
			err = w.write(ctx, func(txn *badger.Txn) error {
				var err error
				if retainsHistory {
					err = heads.archiveSuperseded(txn, txn, op, states, version)
				}
				if err == nil {
					err = heads.writeNode(txn, op.Node.ID, version, false)
				}
				return err
			})
		case OpDeleteNode:
			err = w.write(ctx, func(txn *badger.Txn) error {
				var err error
				if retainsHistory {
					err = heads.archiveSuperseded(txn, txn, op, states, version)
				}
				// Tombstone marker (tiny, no body) preserves delete semantics.
				if err == nil {
					err = b.writeNodeMVCCTombstoneInTxn(txn, op.NodeID, version)
				}
				if err == nil {
					err = heads.writeNode(txn, op.NodeID, version, true)
				}
				return err
			})
			for _, edgeID := range op.DeletedEdgeIDs {
				if err != nil {
					break
				}
				err = w.write(ctx, func(txn *badger.Txn) error {
					edge, fresh := createdEdgeBodies[edgeID]
					var err error
					if !fresh {
						// Only the shared physical frame can carry an early
						// fully validated primary. A new history obligation
						// still requires the canonical full body below.
						if !retainsHistory && !staged && b.writeBehind == nil {
							edge = states.cascadeIndexBefore.validatedPrimary(edgeID)
						}
						if edge == nil {
							edge, err = b.loadEdgeForAdjacencyTombstoneInTxn(txn, edgeID)
						}
					}
					if err == nil {
						err = b.writeEdgeAdjacencyDeltaInTxn(txn, edge, nil, version)
					}
					// Only existing edges have a predecessor to archive. Their
					// stored records are unchanged until buffered writes flush.
					if err == nil && retainsHistory && !fresh {
						err = heads.archiveEdge(txn, txn, edgeID, edge)
					} else if err == ErrNotFound {
						err = nil
					}
					if err == nil {
						err = b.writeEdgeMVCCTombstoneInTxn(txn, edgeID, version)
					}
					if err == nil {
						err = heads.writeEdge(txn, edgeID, version, true)
					}
					return err
				})
				delete(createdEdgeBodies, edgeID)
			}
		case OpCreateEdge:
			if op.Edge == nil {
				continue
			}
			if hasCascade && !op.ReplacesExisting {
				if createdEdgeBodies == nil {
					createdEdgeBodies = make(map[EdgeID]*Edge)
				}
				createdEdgeBodies[op.Edge.ID] = op.Edge
			}
			err = w.write(ctx, func(txn *badger.Txn) error {
				if err := b.writeEdgeAdjacencyDeltaInTxn(txn, nil, op.Edge, version); err != nil {
					return err
				}
				if op.FreshID {
					return b.writeEdgeMVCCHeadForFreshCreateInTxn(txn, op.Edge.ID, version)
				}
				return heads.writeEdge(txn, op.Edge.ID, version, false)
			})
		case OpUpdateEdge:
			if op.Edge == nil {
				continue
			}
			if _, fresh := createdEdgeBodies[op.Edge.ID]; fresh {
				createdEdgeBodies[op.Edge.ID] = op.Edge
			}
			err = w.write(ctx, func(txn *badger.Txn) error {
				var err error
				if op.OldEdge != nil && (op.OldEdge.StartNode != op.Edge.StartNode || op.OldEdge.EndNode != op.Edge.EndNode) {
					err = b.writeEdgeAdjacencyDeltaInTxn(txn, op.OldEdge, op.Edge, version)
				}
				if err == nil && retainsHistory {
					err = heads.archiveSuperseded(txn, txn, op, states, version)
				}
				if err == nil {
					err = heads.writeEdge(txn, op.Edge.ID, version, false)
				}
				return err
			})
		case OpDeleteEdge:
			delete(createdEdgeBodies, op.EdgeID)
			err = w.write(ctx, func(txn *badger.Txn) error {
				var err error
				if op.OldEdge != nil {
					err = b.writeEdgeAdjacencyDeltaInTxn(txn, op.OldEdge, nil, version)
				}
				if err == nil && retainsHistory {
					err = heads.archiveSuperseded(txn, txn, op, states, version)
				}
				// Tombstone marker preserves delete semantics.
				if err == nil {
					err = b.writeEdgeMVCCTombstoneInTxn(txn, op.EdgeID, version)
				}
				if err == nil {
					err = heads.writeEdge(txn, op.EdgeID, version, true)
				}
				return err
			})
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// archiveAtLiveHead archives an entity's superseded body, through archive,
// at the version its MVCC head records. A missing head (the entity is new)
// or a tombstoned one leaves nothing to archive. Every archive of a body an
// update or delete supersedes goes through it: the commit loop
// (materializeMVCCCommit) and a transaction's statement-time deletes.
func archiveAtLiveHead(head MVCCHead, headErr error, archive func(atVersion MVCCVersion) error) error {
	if headErr == ErrNotFound || (headErr == nil && head.Tombstoned) {
		return nil
	}
	if headErr != nil {
		return headErr
	}
	return archive(head.Version)
}

// archiveNodeAtCommittedHeadInTxn archives body, the node version an update
// or delete supersedes, at the node's committed head (archiveAtLiveHead).
// The head is read in a separate read transaction so the lookup stays out
// of the commit's conflict set; see writeNodeMVCCHeadInTxn.
func (b *BadgerEngine) archiveNodeAtCommittedHeadInTxn(txn kvWriter, id NodeID, body *Node) error {
	head, err := b.loadNodeMVCCHead(id)
	return archiveAtLiveHead(head, err, func(atVersion MVCCVersion) error {
		return b.archiveNodeBodyInTxn(txn, id, body, atVersion)
	})
}

// archiveNodeUpdateAtCommittedHeadInTxn archives old, the node version an
// update supersedes, at the node's committed head. next is the node's final
// state in the commit at nextVersion (nil when the commit deletes it); see
// archiveNodeUpdateBodyInTxn.
func (b *BadgerEngine) archiveNodeUpdateAtCommittedHeadInTxn(txn kvWriter, id NodeID, old, next *Node, nextVersion MVCCVersion) error {
	head, err := b.loadNodeMVCCHead(id)
	return archiveAtLiveHead(head, err, func(atVersion MVCCVersion) error {
		return b.archiveNodeUpdateBodyInTxn(txn, id, old, next, atVersion, nextVersion)
	})
}

// archiveEdgeUpdateAtCommittedHeadInTxn is the relationship analogue of
// archiveNodeUpdateAtCommittedHeadInTxn.
func (b *BadgerEngine) archiveEdgeUpdateAtCommittedHeadInTxn(txn kvWriter, id EdgeID, old, next *Edge, nextVersion MVCCVersion) error {
	head, err := b.loadEdgeMVCCHead(id)
	return archiveAtLiveHead(head, err, func(atVersion MVCCVersion) error {
		return b.archiveEdgeUpdateBodyInTxn(txn, id, old, next, atVersion, nextVersion)
	})
}

// commitEntityState keeps one entity's committed predecessor and final image
// together. A nil predecessor is creation (or a historical deletion
// without a captured body); a nil final image is deletion.
type commitEntityState[T any] struct {
	before, after T
}

// commitStates is shared by history, claims, indexes, pending views and cache
// publication, so every consumer agrees on the entity's publication unit.
type commitStates struct {
	nodes map[NodeID]commitEntityState[*Node]
	edges map[EdgeID]commitEntityState[*Edge]
	// cascadeIndexBefore is a commit-local equality projection, never a history body.
	cascadeIndexBefore *cascadeIndexProjection
	// version is the physical version the frame was committed at, set when
	// the frame is published.
	version uint64
}

// newCommitStates is the one before/final fold. Several acknowledged frames
// can share a physical publication boundary; consumers never select staged
// intermediate images independently. ctx is the frame's own lifetime: a
// cancelled caller selects no images and folds none.
func newCommitStates(ctx context.Context, operationFrames ...[]Operation) (commitStates, error) {
	return collectCommitStates(ctx, true, operationFrames...)
}

// collectCommitStates can omit relationship history for the uniqueness
// admission phase, which uses pending relationship heads directly.
func collectCommitStates(ctx context.Context, includeEdges bool, operationFrames ...[]Operation) (commitStates, error) {
	var states commitStates
	node := func(id NodeID, before, after *Node) (err error) {
		states.nodes, err = foldCommitEntity(ctx, states.nodes, id, before, after)
		return err
	}
	var edge func(EdgeID, *Edge, *Edge) error
	if includeEdges {
		edge = func(id EdgeID, before, after *Edge) (err error) {
			states.edges, err = foldCommitEntity(ctx, states.edges, id, before, after)
			return err
		}
	}
	for _, operations := range operationFrames {
		if err := visitCommitEntityImages(ctx, operations, node, edge); err != nil {
			return commitStates{}, err
		}
	}
	return states, nil
}

// visitCommitEntityImages walks the native publication order, including the
// relationship tombstones carried by a node deletion.
func visitCommitEntityImages(
	ctx context.Context, operations []Operation,
	node func(NodeID, *Node, *Node) error, edge func(EdgeID, *Edge, *Edge) error,
) error {
	for _, op := range operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		var err error
		switch {
		case (op.Type == OpCreateNode || op.Type == OpUpdateNode) && op.Node != nil:
			err = node(op.Node.ID, op.OldNode, op.Node)
		case op.Type == OpDeleteNode:
			err = node(op.NodeID, op.OldNode, nil)
			for i, id := range op.DeletedEdgeIDs {
				if edge == nil || err != nil {
					break
				}
				var previous *Edge
				if i < len(op.cascadeEdges) {
					previous = op.cascadeEdges[i]
				}
				err = edge(id, previous, nil)
			}
		case edge != nil && (op.Type == OpCreateEdge || op.Type == OpUpdateEdge) && op.Edge != nil:
			err = edge(op.Edge.ID, op.OldEdge, op.Edge)
		case edge != nil && op.Type == OpDeleteEdge:
			err = edge(op.EdgeID, op.OldEdge, nil)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// foldCommitEntity folds one operation into its entity's pair: the first
// operation keeps the committed predecessor, the last keeps the final image.
// ctx is the operation's own lifetime, so a cancelled frame folds nothing.
func foldCommitEntity[K comparable, T any](ctx context.Context, states map[K]commitEntityState[T], id K, before, after T) (map[K]commitEntityState[T], error) {
	if err := ctx.Err(); err != nil {
		return states, err
	}
	if states == nil {
		states = make(map[K]commitEntityState[T])
	}
	pair, seen := states[id]
	if !seen {
		pair.before = before
	}
	pair.after = after
	states[id] = pair
	return states, nil
}

// archiveEdgeAtCommittedHeadInTxn is the edge analogue of
// archiveNodeAtCommittedHeadInTxn.
func (b *BadgerEngine) archiveEdgeAtCommittedHeadInTxn(txn kvWriter, id EdgeID, body *Edge) error {
	head, err := b.loadEdgeMVCCHead(id)
	return archiveAtLiveHead(head, err, func(atVersion MVCCVersion) error {
		return b.archiveEdgeBodyInTxn(txn, id, body, atVersion)
	})
}

// Buffered generations contain several acknowledged commits in one Badger
// transaction. Their history and floor must read the previous staged head, not
// the older externally published head. Sync commits keep the fresh-view reads
// that deliberately avoid expanding the user's SSI conflict set.
type commitMVCCHeadResult struct {
	head MVCCHead
	err  error
}
type commitMVCCHeads struct {
	b      *BadgerEngine
	staged bool
	// measuring is set by commit admission (measureSupersededHistory): node and
	// edge then return a zero head without reading the store, and
	// archiveAtLiveHead archives at a zero head as at a live one.
	measuring bool
	nodes     map[NodeID]commitMVCCHeadResult
	edges     map[EdgeID]commitMVCCHeadResult
}

// archiveSuperseded writes to to the history record of the version that
// operation op supersedes, when it supersedes one: the committed predecessor
// (states) of an update or of a delete, as an update record or as a complete
// record. The commit writer calls it for each operation's own record, with
// the batch of the commit as to (materializeMVCCCommit); commit
// admission calls it before the journal with a writer that measures the
// record (measureSupersededHistory, NOR-412). The relationships a node delete
// removes are archived by separate calls to archiveEdge in both. txn reads
// the head of the entity.
func (h commitMVCCHeads) archiveSuperseded(txn *badger.Txn, to kvWriter, op *Operation, states commitStates, version MVCCVersion) error {
	switch op.Type {
	case OpUpdateNode:
		if op.Node == nil {
			return nil
		}
		if pair := states.nodes[op.Node.ID]; pair.before != nil {
			return h.archiveNodeUpdate(txn, to, op.Node.ID, pair.before, pair.after, version)
		}
	case OpDeleteNode:
		if old := states.nodes[op.NodeID].before; old != nil {
			return h.archiveNode(txn, to, op.NodeID, old)
		}
	case OpUpdateEdge:
		if op.Edge == nil {
			return nil
		}
		if pair := states.edges[op.Edge.ID]; pair.before != nil {
			return h.archiveEdgeUpdate(txn, to, op.Edge.ID, pair.before, pair.after, version)
		}
	case OpDeleteEdge:
		if old := states.edges[op.EdgeID].before; old != nil {
			return h.archiveEdge(txn, to, op.EdgeID, old)
		}
	}
	return nil
}

// measureSupersededHistory gives measure the history records the commit of
// operations can write: for each operation the record archiveSuperseded
// selects, and for each stored relationship a node delete removes its
// complete record. It measures them whether or not the commit writer will
// write them: the writer leaves a record out when history is not needed
// (mustArchiveForHistory), when the entity's head is missing or tombstoned,
// or when the version is already archived; the measurement applies none of
// these (NOR-412).
func (b *BadgerEngine) measureSupersededHistory(ctx context.Context, txn *badger.Txn, measure *storeValueMeasure, operations []Operation, states commitStates, removed func(*badger.Txn, EdgeID, ...compactEdgeProjection) (*Edge, error)) error {
	heads := commitMVCCHeads{b: b, measuring: true}
	// The commit's version is not known yet: the zero version stands in. An update record encodes it, so the written record's size can differ from the measured one.
	var version MVCCVersion
	for i := range operations {
		if err := ctx.Err(); err != nil {
			return err
		}
		op := &operations[i]
		if err := heads.archiveSuperseded(txn, measure, op, states, version); err != nil {
			return err
		}
		if op.Type != OpDeleteNode {
			continue
		}
		for _, edgeID := range op.DeletedEdgeIDs {
			// A relationship this commit created has no stored record, and
			// the writer archives none for it.
			edge, err := removed(txn, edgeID)
			if err == ErrNotFound {
				continue
			}
			if err != nil {
				return err
			}
			if err := heads.archiveEdge(txn, measure, edgeID, edge); err != nil {
				return err
			}
		}
	}
	return nil
}

func (h commitMVCCHeads) node(txn *badger.Txn, id NodeID) (MVCCHead, error) {
	if h.measuring {
		return MVCCHead{}, nil
	}
	if h.staged {
		if found, ok := h.nodes[id]; ok {
			return found.head, found.err
		}
		head, err := h.b.loadNodeMVCCHeadInTxn(txn, id)
		if h.nodes != nil {
			h.nodes[id] = commitMVCCHeadResult{head, err}
		}
		return head, err
	}
	return h.b.loadNodeMVCCHead(id)
}
func (h commitMVCCHeads) edge(txn *badger.Txn, id EdgeID) (MVCCHead, error) {
	if h.measuring {
		return MVCCHead{}, nil
	}
	if h.staged {
		if found, ok := h.edges[id]; ok {
			return found.head, found.err
		}
		head, err := h.b.loadEdgeMVCCHeadInTxn(txn, id)
		if h.edges != nil {
			h.edges[id] = commitMVCCHeadResult{head, err}
		}
		return head, err
	}
	return h.b.loadEdgeMVCCHead(id)
}
func (h commitMVCCHeads) archiveNode(txn *badger.Txn, to kvWriter, id NodeID, body *Node) error {
	head, err := h.node(txn, id)
	return archiveAtLiveHead(head, err, func(v MVCCVersion) error { return h.b.archiveNodeBodyInTxn(to, id, body, v) })
}
func (h commitMVCCHeads) archiveEdge(txn *badger.Txn, to kvWriter, id EdgeID, body *Edge) error {
	head, err := h.edge(txn, id)
	return archiveAtLiveHead(head, err, func(v MVCCVersion) error { return h.b.archiveEdgeBodyInTxn(to, id, body, v) })
}
func (h commitMVCCHeads) archiveNodeUpdate(txn *badger.Txn, to kvWriter, id NodeID, old, next *Node, version MVCCVersion) error {
	head, err := h.node(txn, id)
	return archiveAtLiveHead(head, err, func(v MVCCVersion) error { return h.b.archiveNodeUpdateBodyInTxn(to, id, old, next, v, version) })
}
func (h commitMVCCHeads) archiveEdgeUpdate(txn *badger.Txn, to kvWriter, id EdgeID, old, next *Edge, version MVCCVersion) error {
	head, err := h.edge(txn, id)
	return archiveAtLiveHead(head, err, func(v MVCCVersion) error { return h.b.archiveEdgeUpdateBodyInTxn(to, id, old, next, v, version) })
}
func (h commitMVCCHeads) writeNode(txn *badger.Txn, id NodeID, version MVCCVersion, deleted bool) error {
	if !h.staged {
		return h.b.writeNodeMVCCHeadInTxn(txn, id, version, deleted)
	}
	head, err := h.node(txn, id)
	floor := version
	if err == nil {
		floor = head.FloorVersion
	} else if err != ErrNotFound {
		return err
	}
	return h.b.writeNodeMVCCHeadWithFloorInTxn(txn, id, version, deleted, floor)
}
func (h commitMVCCHeads) writeEdge(txn *badger.Txn, id EdgeID, version MVCCVersion, deleted bool) error {
	if !h.staged {
		return h.b.writeEdgeMVCCHeadInTxn(txn, id, version, deleted)
	}
	head, err := h.edge(txn, id)
	floor := version
	if err == nil {
		floor = head.FloorVersion
	} else if err != ErrNotFound {
		return err
	}
	return h.b.writeEdgeMVCCHeadWithFloorInTxn(txn, id, version, deleted, floor)
}

// writeNodeMVCCHeadForFreshCreateInTxn skips the pre-read that carries an
// existing FloorVersion forward. Callers must only invoke this for brand-new
// IDs where no prior head can exist (OpCreateNode in the commit loop). For a
// fresh entity the floor == the current version. Halves the Badger op count
// on create-heavy workloads (one Set instead of one Get + one Set per entity).
func (b *BadgerEngine) writeNodeMVCCHeadForFreshCreateInTxn(txn *badger.Txn, id NodeID, version MVCCVersion) error {
	return b.writeNodeMVCCHeadWithFloorInTxn(txn, id, version, false, version)
}
