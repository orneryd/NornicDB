package storage

import (
	"context"
	"errors"
	"slices"

	"github.com/dgraph-io/badger/v4"
)

type indexChangedEntity struct {
	node NodeID
	edge EdgeID
	ts   uint64
}

// An index repair uses the transaction's original physical cut. A caller
// asking the snapshot reader for an older logical version must instead use
// the historical scan, even if no physical write followed BEGIN.
func (tx *BadgerTransaction) indexReadVersionAtPinnedCut() bool {
	if begin, ok := tx.beginSnapshot[tx.namespace]; ok {
		return tx.readTS.Compare(begin) == 0
	}
	return tx.readTS.CommitSequence == 0 && tx.readTS.CommitTimestamp.Equal(tx.StartTime.UTC())
}

// snapshotIndexChanges captures the physical writer scopes after an index
// read. It returns the IDs whose historical bodies might restore a posting
// the current index retired. A coarse invalidation declines the repair. When
// BEGIN overlapped publication, an old coarse floor is safe only if every
// reservation in this namespace is represented by a retained physical scope.
// One head for a reserved commit proves its complete scope survived: a later
// coarsening would have advanced all beyond that head's physical timestamp.
// Caller holds tx.mu.
func (tx *BadgerTransaction) snapshotIndexChanges(ctx context.Context) ([]NodeID, []EdgeID, bool, error) {
	state := &tx.engine.durableCaches
	state.mu.Lock()
	all := state.all
	if all > tx.badgerReadTs {
		state.mu.Unlock()
		return nil, nil, false, nil
	}
	latest := state.latest
	if tx.indexDeltaValid && tx.indexDeltaAll == all && tx.indexDeltaLatest == latest && tx.indexDeltaReadTs == tx.badgerReadTs {
		state.mu.Unlock()
		return tx.indexDeltaNodes, tx.indexDeltaEdges, true, ctx.Err()
	}
	inflight := tx.inflightAtBegin != nil
	if !inflight && latest <= tx.badgerReadTs {
		state.mu.Unlock()
		return nil, nil, true, ctx.Err()
	}
	var nodes []NodeID
	var edges []EdgeID
	var candidates []indexChangedEntity
	for id, ts := range state.nodes {
		if namespaceForNodeID(id) == tx.namespace && (ts > tx.badgerReadTs || inflight) {
			nodes = append(nodes, id)
			if inflight && all != 0 {
				candidates = append(candidates, indexChangedEntity{node: id, ts: ts})
			}
		}
	}
	for id, ts := range state.edges {
		if namespaceForEdgeID(id) == tx.namespace && (ts > tx.badgerReadTs || inflight) {
			edges = append(edges, id)
			if inflight && all != 0 {
				candidates = append(candidates, indexChangedEntity{edge: id, ts: ts})
			}
		}
	}
	state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, false, err
	}
	slices.Sort(nodes)
	slices.Sort(edges)
	remember := func() {
		tx.indexDeltaValid, tx.indexDeltaAll, tx.indexDeltaLatest, tx.indexDeltaReadTs = true, all, latest, tx.badgerReadTs
		tx.indexDeltaNodes, tx.indexDeltaEdges = nodes, edges
	}
	if !inflight || all == 0 || (tx.indexScopeProven && tx.indexScopeProofAll == all && tx.indexScopeProofReadTs == tx.badgerReadTs) {
		remember()
		return nodes, edges, true, nil
	}
	required := make(map[uint64]struct{})
	for _, entry := range tx.inflightAtBegin.entries {
		if entry.namespace == tx.namespace {
			required[entry.sequence] = struct{}{}
		}
	}
	if len(required) == 0 {
		tx.indexScopeProven, tx.indexScopeProofAll, tx.indexScopeProofReadTs = true, all, tx.badgerReadTs
		remember()
		return nodes, edges, true, nil
	}
	finishProof := func() ([]NodeID, []EdgeID, bool, error) {
		// A coarsening concurrent with the proof invalidates it. All physical
		// commits after this cut advance the floor above readTs.
		state.mu.Lock()
		complete := state.all == all
		state.mu.Unlock()
		if complete {
			tx.indexScopeProven, tx.indexScopeProofAll, tx.indexScopeProofReadTs = true, all, tx.badgerReadTs
			remember()
		}
		return nodes, edges, complete, nil
	}
	// Recent scopes first: most overlapping commits have just reached their
	// physical boundary. The only readers here are for those rare BEGINs,
	// never the uncontended index path.
	slices.SortFunc(candidates, func(a, b indexChangedEntity) int {
		if a.ts > b.ts {
			return -1
		}
		if a.ts < b.ts {
			return 1
		}
		return 0
	})
	// The pinned physical cut may already contain a reserved commit while its
	// logical version is still unpublished. A later writer can replace its
	// current head before this lookup, so proving scope only from current
	// heads unnecessarily loses the index for the transaction's lifetime.
	// Read the head at BEGIN as well; the candidate ID is retained in the
	// durable scope and will be repaired against that same pinned cut.
	if err := tx.removePinnedIndexReservations(ctx, nodes, edges, required, false); err != nil {
		return nil, nil, false, err
	}
	if len(required) == 0 {
		return finishProof()
	}
	for _, candidate := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, nil, false, err
		}
		var head MVCCHead
		var err error
		if candidate.node != "" {
			head, err = tx.engine.GetNodeCurrentHead(ctx, candidate.node)
		} else {
			head, err = tx.engine.GetEdgeCurrentHead(ctx, candidate.edge)
		}
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, nil, false, err
		}
		delete(required, head.Version.CommitSequence)
		if len(required) == 0 {
			return finishProof()
		}
	}
	return nil, nil, false, nil
}

// removePinnedIndexReservations proves which reserved physical entity heads
// the transaction's own Badger cut already contains. A current head can be
// overwritten by a later writer; this pinned read never changes. Caller
// holds tx.mu and supplies the retained complete candidate scope. visibleOnly
// additionally requires each head to be inside the logical BEGIN boundary;
// the whole current index can be certified only under that stronger rule.
func (tx *BadgerTransaction) removePinnedIndexReservations(ctx context.Context, nodes []NodeID, edges []EdgeID, required map[uint64]struct{}, visibleOnly bool) error {
	if tx.snapshotTx == nil || len(required) == 0 {
		return nil
	}
	return tx.withSnapshotViewLocked(func(view *badger.Txn) error {
		for _, id := range nodes {
			if err := ctx.Err(); err != nil {
				return err
			}
			head, err := tx.engine.loadNodeMVCCHeadInTxn(view, id)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if !visibleOnly || !tx.snapshotIsolationConflict(head.Version) {
				delete(required, head.Version.CommitSequence)
			}
			if len(required) == 0 {
				return nil
			}
		}
		for _, id := range edges {
			if err := ctx.Err(); err != nil {
				return err
			}
			head, err := tx.engine.loadEdgeMVCCHeadInTxn(view, id)
			if errors.Is(err, ErrNotFound) {
				continue
			}
			if err != nil {
				return err
			}
			if !visibleOnly || !tx.snapshotIsolationConflict(head.Version) {
				delete(required, head.Version.CommitSequence)
			}
			if len(required) == 0 {
				return nil
			}
		}
		return nil
	})
}
