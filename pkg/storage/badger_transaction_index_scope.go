package storage

import (
	"context"
	"errors"
	"slices"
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
			// A coarsening concurrent with the proof invalidates it. All
			// physical commits after this cut advance the floor above readTs.
			state.mu.Lock()
			complete := state.all == all
			state.mu.Unlock()
			if complete {
				tx.indexScopeProven, tx.indexScopeProofAll, tx.indexScopeProofReadTs = true, all, tx.badgerReadTs
				remember()
			}
			return nodes, edges, complete, nil
		}
	}
	return nil, nil, false, nil
}
