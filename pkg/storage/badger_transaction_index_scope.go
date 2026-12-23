package storage

import (
	"context"
	"errors"
	"slices"

	"github.com/dgraph-io/badger/v4"
)

// An index repair uses the transaction's original physical cut. A caller
// asking the snapshot reader for an older logical version must instead use
// the historical scan, even if no physical write followed BEGIN.
func (tx *BadgerTransaction) indexReadVersionAtPinnedCut() bool {
	if begin, ok := tx.beginSnapshot[tx.namespace]; ok {
		return tx.readTS.Compare(begin) == 0
	}
	return tx.readTS.CommitSequence == 0 && tx.readTS.CommitTimestamp.Equal(tx.StartTime.UTC())
}

type indexChangeRequest uint8

const (
	indexChangeNodes indexChangeRequest = 1 << iota
	indexChangeEdges
)

// snapshotIndexChanges captures the physical writer scopes after an index
// read. It returns the IDs whose historical bodies might restore a posting
// the current index retired. Node and edge changes are retained separately
// from bounded cache-revocation floors: an open transaction keeps the changed identities
// newer than its physical cut, including one cut whose reservation overlaps
// BEGIN, so unrelated cache coarsening cannot force a scan. complete is false
// only when a retained scope is known to be missing for this transaction's
// cut. Caller holds tx.mu.
func (tx *BadgerTransaction) snapshotIndexChanges(ctx context.Context, request indexChangeRequest) ([]NodeID, []EdgeID, bool, error) {
	state := &tx.engine.durableCaches
	state.mu.Lock()
	floor := max(state.indexPrunedThrough, state.indexUncertainThrough)
	if tx.badgerReadTs < floor {
		state.mu.Unlock()
		return nil, nil, false, nil
	}
	wantNodes := request&indexChangeNodes != 0
	wantEdges := request&indexChangeEdges != 0
	var nodesGeneration, edgesGeneration uint64
	if wantNodes {
		nodesGeneration = state.indexNodesGeneration
	}
	if wantEdges {
		edgesGeneration = state.indexEdgesGeneration
	}
	if tx.indexDeltaValid && tx.indexDeltaAll == floor && tx.indexDeltaNodeGeneration == nodesGeneration && tx.indexDeltaEdgeGeneration == edgesGeneration &&
		tx.indexDeltaReadTs == tx.badgerReadTs && tx.indexDeltaKind == uint8(request) {
		state.mu.Unlock()
		return tx.indexDeltaNodes, tx.indexDeltaEdges, true, ctx.Err()
	}
	inflight := tx.inflightAtBegin != nil
	nodes, edges := state.collectIndexChangesLocked(tx.badgerReadTs, tx.namespace, inflight, wantNodes, wantEdges)
	state.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, false, err
	}
	slices.Sort(nodes)
	slices.Sort(edges)
	remember := func() {
		tx.indexDeltaValid, tx.indexDeltaAll, tx.indexDeltaNodeGeneration, tx.indexDeltaEdgeGeneration, tx.indexDeltaReadTs, tx.indexDeltaKind = true, floor, nodesGeneration, edgesGeneration, tx.badgerReadTs, uint8(request)
		tx.indexDeltaNodes, tx.indexDeltaEdges = nodes, edges
	}
	remember()
	return nodes, edges, true, nil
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
