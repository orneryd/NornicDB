package storage

import (
	"context"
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
	if tx.indexDeltaValid && tx.indexDeltaAll == floor &&
		(!wantNodes || tx.indexDeltaNodeGeneration == nodesGeneration) &&
		(!wantEdges || tx.indexDeltaEdgeGeneration == edgesGeneration) &&
		tx.indexDeltaReadTs == tx.badgerReadTs && tx.indexDeltaKind&uint8(request) == uint8(request) {
		state.mu.Unlock()
		// Keep a complete family superset cached. A node-only repair between
		// repeated node+edge reservation proofs must not evict that same cut.
		var nodes []NodeID
		var edges []EdgeID
		if wantNodes {
			nodes = tx.indexDeltaNodes
		}
		if wantEdges {
			edges = tx.indexDeltaEdges
		}
		return nodes, edges, true, ctx.Err()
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

// labelCandidateIDsInView returns each member of label's complete label index
// in view when that population is no larger than limit. False means the label
// index is not ready or the population exceeded the probe bound; callers then
// keep their complete alternative instead of truncating this one. No node
// bodies are read here.
func (tx *BadgerTransaction) labelCandidateIDsInView(ctx context.Context, view *badger.Txn, label string, limit int) ([]NodeID, bool, error) {
	ready, err := tx.engine.labelIndexReadyInTxn(view)
	if err != nil || !ready {
		return nil, false, err
	}
	reader := tx.engine.newNodeIndexReader(ctx, view, tx.labelScanScopeLocked(), labelIndexPrefix(label), "")
	defer reader.Close()
	var ids []NodeID
	for reader.Next() {
		if len(ids) >= limit {
			return nil, false, nil
		}
		ids = append(ids, reader.NodeID())
	}
	if err := reader.Err(); err != nil {
		return nil, false, err
	}
	return ids, true, nil
}

// currentLabelCandidateIDs probes the latest committed label population for a
// writer's candidate discovery. Caller holds tx.mu.
func (tx *BadgerTransaction) currentLabelCandidateIDs(ctx context.Context, label string, limit int) ([]NodeID, bool, error) {
	if label == "" || limit < 0 {
		return nil, false, nil
	}
	scope := tx.labelScanScopeLocked()
	if err := tx.engine.pendingPrefixConflict(scope); err != nil {
		return nil, false, err
	}
	var ids []NodeID
	small := false
	err := tx.engine.withView(func(view *badger.Txn) error {
		var probeErr error
		ids, small, probeErr = tx.labelCandidateIDsInView(ctx, view, label, limit)
		return probeErr
	})
	if err != nil {
		return nil, false, err
	}
	if !small {
		return nil, false, nil
	}
	return ids, true, nil
}
