package storage

import (
	"context"
	"errors"
	"slices"
	"sync"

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

// snapshotLabelCandidateIDs probes the pinned label population. Caller holds
// tx.mu.
func (tx *BadgerTransaction) snapshotLabelCandidateIDs(ctx context.Context, label string, limit int) ([]NodeID, bool, error) {
	if label == "" || limit < 0 {
		return nil, false, nil
	}
	scope := tx.labelScanScopeLocked()
	if err := tx.engine.pendingPrefixConflict(scope); err != nil {
		return nil, false, err
	}
	if cached := tx.indexRepairLabelPopulation; cached != nil && cached.label == label {
		if len(cached.ids) <= limit {
			return cached.ids, true, ctx.Err()
		}
		return nil, false, ctx.Err()
	}
	var ids []NodeID
	small := false
	err := tx.withSnapshotViewLocked(func(view *badger.Txn) error {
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
	// Share the existing repair byte budget with projected node images.
	// Cache complete immutable membership only; never retain a truncated probe.
	bytes := int64(64 + len(label) + cap(ids)*16)
	for _, id := range ids {
		bytes += int64(len(id))
	}
	tx.releaseIndexRepairLabelPopulationLocked()
	if bytes <= maxIndexRepairCachedBytes-tx.indexRepairBytes {
		tx.indexRepairLabelPopulation = &indexRepairLabelPopulation{label: label, ids: ids, bytes: bytes}
		tx.indexRepairBytes += bytes
	}
	return ids, true, ctx.Err()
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

// pinnedIndexReservationHeadHook lets storage tests count physical head
// inspections while proving repeated negative reservation checks are cached.
var pinnedIndexReservationHeadHook struct {
	sync.RWMutex
	run func(NodeID)
}

func setPinnedIndexReservationHeadHook(hook func(NodeID)) func() {
	pinnedIndexReservationHeadHook.Lock()
	previous := pinnedIndexReservationHeadHook.run
	pinnedIndexReservationHeadHook.run = hook
	pinnedIndexReservationHeadHook.Unlock()
	return func() {
		pinnedIndexReservationHeadHook.Lock()
		pinnedIndexReservationHeadHook.run = previous
		pinnedIndexReservationHeadHook.Unlock()
	}
}

func runPinnedIndexReservationHeadHook(id NodeID) {
	pinnedIndexReservationHeadHook.RLock()
	hook := pinnedIndexReservationHeadHook.run
	pinnedIndexReservationHeadHook.RUnlock()
	if hook != nil {
		hook(id)
	}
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
			runPinnedIndexReservationHeadHook(id)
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

// indexRepairLabelHistory stores identities only, not full historical bodies.
// Its exact scope generation retains the late-publication invalidation rule.
type indexRepairLabelHistory struct {
	label                     string
	floor, generation, readTs uint64
	ids                       []NodeID
}

func (tx *BadgerTransaction) snapshotLabelHistoryCandidatesLocked(ctx context.Context, label string) ([]NodeID, bool, error) {
	if tx.inflightAtBegin == nil || tx.inflightIndexPinnedProven {
		return nil, true, ctx.Err()
	}
	changed, _, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes)
	if err != nil || !complete {
		return nil, complete, err
	}
	cached := tx.indexRepairLabelHistory
	if cached != nil && cached.label == label && cached.floor == tx.indexDeltaAll && cached.generation == tx.indexDeltaNodeGeneration && cached.readTs == tx.badgerReadTs {
		return cached.ids, true, ctx.Err()
	}
	var excluded []NodeID
	err = tx.withSnapshotViewLocked(func(view *badger.Txn) error {
		for _, id := range changed {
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
			if tx.snapshotIsolationConflict(head.Version) {
				excluded = append(excluded, id)
			}
		}
		return nil
	})
	if err != nil {
		return nil, false, err
	}
	history := &indexRepairLabelHistory{label: label, floor: tx.indexDeltaAll, generation: tx.indexDeltaNodeGeneration, readTs: tx.badgerReadTs}
	for _, id := range excluded {
		// An empty projection reads identity and labels without arbitrary properties
		// or vectors. The read owner restores the logical predecessor when needed.
		node, err := tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: []string{}, visibility: visibleRead})
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, false, err
		}
		if node != nil && slices.Contains(node.Labels, label) {
			history.ids = append(history.ids, id)
		}
	}
	tx.indexRepairLabelHistory = history
	return history.ids, true, ctx.Err()
}

// indexRepairLabelPopulation retains one complete pinned membership list within
// the projected repair budget, avoiding re-decoding every label key per seek.
type indexRepairLabelPopulation struct {
	label string
	ids   []NodeID
	bytes int64
}

func (tx *BadgerTransaction) releaseIndexRepairLabelPopulationLocked() {
	if population := tx.indexRepairLabelPopulation; population != nil {
		tx.indexRepairBytes -= population.bytes
		tx.indexRepairLabelPopulation = nil
	}
}
