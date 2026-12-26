package storage

import (
	"context"
	"errors"
	"fmt"
)

// MutationPopulationNeedsCheck reports whether a writer has retained an older
// snapshot while using a newer MERGE holder. It does not advance either cut.
func (owner MutationReadOwner) MutationPopulationNeedsCheck() bool {
	return owner.transaction != nil && owner.transaction.mixedReadCut.Load()
}

func (tx *BadgerTransaction) mutationPopulationNeedsCheckLocked(ctx context.Context) bool {
	scope := MutationReadScopeOf(ctx)
	return tx.mixedReadCut.Load() && tx.mutationSources.tracking && (scope == nil || !scope.After) &&
		tx.engine.writeBehind == nil && tx.snapshotTx != nil && !tx.readTS.IsZero()
}

// ValidateMutationNodePopulation checks for changed membership that furnished
// no entity observation after a MERGE wait. Only changed identities are checked.
// matches must apply the read's visibility and candidate admission rules. It
// runs with the transaction lock held and cannot issue its own reads.
func (tx *BadgerTransaction) ValidateMutationNodePopulation(ctx context.Context, properties []string, matches func(*Node) bool) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if !tx.mutationPopulationNeedsCheckLocked(ctx) {
		return nil
	}
	ids, _, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes)
	if err != nil {
		return err
	}
	return validatePopulationDelta(ctx, ids, complete, func(id NodeID) bool {
		return tx.committedNodeSupersededLocked(id) || tx.readsNodeLastCommittedLocked(id)
	}, func(id NodeID, current bool) (bool, error) {
		node, err := tx.mutationPopulationNodeLocked(ctx, id, properties, current)
		return err == nil && node != nil && matches(node), err
	})
}

func (tx *BadgerTransaction) mutationPopulationNodeLocked(ctx context.Context, id NodeID, properties []string, current bool) (*Node, error) {
	if properties != nil && !(tx.engine.decayEnabled && tx.engine.visibilityFiltered()) {
		if current {
			return tx.engine.getNodeProjected(ctx, id, properties, visibleRead)
		}
		return tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
	}
	if current {
		return tx.engine.readNodeMetadata(ctx, id, visibleRead, nodeItemQueryMetadata)
	}
	return tx.readCommittedNodeAtSnapshotLocked(ctx, id, false, visibleRead)
}

// ValidateMutationEdgePopulation checks whether the pinned read can have
// omitted a matching relationship after a MERGE wait. An adjacency that
// already reads current relationships needs no such check. matches decides
// visible membership, reading endpoints from the same comparison cut as
// the relationship through readNode. No raw image reaches the query.
func (tx *BadgerTransaction) ValidateMutationEdgePopulation(ctx context.Context, adjacent *AdjacentEdgeRead, types []string, matches func(*Edge, func(NodeID) (*Node, error)) (bool, error)) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if !tx.mutationPopulationNeedsCheckLocked(ctx) {
		return nil
	}
	if adjacent != nil {
		latest, _ := tx.adjacencyReadAuthorityLocked(adjacent.Node)
		if latest || adjacent.ReadPolicy == CurrentEdgeMatch {
			return nil
		}
	}
	_, ids, complete, err := tx.snapshotIndexChanges(ctx, indexChangeEdges)
	if err != nil {
		return err
	}
	return validatePopulationDelta(ctx, ids, complete, func(id EdgeID) bool {
		return tx.committedEdgeSupersededLocked(id) || tx.readsEdgeLastCommittedLocked(id)
	}, func(id EdgeID, current bool) (bool, error) {
		var edge *Edge
		var err error
		if current {
			edge, err = tx.engine.getEdge(ctx, id, visibleRead)
		} else {
			edge, err = tx.getCommittedEdgeReadLocked(ctx, id, visibleRead)
		}
		if err != nil || edge == nil || !adjacentTypesAdmit(types, edge.Type) || adjacent != nil && !adjacent.admits(edge) {
			return false, err
		}
		return matches(edge, func(id NodeID) (*Node, error) {
			// Endpoint visibility is part of relationship admission. Apply
			// the transaction's own endpoint image on both comparison cuts.
			if _, deleted := tx.deletedNodes[id]; deleted {
				return nil, ErrNotFound
			}
			if node, staged := tx.pendingNodes[id]; staged {
				if tx.engine.filterEntityByDecay(visibleRead, node, DecayScoringTime()) {
					return nil, ErrNotFound
				}
				return node, nil
			}
			return tx.mutationPopulationNodeLocked(ctx, id, nil, current || tx.readsNodeLastCommittedLocked(id))
		})
	})
}

// validatePopulationDelta compares admission at the pinned and current cuts.
// An unobserved matching addition or removal must be retried; unrelated
// writes and edits that do not change membership are not population conflicts.
func validatePopulationDelta[ID ~string](ctx context.Context, ids []ID, complete bool, superseded func(ID) bool, matches func(ID, bool) (bool, error)) error {
	if !complete {
		return fmt.Errorf("%w: cannot certify write input after advancing a locked key", ErrConflict)
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if superseded(id) {
			continue
		}
		before, err := matches(id, false)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		after, err := matches(id, true)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return err
		}
		if before != after {
			return fmt.Errorf("%w: write input changed while the transaction kept its snapshot", ErrConflict)
		}
	}
	return nil
}
