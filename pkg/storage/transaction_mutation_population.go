package storage

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/dgraph-io/badger/v4"
)

// MutationPopulationNeedsCheck reports whether a writer has retained an older
// snapshot while using a newer MERGE holder.
func (owner MutationReadOwner) MutationPopulationNeedsCheck() bool {
	return owner.transaction != nil && owner.transaction.mixedReadCut.Load()
}

func (tx *BadgerTransaction) mutationPopulationNeedsCheckLocked(ctx context.Context) bool {
	scope := MutationReadScopeOf(ctx)
	return tx.mixedReadCut.Load() && tx.mutationSources.tracking && (scope == nil || !scope.After) &&
		tx.engine.writeBehind == nil && tx.snapshotTx != nil && !tx.readTS.IsZero()
}

// ValidateMutationNodePopulation checks for changed membership that furnished
// no entity observation after MERGE uses a newer holder. matches applies the read's
// candidate admission rules to the decoded properties and labels. It runs
// with the transaction lock held and receives images from the two read cuts.
func (tx *BadgerTransaction) ValidateMutationNodePopulation(ctx context.Context, labels, properties []string, matches func(*Node) bool, equality ...MutationNodePopulationEquality) error {
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if !tx.mutationPopulationNeedsCheckLocked(ctx) || tx.mutationPopulationLabelUnchangedLocked(labels) {
		return nil
	}
	var request *MutationNodePopulationEquality
	if len(equality) == 1 {
		request = &equality[0]
	}
	index, err := tx.populationEqualityIndex(ctx, labels, request)
	if err != nil {
		return err
	}
	var scratch mutationEqualityScratch
	if index != nil {
		scratch.request = request
		defer scratch.close()
	}
	validate := func(current *badger.Txn, equalityCutKnown bool) error {
		// The complete original delta remains authoritative, even when a
		// narrower equality union is available. Missing history never waives it.
		ids, _, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes)
		if err != nil {
			return err
		}
		var before, after []NodeID
		narrow := false
		if complete && equalityCutKnown {
			before, after, narrow, err = tx.populationEqualityCandidates(ctx, current, index, &scratch)
			if err != nil {
				return err
			}
		}
		readNode := tx.mutationPopulationNodeReader(ctx, current, properties)
		return validatePopulationDelta(ctx, ids, complete, func(id NodeID) bool {
			return tx.committedNodeSupersededLocked(id) || tx.readsNodeLastCommittedLocked(id) ||
				(narrow && !populationEqualityContains(before, after, id))
		}, func(id NodeID, latest bool) (bool, error) {
			node, err := readNode(id, latest)
			return err == nil && node != nil && matches(node), err
		})
	}
	if index != nil {
		err := tx.withPopulationEqualityView(ctx, &scratch, validate)
		if err != nil && !IsMutationPopulationConflict(err) {
			// A new reserve/read failure cannot be ignored and then committed.
			return errors.Join(err, tx.abortMutationReadLocked(err))
		}
		return err
	}
	return tx.engine.withReadView(ctx, nil, func(current *badger.Txn) error { return validate(current, false) }, readViewOptions{scope: tx.namespace})
}

// Any unchanged mandatory label excludes a membership change from this
// publication delta, including unrelated writes in a busy namespace.
func (tx *BadgerTransaction) mutationPopulationLabelUnchangedLocked(labels []string) bool {
	if len(labels) == 0 || tx.inflightAtBegin != nil {
		return false
	}
	state := &tx.engine.durableCaches
	state.mu.Lock()
	defer state.mu.Unlock()
	for _, label := range labels {
		if state.semanticLabelVersion(tx.namespace, label).floor <= tx.badgerReadTs {
			return true
		}
	}
	return false
}

// mutationPopulationNodeReader uses the native node image readers. Every
// current image, including a relationship's endpoints, uses current's one
// published physical cut. The before image stays at the transaction's cut.
func (tx *BadgerTransaction) mutationPopulationNodeReader(ctx context.Context, current *badger.Txn, properties []string) func(NodeID, bool) (*Node, error) {
	if tx.engine.decayEnabled && tx.engine.visibilityFiltered() {
		properties = nil
	}
	opts := StreamNodesOptions{Projection: properties, QueryNodes: properties == nil, ApplyDecayFilter: true}
	var projected *projectedNodeDecoder
	if properties != nil {
		projected = newProjectedNodeDecoder(tx.engine, current, opts)
	}
	now := DecayScoringTime()
	return func(id NodeID, latest bool) (*Node, error) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !latest {
			if properties != nil {
				return tx.getCommittedNodeProjectedLocked(ctx, id, projectedNodeRead{properties: properties, visibility: visibleRead})
			}
			return tx.readCommittedNodeAtSnapshotLocked(ctx, id, false, visibleRead)
		}
		item, err := current.Get(nodeKey(id))
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, err
		}
		return tx.engine.readStreamNodeItem(ctx, current, item, opts, nodeBodyCacheNoAdmit, projected, now, false)
	}
}

// ValidateMutationEdgePopulation checks pinned relationship membership after
// MERGE uses a newer holder. An adjacency that already reads current relationships needs
// no check. In addition to relationship writes, endpoint visibility changes
// can introduce or remove otherwise unchanged relationships from the scope.
func (tx *BadgerTransaction) ValidateMutationEdgePopulation(ctx context.Context, adjacent *AdjacentEdgeRead, types, endpointProperties []string, endpointVisible func(*Node) bool, matches func(*Edge, func(NodeID) (*Node, error)) (bool, error)) error {
	return tx.ValidateMutationEdgePopulationAt(ctx, adjacent, types, endpointProperties, endpointVisible, func(edge *Edge, read MutationEndpointReader) (bool, error) {
		return matches(edge, read.Node)
	})
}

// MutationEndpointReader resolves both endpoint kinds on one comparison cut.
// Its functions and the values they return are valid only inside matches.
type MutationEndpointReader struct {
	Node func(NodeID) (*Node, error)
	Edge func(EdgeID) (*Edge, error)
}

// ValidateMutationEdgePopulationAt also supports relationships as endpoints.
// The callback must use read for any endpoint access while tx.mu is held.
func (tx *BadgerTransaction) ValidateMutationEdgePopulationAt(ctx context.Context, adjacent *AdjacentEdgeRead, types, endpointProperties []string, endpointVisible func(*Node) bool, matches func(*Edge, MutationEndpointReader) (bool, error)) error {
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
		types = adjacent.Types
	}
	return tx.engine.withReadView(ctx, nil, func(current *badger.Txn) error {
		nodes, ids, complete, err := tx.snapshotIndexChanges(ctx, indexChangeNodes|indexChangeEdges)
		if err != nil {
			return err
		}
		readNode := tx.mutationPopulationNodeReader(ctx, current, endpointProperties)
		superseded := func(id EdgeID) bool {
			return tx.committedEdgeSupersededLocked(id) || tx.readsEdgeLastCommittedLocked(id)
		}
		readEdge := func(id EdgeID, latest bool) (*Edge, error) {
			if latest {
				edge, _, err := tx.engine.readEdgeBodyInTxn(current, id, visibleRead)
				return edge, err
			}
			return tx.getCommittedEdgeReadLocked(ctx, id, visibleRead)
		}
		admitted := func(id EdgeID, latest bool) (bool, error) {
			edge, err := readEdge(id, latest)
			if err != nil || edge == nil || !adjacentTypesAdmit(types, edge.Type) || adjacent != nil && !adjacent.admits(edge) {
				return false, err
			}
			return matches(edge, MutationEndpointReader{Node: func(id NodeID) (*Node, error) {
				// Read-your-writes and write-owned current endpoints overlay
				// the respective committed image on both comparison cuts.
				if _, deleted := tx.deletedNodes[id]; deleted {
					return nil, ErrNotFound
				}
				if node, staged := tx.pendingNodes[id]; staged {
					if tx.engine.filterEntityByDecay(visibleRead, node, DecayScoringTime()) {
						return nil, ErrNotFound
					}
					return node, nil
				}
				return readNode(id, latest || tx.readsNodeLastCommittedLocked(id))
			}, Edge: func(id EdgeID) (*Edge, error) {
				if _, deleted := tx.deletedEdges[id]; deleted {
					return nil, ErrNotFound
				}
				if edge := tx.pendingEdges[id]; edge != nil {
					if tx.engine.filterEntityByDecay(visibleRead, edge, DecayScoringTime()) {
						return nil, ErrNotFound
					}
					return edge, nil
				}
				return readEdge(id, latest || tx.readsEdgeLastCommittedLocked(id))
			}})
		}
		if err := validatePopulationDelta(ctx, ids, complete, superseded, admitted); err != nil {
			return err
		}
		for _, id := range nodes {
			request, ok := mutationEndpointAdjacency(adjacent, types, id)
			if !ok || tx.committedNodeSupersededLocked(id) || tx.readsNodeLastCommittedLocked(id) {
				continue
			}
			changed, err := populationMembershipChanged(id, func(id NodeID, latest bool) (bool, error) {
				node, err := readNode(id, latest)
				return err == nil && node != nil && endpointVisible(node), err
			})
			if err != nil {
				return err
			}
			if !changed {
				continue
			}
			read := func(_ context.Context, read func(*badger.Txn) error) error { return read(current) }
			readHeaders := func(direction AdjacentEdgeRead) ([]*Edge, error) {
				return tx.engine.adjacentEdgeHeadersCommitted(ctx, direction, read)
			}
			var edges []*Edge
			if request.Direction == AdjacentBoth {
				edges, err = readBothAdjacentEdges(ctx, request, readHeaders)
			} else {
				edges, err = readHeaders(request)
			}
			if err != nil {
				return err
			}
			for _, edge := range edges {
				if superseded(edge.ID) {
					continue
				}
				if _, seen := slices.BinarySearch(ids, edge.ID); seen {
					continue
				}
				if err := rejectChangedPopulation(edge.ID, admitted); err != nil {
					return err
				}
			}
		}
		return nil
	}, readViewOptions{scope: tx.namespace})
}

// mutationEndpointAdjacency restricts the affected endpoint's current
// adjacency to relationships that could contribute to the original read.
func mutationEndpointAdjacency(adjacent *AdjacentEdgeRead, types []string, id NodeID) (AdjacentEdgeRead, bool) {
	if adjacent == nil {
		return AdjacentEdgeRead{Direction: AdjacentBoth, Node: id, Types: types, Headers: true}, true
	}
	if id == adjacent.Node {
		request := *adjacent
		request.Headers = true
		return request, true
	}
	if adjacent.Other != "" && id != adjacent.Other {
		return AdjacentEdgeRead{}, false
	}
	direction := AdjacentBoth
	switch adjacent.Direction {
	case AdjacentOutgoing, AdjacentBetween:
		direction = AdjacentIncoming
	case AdjacentIncoming:
		direction = AdjacentOutgoing
	}
	return AdjacentEdgeRead{Direction: direction, Node: id, Other: adjacent.Node, Types: types, Headers: true}, true
}

// validatePopulationDelta compares admission at the pinned and current cuts.
// Unrelated writes and edits that preserve candidate membership pass.
func validatePopulationDelta[ID ~string](ctx context.Context, ids []ID, complete bool, superseded func(ID) bool, matches func(ID, bool) (bool, error)) error {
	if !complete {
		return &mutationPopulationConflict{fmt.Errorf("%w: cannot certify write input after advancing a locked key", ErrConflict)}
	}
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !superseded(id) {
			if err := rejectChangedPopulation(id, matches); err != nil {
				return err
			}
		}
	}
	return nil
}

func rejectChangedPopulation[ID ~string](id ID, matches func(ID, bool) (bool, error)) error {
	changed, err := populationMembershipChanged(id, matches)
	if err != nil {
		return err
	}
	if changed {
		return &mutationPopulationConflict{fmt.Errorf("%w: write input changed while the transaction kept its snapshot", ErrConflict)}
	}
	return nil
}

func populationMembershipChanged[ID ~string](id ID, matches func(ID, bool) (bool, error)) (bool, error) {
	before, err := matches(id, false)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return false, err
	}
	after, err := matches(id, true)
	if err != nil && !errors.Is(err, ErrNotFound) {
		return false, err
	}
	return before != after, nil
}

// mutationPopulationConflict identifies only the native candidate membership
// decision. Reader/callback conflicts and existing direct guards are not one.
type mutationPopulationConflict struct{ error }

func (failure *mutationPopulationConflict) Unwrap() error { return failure.error }

// IsMutationPopulationConflict reports an exact candidate-population verdict
// returned by Native's membership validator. It deliberately does not search
// wrapped or joined errors: an unrelated failure must not become deferrable.
// The original error text and errors.Is(err, ErrConflict) behavior are retained.
func IsMutationPopulationConflict(err error) bool {
	_, ok := err.(*mutationPopulationConflict)
	return ok
}
