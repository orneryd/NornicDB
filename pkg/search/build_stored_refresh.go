package search

import (
	"errors"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// queueStoredBuildWrite transfers an admitted refresh to the build. There is
// one entry per changed identity, independent of its vector size or update
// count. Payload callers retain their existing byte-budget/backpressure rule.
func (s *Service) queueStoredBuildWrite(write deferredIndexWrite, refused error) (bool, bool, error) {
	q := &s.buildWrites
	key := write.stored.Key()
	write.node, write.edge = nil, nil
	write.nodeID, write.edgeID = "", ""
	write.valid = nil // completion follows the deferred read, never precedes it
	write.refresh = true
	write.size = queuedEntryBytes + len(key)
	q.mu.Lock()
	if q.owners == 0 {
		q.mu.Unlock()
		return false, false, nil
	}
	previous, replaced := q.stored[key]
	if replaced && !write.stored.NewerThan(previous.stored) {
		q.mu.Unlock()
		return true, false, refused
	}
	if q.stored == nil {
		q.stored = make(map[string]deferredIndexWrite)
	}
	q.nextOrder++
	write.order = q.nextOrder
	q.stored[key] = write
	q.bytes += write.size - previous.size
	q.mu.Unlock()
	if replaced {
		// Only work already transferred to this queue is retired. A failed
		// newer read never entered the queue and can still restore its predecessor.
		previous.stored.Discard()
	}
	return true, false, refused
}

// applyStoredBuildRefresh runs with buildMu owned, or shared in the hand-over
// (installHandedOver). The existing identity lane keeps the authoritative read
// and its index publication together; applyReservedIndexMutation retains failed
// work and completes successful work. The graph work is returned: it comes after
// the lane, which a commit takes to reserve its own refresh.
func (s *Service) applyStoredBuildRefresh(write deferredIndexWrite) (owed graphWork, err error) {
	work := write.stored
	ctx := s.LifetimeContext()
	if work.Node.mutation.owner() != nil {
		token := work.Node.mutation
		err = applyReservedIndexMutation(token, func() error {
			node, readErr := s.readNodeImage(ctx, token.id, fullNodeImage)
			if readErr != nil {
				owed = s.removeNodeOwing(token.id)
				if errors.Is(readErr, storage.ErrNotFound) {
					return nil
				}
				return readErr
			}
			var installErr error
			owed, installErr = s.indexNodeOwing(ctx, node, nil, installStored, nil)
			return installErr
		})
	} else {
		token := work.Edge.mutation
		err = applyReservedIndexMutation(token, func() error {
			edge, readErr := s.readEdgeImage(ctx, token.id)
			if readErr != nil {
				s.removeStoredEdgeOwned(token.id)
				if errors.Is(readErr, storage.ErrNotFound) {
					return nil
				}
				return readErr
			}
			return s.installStoredEdgeOwned(edge)
		})
	}
	if withoutRefusals(err) != nil {
		q := &s.buildWrites
		q.mu.Lock()
		q.afterBuild = append(q.afterBuild, func() { s.retryRefresh(work, err) })
		q.mu.Unlock()
	}
	return owed, err
}

// installStoredEdgeOwned keeps relationship text and vectors in one ordered
// operation for both live refresh and deferred build application.
func (s *Service) installStoredEdgeOwned(edge *storage.Edge) error {
	s.updateRelationshipNow(deferredIndexWrite{edge: edge, relationship: true})
	return s.indexEdgeOwned(edge, true)
}

func (s *Service) removeStoredEdgeOwned(id storage.EdgeID) {
	s.updateRelationshipNow(deferredIndexWrite{edgeID: string(id), relationship: true})
	s.removeEdgeOwned(id)
}

func (write deferredIndexWrite) hasStoredRefresh() bool {
	return write.stored.Node.mutation.owner() != nil || write.stored.Edge.mutation.owner() != nil
}
