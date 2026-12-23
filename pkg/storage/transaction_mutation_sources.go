package storage

import (
	"context"
	"errors"

	"github.com/orneryd/nornicdb/pkg/localization"
)

// MutationSourceRecorder is the capability of a transactional storage view
// that records the entity observations a mutation value expression read
// (N152-1039 / N152-1062).
//
// The observations are dependencies of the transaction's commit: the
// transaction's mutation derived a value from an entity image read at its
// snapshot, so the existing conflict owner rejects the commit with the
// retryable ErrConflict when that entity's committed head published after the
// snapshot. An observation of an image read as last committed under the
// entity's write lock (latest) is current for the transaction's lifetime and
// needs no separate dependency: the write lock and the commit authority of the
// entity cover it.
//
// Example:
//
//	if recorder, ok := store.(storage.MutationSourceRecorder); ok {
//		if err := recorder.RecordMutationReadNode(ctx, source.ID, false); err != nil {
//			return err
//		}
//	}
type MutationSourceRecorder interface {
	RecordMutationReadNode(ctx context.Context, id NodeID, latest bool) error
	RecordMutationReadEdge(ctx context.Context, id EdgeID, latest bool) error
}

var _ MutationSourceRecorder = (*BadgerTransaction)(nil)

// mutationSourceKey identifies the entity whose snapshot image a mutation
// value expression observed. The key holds identity only, never a copied
// entity payload.
type mutationSourceKey struct {
	kind bufferedEntityKind
	id   string
}

// mutationSourceDependencies are the entity observations a transaction's
// mutation value expressions read at its snapshot. It is validated by the same
// conflict and publication owner as the transaction's writes.
type mutationSourceDependencies struct {
	entries map[mutationSourceKey]mutationSourceOrigin
}

// mutationSourceOrigin caches the first staged operation on a source. The
// dependency map owns this identity-only state; classifying a large create
// batch never builds a second map or rescans the batch for each source.
type mutationSourceOrigin uint8

const (
	mutationSourceUnknown mutationSourceOrigin = iota
	mutationSourceCreated
	mutationSourceExternal
)

// RecordMutationReadNode records that a mutation value expression read node id
// at the transaction's snapshot (latest false). A latest observation is read
// under the node's write lock and needs no source dependency.
func (tx *BadgerTransaction) RecordMutationReadNode(ctx context.Context, id NodeID, latest bool) error {
	return tx.recordMutationReadSource(ctx, bufferedNodeEntity, string(id), latest)
}

// RecordMutationReadEdge records the same for relationship id.
func (tx *BadgerTransaction) RecordMutationReadEdge(ctx context.Context, id EdgeID, latest bool) error {
	return tx.recordMutationReadSource(ctx, bufferedEdgeEntity, string(id), latest)
}

func (tx *BadgerTransaction) recordMutationReadSource(ctx context.Context, kind bufferedEntityKind, id string, latest bool) error {
	if id == "" || latest {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive {
		return nil
	}
	if err := tx.pinNamespaceFromIDLocked(id); err != nil {
		return err
	}
	// The transaction may also have staged a write to this entity. That does
	// not prove the mutation value came from its own write or from the latest
	// committed image: an alias captured before the write still carries the
	// snapshot observation. Keep the dependency; validation excludes entities
	// this transaction created and values the expression layer proved latest
	// (latest is true).
	key := mutationSourceKey{kind: kind, id: id}
	if _, recorded := tx.mutationSources.entries[key]; recorded {
		return nil
	}
	if tx.mutationSources.entries == nil {
		tx.mutationSources.entries = make(map[mutationSourceKey]mutationSourceOrigin, 4)
	}
	tx.mutationSources.entries[key] = mutationSourceUnknown
	return nil
}

// mutationSourceConflict reports the transient conflict of a stale or deleted
// mutation source observation.
func (tx *BadgerTransaction) mutationSourceConflict(key mutationSourceKey) error {
	if key.kind == bufferedEdgeEntity {
		return localizedError(localization.StorageTransactionEdgeChanged(key.id), ErrConflict)
	}
	return localizedError(localization.StorageTransactionNodeChanged(key.id), ErrConflict)
}

// mutationSourceOperation projects only body identities changed by an
// operation, without allocating a publication-key set or including unchanged
// relationship endpoints. Origin classification and buffered conflict checks
// use this same projection.
func mutationSourceOperation(op *Operation) (mutationSourceKey, []EdgeID) {
	switch op.Type {
	case OpCreateNode, OpUpdateNode, OpDeleteNode, OpUpdateEmbedding:
		return mutationSourceKey{kind: bufferedNodeEntity, id: string(op.NodeID)}, op.DeletedEdgeIDs
	case OpCreateEdge, OpUpdateEdge, OpDeleteEdge:
		return mutationSourceKey{kind: bufferedEdgeEntity, id: string(op.EdgeID)}, nil
	}
	return mutationSourceKey{}, nil
}

// classifyMutationSourceOriginsLocked visits staged operation headers once.
// Only a requested source's first operation decides its origin: delete then
// recreate still has an external predecessor, while create then delete does
// not invent one. Existing classified entries never change their first origin.
func (tx *BadgerTransaction) classifyMutationSourceOriginsLocked() {
	sources := tx.mutationSources.entries
	mark := func(key mutationSourceKey, created bool) {
		origin, requested := sources[key]
		if !requested || origin != mutationSourceUnknown {
			return
		}
		if created {
			sources[key] = mutationSourceCreated
		} else {
			sources[key] = mutationSourceExternal
		}
	}
	for i := range tx.operations {
		op := &tx.operations[i]
		key, deleted := mutationSourceOperation(op)
		mark(key, op.Type == OpCreateNode || op.Type == OpCreateEdge)
		for _, id := range deleted {
			mark(mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)}, false)
		}
	}
}

// mutationSourceExistedAtBeginLocked reports whether the transaction's BEGIN
// cut already acknowledged a buffered commit of the source. An absent persisted
// head for such a source is the pre-BEGIN buffered state, not a deletion.
func (tx *BadgerTransaction) mutationSourceExistedAtBeginLocked(key mutationSourceKey) (bool, error) {
	if tx.beginPresence == nil {
		return false, nil
	}
	_, present, err := tx.beginPresence.readBufferedBeginPresence(key.kind, key.id)
	if err != nil {
		return false, err
	}
	return present, nil
}

// bufferedMutationSourceConflictLocked rejects a commit whose source was
// acknowledged by a write-behind peer after this transaction's BEGIN cut but
// has not reached the persisted MVCC head yet.
func (tx *BadgerTransaction) bufferedMutationSourceConflictLocked(ctx context.Context, sources map[mutationSourceKey]mutationSourceOrigin) error {
	if len(sources) == 0 || tx.engine == nil || tx.engine.writeBehind == nil {
		return nil
	}
	w := tx.engine.writeBehind
	if w.readEpoch.Load()&1 == 0 {
		return nil
	}
	var conflict mutationSourceKey
	found := false
	err := w.commitsAfterBegin(ctx, tx.beginPresence, func(ctx context.Context, _ MVCCVersion, ops []Operation) (bool, error) {
		for i := range ops {
			if err := ctx.Err(); err != nil {
				return false, err
			}
			op := &ops[i]
			key, deleted := mutationSourceOperation(op)
			if _, ok := sources[key]; ok {
				conflict, found = key, true
				return false, nil
			}
			for _, id := range deleted {
				if err := ctx.Err(); err != nil {
					return false, err
				}
				edgeKey := mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)}
				if _, ok := sources[edgeKey]; ok {
					conflict, found = edgeKey, true
					return false, nil
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return &CommitFailureError{Cause: err}
	}
	if found {
		return tx.mutationSourceConflict(conflict)
	}
	return nil
}

// validateMutationReadSourcesLocked rejects a commit whose mutation value
// derived from an entity image that a peer committed (or deleted) after this
// transaction's snapshot. It runs inside the existing snapshot-isolation
// validation owner, under the publication authority the commit acquired for
// those sources.
func (tx *BadgerTransaction) validateMutationReadSourcesLocked(ctx context.Context) error {
	sources := tx.mutationSources.entries
	if len(sources) == 0 {
		return nil
	}
	originsChecked := false
	for key := range sources {
		if err := ctx.Err(); err != nil {
			return err
		}
		var head MVCCHead
		var err error
		if key.kind == bufferedEdgeEntity {
			head, err = tx.engine.GetEdgeCurrentHead(ctx, EdgeID(key.id))
		} else {
			head, err = tx.engine.GetNodeCurrentHead(ctx, NodeID(key.id))
		}
		if errors.Is(err, ErrNotFound) {
			// An entity this transaction created before any delete has no
			// external predecessor. Any other recorded source existed when
			// the statement observed it; an absent head now is a peer
			// deletion (possibly already reclaimed), not an absent
			// observation, so the stale derived write must fail retryably.
			// Only a source whose buffered commit preceded this
			// transaction's BEGIN is an expected absence.
			if sources[key] == mutationSourceUnknown && !originsChecked {
				tx.classifyMutationSourceOriginsLocked()
				originsChecked = true
			}
			if sources[key] == mutationSourceCreated {
				continue
			}
			existedAtBegin, beginErr := tx.mutationSourceExistedAtBeginLocked(key)
			if beginErr != nil {
				return &CommitFailureError{Cause: beginErr}
			}
			if !existedAtBegin {
				return tx.mutationSourceConflict(key)
			}
			continue
		}
		if err != nil {
			return &CommitFailureError{Cause: err}
		}
		conflict, err := tx.snapshotHeadConflict(key.kind, key.id, head.Version)
		if err != nil {
			return &CommitFailureError{Cause: err}
		}
		if conflict {
			return tx.mutationSourceConflict(key)
		}
	}
	return tx.bufferedMutationSourceConflictLocked(ctx, sources)
}

// appendMutationSourceAuthorityLocked adds the identity authority of every
// mutation source to footprint. The commit holds it from validation through
// publication, so no peer can publish a change to an observed source between
// the conflict check and the commit becoming visible. Sources are shared
// identity readers: concurrent transactions observing one source retain their
// authority together while a peer writer of that source is excluded. Written
// entities keep their exclusive identity authority in the main footprint.
func (tx *BadgerTransaction) appendMutationSourceAuthorityLocked(footprint *entityAuthorityFootprint) {
	if len(tx.mutationSources.entries) == 0 {
		return
	}
	for key := range tx.mutationSources.entries {
		if key.kind == bufferedEdgeEntity {
			id := EdgeID(key.id)
			if _, pending := tx.pendingEdges[id]; pending {
				continue
			}
			if _, deleted := tx.deletedEdges[id]; deleted {
				continue
			}
			footprint.sourceEdges = append(footprint.sourceEdges, id)
			continue
		}
		id := NodeID(key.id)
		if _, pending := tx.pendingNodes[id]; pending {
			continue
		}
		if _, deleted := tx.deletedNodes[id]; deleted {
			continue
		}
		footprint.endpoints = append(footprint.endpoints, id)
	}
}
