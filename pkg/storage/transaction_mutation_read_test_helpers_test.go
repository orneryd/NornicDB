package storage

import "context"

// RecordMutationReadNode makes what reads names of a node a dependency of tx, as
// the end of a statement does for a node that it was handed.
func (tx *BadgerTransaction) RecordMutationReadNode(ctx context.Context, id NodeID, reads *MutationReadNames) error {
	return tx.recordReadForTest(ctx, mutationSourceKey{kind: bufferedNodeEntity, id: string(id)}, reads)
}

// RecordMutationReadEdge does so for a relationship.
func (tx *BadgerTransaction) RecordMutationReadEdge(ctx context.Context, id EdgeID, reads *MutationReadNames) error {
	return tx.recordReadForTest(ctx, mutationSourceKey{kind: bufferedEdgeEntity, id: string(id)}, reads)
}

func (tx *BadgerTransaction) recordReadForTest(ctx context.Context, key mutationSourceKey, reads *MutationReadNames) error {
	if hook := mutationSourceHook.Load(); hook != nil {
		(*hook)()
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return err
	}
	defer tx.mu.Unlock()
	if tx.Status != TxStatusActive {
		return nil
	}
	if err := tx.pinNamespaceFromIDLocked(key.id); err != nil {
		return err
	}
	return tx.recordMutationReadSource(ctx, key, reads, nil)
}
