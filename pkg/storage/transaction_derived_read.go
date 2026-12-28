package storage

import "context"

// MutationReadCutAdvanced reports whether the transaction has taken write
// authority over an image newer than its pinned read cut. Both unique-key
// holder admission and ordinary node/relationship write locks contribute.
//
// This is metadata for a consumed derived read, not a population validation
// policy: callers must establish that the read furnished the value being
// written. In particular, a plain MATCH/SET does not acquire phantom guards
// by asking this question. Existing direct source guards still settle and
// fail through their native commit owner.
//
// For example, a scalar read before a later MERGE can ask this after the
// scalar is actually consumed by a write; a newer holder requires its read
// fact to be certified. Merely evaluating an unused scalar does not.
func (owner MutationReadOwner) MutationReadCutAdvanced(ctx context.Context) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	tx := owner.transaction
	if tx == nil {
		return false, nil
	}
	if err := tx.mu.LockContext(ctx); err != nil {
		return false, err
	}
	defer tx.mu.Unlock()
	if err := tx.ensureOperationAllowedLocked(transactionRead); err != nil {
		return false, err
	}
	return tx.mutationReadCutAdvancedLocked(), nil
}

func (tx *BadgerTransaction) mutationReadCutAdvancedLocked() bool {
	return tx.mixedReadCut.Load() || tx.entityLocks.latest != 0
}
