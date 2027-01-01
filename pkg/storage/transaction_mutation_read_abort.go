package storage

// mutationReadAbort records only a confirmed native read-certification abort.
// Ordinary Rollback, successful commits, and uncertain close outcomes never
// acquire it. The existing closedErr slot owns the cause after native close.
type mutationReadAbort struct{ cause error }

func (failure *mutationReadAbort) Error() string {
	return ErrTransactionClosed.Error() + ": " + failure.cause.Error()
}
func (failure *mutationReadAbort) Unwrap() []error {
	return []error{ErrTransactionClosed, failure.cause}
}

// MutationReadAborted reports that a native read failure already discarded this
// transaction successfully. A protocol controller may acknowledge that cleanup
// while keeping its failed transaction handle until client COMMIT/ROLLBACK.
// It does not make Rollback idempotent and never acknowledges a committed or
// manually closed transaction as an abort performed by read certification.
func (tx *BadgerTransaction) MutationReadAborted() bool {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	_, confirmed := tx.closedErr.(*mutationReadAbort)
	return tx.Status == TxStatusRolledBack && confirmed
}

func (tx *BadgerTransaction) abortMutationRead(cause error) error {
	tx.mu.Lock()
	defer tx.mu.Unlock()
	return tx.abortMutationReadLocked(cause)
}

// abortMutationReadLocked uses the one native close owner. Confirmation is
// published only after all rollback work succeeds and close has not discovered
// an already-published commit. Callers must hold tx.mu.
func (tx *BadgerTransaction) abortMutationReadLocked(cause error) error {
	if cause == nil || tx.Status != TxStatusActive {
		return nil
	}
	if err := tx.clientOwnershipError(transactionRead); err != nil {
		return err
	}
	if err := tx.closeLocked(TxStatusRolledBack, true, cause); err != nil {
		return err
	}
	if tx.Status == TxStatusRolledBack {
		tx.closedErr = &mutationReadAbort{cause: cause}
	}
	return nil
}

// Keep errors.Is lifecycle/cause behavior explicit without exposing the marker.
var _ interface{ Unwrap() []error } = (*mutationReadAbort)(nil)
