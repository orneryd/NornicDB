package storage

import (
	"context"
	"errors"
	"fmt"
)

// StoredNodeReadError identifies a failed read of a stored node body. It keeps
// the underlying storage cause for diagnostics while giving Bolt and HTTP a
// database-side status instead of a client statement error.
type StoredNodeReadError struct {
	ID    NodeID
	Cause error
}

func (e *StoredNodeReadError) Error() string {
	return fmt.Sprintf("scanning node %q: %v", e.ID, e.Cause)
}

func (e *StoredNodeReadError) Unwrap() error { return e.Cause }

func (e *StoredNodeReadError) BoltErrorCode() string {
	return "Neo.DatabaseError.Statement.ExecutionFailed"
}

// storedNodeScanError marks a failed stored-body read without changing the
// classification of cancellation or an unavailable store.
func storedNodeScanError(ctx context.Context, id NodeID, err error) error {
	if ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, ErrStorageClosed) || errors.Is(err, ErrStorageRestoring) {
		return fmt.Errorf("scanning node %q: %w", id, err)
	}
	return &StoredNodeReadError{ID: id, Cause: err}
}
