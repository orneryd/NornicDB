package storage

import "fmt"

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
