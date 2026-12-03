package errors

import (
	"errors"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestStoredNodeReadStatusIsDatabaseSide(t *testing.T) {
	cause := errors.New("stored body cannot be decoded")
	err := fmt.Errorf("query scan: %w", &storage.StoredNodeReadError{ID: "tenant:damaged", Cause: cause})
	code, message := Neo4jStatus(err)
	require.Equal(t, "Neo.DatabaseError.Statement.ExecutionFailed", code)
	require.Contains(t, message, "tenant:damaged")
	require.ErrorIs(t, err, cause)
	require.False(t, IsCompileTimeError(err))

	// A caller's invalid input is still classified by its own contract.
	code, _ = Neo4jStatus(storage.ErrInvalidData)
	require.Equal(t, StatementSyntaxError, code)
}
