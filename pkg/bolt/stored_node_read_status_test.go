package bolt

import (
	"errors"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestBoltStoredNodeReadFailureUsesDatabaseStatus(t *testing.T) {
	err := fmt.Errorf("query scan: %w", &storage.StoredNodeReadError{
		ID: "damaged:n1", Cause: errors.New("stored body cannot be decoded"),
	})
	code, message := mapBoltQueryError(err)
	require.Equal(t, "Neo.DatabaseError.Statement.ExecutionFailed", code)
	require.Contains(t, message, "damaged:n1")
}
