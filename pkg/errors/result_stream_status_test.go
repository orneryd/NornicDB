package errors

import (
	stderrors "errors"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/resultstream"
	"github.com/stretchr/testify/require"
)

func TestResultStreamStatusForCypherProtocols(t *testing.T) {
	for _, tc := range []struct {
		name  string
		err   error
		code  string
		retry bool
	}{
		{"capacity", resultstream.ErrCapacity, TransientDatabaseUnavailable, true},
		{"closed", resultstream.ErrClosed, TransientDatabaseUnavailable, true},
		{"disabled", resultstream.ErrDisabled, "Neo.ClientError.Statement.UnsupportedOperation", false},
		{"expired", resultstream.ErrExpiredQID, "Neo.ClientError.Statement.EntityNotFound", false},
		{"gone", resultstream.ErrGoneQID, "Neo.ClientError.Statement.EntityNotFound", false},
		{"invalidated", resultstream.ErrInvalidated, "Neo.ClientError.Statement.EntityNotFound", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := fmt.Errorf("procedure call: %w", tc.err)
			code, message, ok := ResultStreamStatus(wrapped)
			require.True(t, ok)
			require.Equal(t, tc.code, code)
			require.Equal(t, wrapped.Error(), message)
			require.Equal(t, tc.retry, IsRetriableStatus(code))
		})
	}
	for _, err := range []error{nil, stderrors.New("unrelated")} {
		code, message, ok := ResultStreamStatus(err)
		require.False(t, ok)
		require.Empty(t, code)
		require.Empty(t, message)
	}
}
