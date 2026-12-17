package storage

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Catalog and USE callers may pass untrusted endpoint text. The diagnostic
// must depend only on the reason for rejection, never the submitted name.
func TestNamespaceValidationKeepsInputOutOfErrors(t *testing.T) {
	require.NoError(t, ValidateDatabaseNamespace("project-1"))
	require.ErrorIs(t, ValidateDatabaseNamespace(""), ErrInvalidDatabaseName)
	control := ValidateDatabaseNamespace("a:b")
	require.ErrorIs(t, control, ErrInvalidDatabaseName)
	for _, name := range []string{"tenant:private", "https://synthetic:fixture-only@example.invalid/private?token=fixture-key"} {
		err := ValidateDatabaseNamespace(name)
		require.ErrorIs(t, err, ErrInvalidDatabaseName)
		require.EqualError(t, err, control.Error())
	}
}
