package adminimport

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestRejectImportDatabaseSeparator(t *testing.T) {
	opts := Options{DatabaseName: "tenant:child"}
	_, err := ImportFull(t.Context(), nil, opts)
	require.ErrorIs(t, err, storage.ErrInvalidDatabaseName)
	root := t.TempDir()
	id, _, err := StageFull(t.Context(), root, opts)
	require.ErrorIs(t, err, storage.ErrInvalidDatabaseName)
	require.Empty(t, id)
	require.NoDirExists(t, root+"/databases")
}
