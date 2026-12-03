package multidb

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestRestoreDatabaseBackupRejectsMalformedNativeInput(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "malformed.backup")
	destination := filepath.Join(root, "restored")
	require.NoError(t, os.WriteFile(source, []byte{255, 255, 255, 255, 255, 255, 255, 255}, 0600))
	require.NotPanics(t, func() {
		require.Error(t, RestoreDatabaseBackup(t.Context(), source, destination))
	})
	_, err := os.Stat(destination)
	require.ErrorIs(t, err, os.ErrNotExist)
}
