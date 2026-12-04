package nornicdb

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestJSONBackupDetectionRejectsBinaryLengthPrefix(t *testing.T) {
	for _, opening := range []byte{'{', '['} {
		t.Run(string(opening), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "native.backup")
			// The first eight bytes are a little-endian record length; the
			// remaining bytes make that length plausible for this file.
			data := append([]byte{opening, 0, 0, 0, 0, 0, 0, 0}, make([]byte, int(opening))...)
			require.NoError(t, os.WriteFile(path, data, 0o600))
			jsonBackup, err := isJSONBackupFile(path)
			require.NoError(t, err)
			require.False(t, jsonBackup)
		})
	}
	path := filepath.Join(t.TempDir(), "legacy.json")
	require.NoError(t, os.WriteFile(path, []byte(" \n\t{\"version\":\"2.0\",\"nodes\":[],\"edges\":[]}"), 0o600))
	jsonBackup, err := isJSONBackupFile(path)
	require.NoError(t, err)
	require.True(t, jsonBackup)
}

// New native backups have an unambiguous versioned prefix. Legacy raw frame
// punctuation is covered separately by TestJSONBackupDetectionRejectsBinaryLengthPrefix.
func TestNativeRestoreUsesVersionedPrefix(t *testing.T) {
	ctx := context.Background()
	source, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	node, err := source.CreateNode(ctx, []string{"Pad"}, map[string]any{"value": ""})
	require.NoError(t, err)
	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, source.Backup(ctx, backup))
	data, err := os.ReadFile(backup)
	require.NoError(t, err)
	require.True(t, len(data) > len("NDB-NATIVE-V2\n"))
	require.Equal(t, "NDB-NATIVE-V2\n", string(data[:len("NDB-NATIVE-V2\n")]))
	jsonBackup, err := isJSONBackupFile(backup)
	require.NoError(t, err)
	require.False(t, jsonBackup)

	control, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, control.Close()) })
	require.NoError(t, control.Restore(backup), "native engine control")
	target, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	require.NoError(t, target.Restore(ctx, backup), "DB.Restore must not classify a native backup as JSON")
	_, err = target.GetNode(ctx, node.ID)
	require.NoError(t, err)
}
