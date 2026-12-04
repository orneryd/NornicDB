package multidb

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type cancelAfterBackupHeader struct {
	source io.Reader
	cancel context.CancelFunc
}

func (r cancelAfterBackupHeader) Read(data []byte) (int, error) {
	n, err := r.source.Read(data[:min(len(data), 8)])
	r.cancel()
	return n, err
}

func TestOfflineRestoreCancellationStopsNativeLoad(t *testing.T) {
	manager, backing := newCatalogPublicationProbe(t)
	t.Cleanup(func() { _ = manager.Close() })
	var backup bytes.Buffer
	require.NoError(t, backing.native.BackupTo(t.Context(), &backup))
	require.Greater(t, backup.Len(), 8)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	directory := t.TempDir()
	inspect := func(*storage.BadgerEngine) error { return nil }
	reader := cancelAfterBackupHeader{source: bytes.NewReader(backup.Bytes()), cancel: cancel}
	require.ErrorIs(t, restoreNativeStore(ctx, directory, nil, reader, inspect), context.Canceled)
	require.NoError(t, restoreNativeStore(t.Context(), directory, nil, bytes.NewReader(backup.Bytes()), inspect), "cancel releases the temporary store handle")
}

func TestOfflineRestoreRequiresOptInForHistoricalNativeStream(t *testing.T) {
	manager, backing := newCatalogPublicationProbe(t)
	t.Cleanup(func() { _ = manager.Close() })
	var backup bytes.Buffer
	require.NoError(t, backing.native.BackupTo(t.Context(), &backup))
	const prefix = "NDB-NATIVE-V2\n"
	const footerSize = 64
	data := backup.Bytes()
	require.True(t, bytes.HasPrefix(data, []byte(prefix)))
	require.Greater(t, len(data), len(prefix)+footerSize)
	legacy := data[len(prefix) : len(data)-footerSize]
	path := filepath.Join(t.TempDir(), "historical.native")
	require.NoError(t, os.WriteFile(path, legacy, 0o600))
	destination := filepath.Join(t.TempDir(), "restored")
	require.ErrorContains(t, RestoreDatabaseBackup(t.Context(), path, destination), "completion proof")
	require.NoDirExists(t, destination)
	require.NoError(t, RestoreDatabaseBackupWithOptions(t.Context(), path, destination, nil, nil, nil,
		OfflineRestoreOptions{AllowLegacyUnframedBackup: true}))
	require.DirExists(t, destination)
}
