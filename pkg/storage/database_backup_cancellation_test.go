package storage

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"
)

type cancelBackupWriter struct{ cancel context.CancelFunc }

func (w cancelBackupWriter) Write(data []byte) (int, error) {
	w.cancel()
	return len(data), nil
}

func TestNativeBackupToReportsCancellationDuringWrite(t *testing.T) {
	engine := createTestBadgerEngine(t)
	_, err := engine.CreateNode(t.Context(), &Node{ID: "backup:node"})
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.ErrorIs(t, engine.BackupTo(ctx, cancelBackupWriter{cancel: cancel}), context.Canceled)
	require.NoError(t, engine.BackupTo(t.Context(), io.Discard))
}

type cancelingBackupStore struct {
	Engine
	cancel context.CancelFunc
}

func (s cancelingBackupStore) BackupTo(_ context.Context, dst io.Writer) error {
	_, err := io.WriteString(dst, "unfinished backup")
	s.cancel()
	return err
}

func TestDatabaseBackupCancellationPreservesPublishedFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "existing.backup")
	require.NoError(t, os.WriteFile(path, []byte("previous backup"), 0o600))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	require.ErrorIs(t, WriteNativeDatabaseBackup(ctx, path, cancelingBackupStore{cancel: cancel}), context.Canceled)
	requireOnlyPreviousBackup(t, path)
}

func requireOnlyPreviousBackup(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, "previous backup", string(data))
	entries, err := os.ReadDir(filepath.Dir(path))
	require.NoError(t, err)
	require.Len(t, entries, 1, "temporary backup removed")
}
