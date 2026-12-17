package nornicdb

import (
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"os"
	"path/filepath"
	"testing"
)

func TestRejectDefaultDatabaseSeparatorBeforeOpen(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Database.DefaultDatabase = "tenant:child"
	dir := filepath.Join(t.TempDir(), "unused")
	db, err := Open(dir, cfg)
	require.ErrorIs(t, err, storage.ErrInvalidDatabaseName)
	require.Nil(t, db)
	_, err = os.Stat(dir)
	require.ErrorIs(t, err, os.ErrNotExist)
}
