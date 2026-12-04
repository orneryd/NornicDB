package multidb

import (
	"bytes"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func legacyBackupFixture(t *testing.T) ([]byte, []byte) {
	t.Helper()
	ctx := t.Context()
	manager, backing := newCatalogPublicationProbe(t)
	t.Cleanup(func() { require.NoError(t, manager.Close()) })
	_, err := backing.native.CreateNode(ctx, &storage.Node{ID: "nornic:one", Labels: []string{"Doc"}, Properties: map[string]any{"name": "first frame"}})
	require.NoError(t, err)
	var current bytes.Buffer
	require.NoError(t, backing.native.BackupTo(ctx, &current))
	const prefix = "NDB-NATIVE-V2\n"
	require.True(t, bytes.HasPrefix(current.Bytes(), []byte(prefix)))
	require.Greater(t, current.Len(), len(prefix)+64+8)
	raw := current.Bytes()[len(prefix) : current.Len()-64]
	firstFrameSize := binary.LittleEndian.Uint64(raw[:8])
	require.LessOrEqual(t, firstFrameSize, uint64(len(raw)-8))
	extendedRaw := append(append([]byte(nil), raw...), raw...)
	completeFramePrefix := append([]byte(nil), extendedRaw[:8+int(firstFrameSize)]...)
	// The first framed record is a valid prefix of a longer raw stream. The
	// historical format cannot distinguish this from a complete backup.
	require.Greater(t, len(extendedRaw), len(completeFramePrefix))
	return raw, completeFramePrefix
}

func TestOfflineRestoreRejectsCompleteFramePrefix(t *testing.T) {
	ctx := t.Context()
	_, completeFramePrefix := legacyBackupFixture(t)
	path := filepath.Join(t.TempDir(), "legacy.backup")
	require.NoError(t, os.WriteFile(path, completeFramePrefix, 0600))

	defaultDestination := filepath.Join(t.TempDir(), "default")
	err := RestoreDatabaseBackup(ctx, path, defaultDestination)
	require.ErrorContains(t, err, "completion proof")
	require.NoDirExists(t, defaultDestination, "default restore must not publish a partial database")
}

func TestOfflineRestoreLegacyOptInSalvagesNewDestination(t *testing.T) {
	ctx := t.Context()
	raw, _ := legacyBackupFixture(t)
	path := filepath.Join(t.TempDir(), "legacy.backup")
	require.NoError(t, os.WriteFile(path, raw, 0600))
	legacyDestination := filepath.Join(t.TempDir(), "legacy")
	require.NoError(t, RestoreDatabaseBackupWithOptions(ctx, path, legacyDestination, nil, nil, nil,
		OfflineRestoreOptions{AllowLegacyUnframedBackup: true}))
	recovered, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(legacyDestination))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, recovered.Close()) })
	_, err = recovered.GetNode(ctx, "nornic:one")
	require.NoError(t, err)
}
