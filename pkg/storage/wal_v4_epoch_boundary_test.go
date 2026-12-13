package storage

import (
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// Historical authorities allowed short hex fields. The upgrade always writes
// fixed-width coordinates so it can remap them without moving other records.
func TestV4UpgradePreflightsSealedEpochSize(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for _, tc := range []struct {
		name  string
		extra int
	}{{"exact", 0}, {"one_byte_over", 1}} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			frame := walPropertyEpochFrame{Format: 1, Epoch: &WALPropertyEpoch{state: &walPropertyEpochState{
				Version: 1, ID: "x", DictionaryID: "dictionary", Bindings: []byte{1},
			}}, Through: "0000000000000000", Last: "0000000000000001"}
			probe, err := encodeWALPropertyEpochFrame(frame, 1, time.Unix(1_794_000_001, 0).UTC())
			require.NoError(t, err)
			frame.Epoch.state.ID = strings.Repeat("x", 1+int(walMaxEntrySize)-len(probe)+tc.extra)
			frame.Through, frame.Last = "0", "1"
			data, err := json.Marshal(frame)
			require.NoError(t, err)
			raw := b6HistoricalFrame(t, 1, OpCheckpoint, data)
			require.Less(t, int(binary.LittleEndian.Uint32(raw[5:])), int(walMaxEntrySize))
			if tc.extra != 0 {
				engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, LowMemory: true}))
				require.NoError(t, err)
				require.NoError(t, engine.writeSchemaVersion(storageVersionEdgeAdjacencyV3))
				require.NoError(t, engine.Close())
			}
			walDir := filepath.Join(dir, "wal")
			require.NoError(t, os.MkdirAll(walDir, 0700))
			path := filepath.Join(walDir, "wal.log")
			require.NoError(t, os.WriteFile(path, raw, 0600))
			if tc.extra == 0 {
				require.NoError(t, ValidateWALFormat(walDir, WALValidateV4Upgrade))
				target := filepath.Join(dir, "converted")
				require.NoError(t, upgradeWALFileV4(path, target, true, nil))
				converted, err := os.ReadFile(target)
				require.NoError(t, err)
				require.Equal(t, int(walMaxEntrySize), int(binary.LittleEndian.Uint32(converted[5:])))
				return
			}
			before := walDirDigest(t, walDir)
			const reason = "property dictionary epoch exceeds maximum frame size"
			for attempt := 0; attempt < 2; attempt++ {
				require.ErrorContains(t, ValidateWALFormat(walDir, WALValidateV4Upgrade), reason)
				failed, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, LowMemory: true, AllowStorageUpgrade: true, CatalogUpgradeV4: graphOnlyCatalogUpgradeV4()}))
				require.ErrorContains(t, err, reason)
				require.Nil(t, failed)
				require.Equal(t, before, walDirDigest(t, walDir))
				require.NoDirExists(t, walDir+v4WALBackupSuffix)
				read, err := fixtureowner.TrackResult[*badger.DB](t, nil)(badger.Open(badger.DefaultOptions(dir).WithReadOnly(true).WithLogger(nil)))
				require.NoError(t, err)
				require.ErrorIs(t, read.View(func(tx *badger.Txn) error { _, err := tx.Get(v4WALRecoveryKey); return err }), badger.ErrKeyNotFound)
				require.NoError(t, read.Close())
			}
		})
	}
}
