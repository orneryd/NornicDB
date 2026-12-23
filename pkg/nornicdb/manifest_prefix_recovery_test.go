package nornicdb

import (
	"encoding/binary"
	"hash/crc32"
	"os"
	"path/filepath"
	"testing"

	"github.com/dgraph-io/badger/v4/pb"
	"github.com/dgraph-io/badger/v4/table"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

func manifestTestBoundaries(t *testing.T, raw []byte) []int {
	t.Helper()
	require.GreaterOrEqual(t, len(raw), 8)
	boundaries := []int{8}
	for off := 8; off < len(raw); {
		length := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 8 + length
		require.LessOrEqual(t, off, len(raw))
		boundaries = append(boundaries, off)
	}
	return boundaries
}

func appendManifestTestChange(t *testing.T, dir string, changes []*pb.ManifestChange) {
	t.Helper()
	payload, err := proto.Marshal(&pb.ManifestChangeSet{Changes: changes})
	require.NoError(t, err)
	var frame [8]byte
	binary.BigEndian.PutUint32(frame[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.Checksum(payload, crc32.MakeTable(crc32.Castagnoli)))
	path := filepath.Join(dir, "MANIFEST")
	protected, err := os.OpenFile(path, os.O_WRONLY|os.O_APPEND, 0o600)
	require.NoError(t, err)
	_, err = protected.Write(append(frame[:], payload...))
	require.NoError(t, err)
	require.NoError(t, protected.Close())
}

func nextTableTestPath(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	var maxID uint64
	for _, entry := range entries {
		if id, ok := table.ParseFileID(entry.Name()); ok && id > maxID {
			maxID = id
		}
	}
	return filepath.Join(dir, table.IDToFilename(maxID+1))
}

func singleTableStore(t *testing.T, cfg *Config) string {
	t.Helper()
	dir := t.TempDir()
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	_, err = db.CreateNodeWithID(t.Context(), "one", []string{"Doc"}, map[string]any{"id": "one"})
	require.NoError(t, err)
	require.NoError(t, db.Close())
	tables, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	require.NoError(t, err)
	require.Len(t, tables, 1)
	return dir
}

// A legacy journal can omit acknowledged entity images. When its MANIFEST is
// a complete-record prefix that omits an existing SST, opening Badger would
// delete that table before the recovery baseline exists.
func TestLegacyManifestPrefixDoesNotDeleteUnnamedSST(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		fixture string
	}{
		{name: "plaintext", fixture: "s05-b6-recovery.zip"},
		{name: "encrypted", fixture: "s05-b6-encrypted-upgrade.zip"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			testLegacyManifestPrefix(t, scenario.fixture, scenario.name == "encrypted")
		})
	}
}

func testLegacyManifestPrefix(t *testing.T, fixtureName string, encrypted bool) {
	t.Helper()
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	cfg := plaintextTestConfig()
	if encrypted {
		cfg = DefaultConfig()
		cfg.Database.EncryptionEnabled = true
		cfg.Database.EncryptionPassword = "historical-fixture-password"
	}
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Database.AllowStorageUpgrade = true
	fixture := filepath.Join("testdata", fixtureName)

	full := fixtureowner.ExtractZip(t, fixture, "data/")
	recovered, err := Open(full, cfg)
	require.NoError(t, err)
	before, err := recovered.ExecuteCypher(t.Context(), "MATCH (n:Before) RETURN n.value", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"stable"}}, before.Rows)
	after, err := recovered.ExecuteCypher(t.Context(), "MATCH (n:After) RETURN n.value", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"must-recover"}}, after.Rows)
	require.NoError(t, recovered.Close())

	dir := fixtureowner.ExtractZip(t, fixture, "data/")
	manifestPath := filepath.Join(dir, "MANIFEST")
	raw, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	bounds := manifestTestBoundaries(t, raw)
	require.GreaterOrEqual(t, len(bounds), 2)
	require.NoError(t, os.Truncate(manifestPath, int64(bounds[len(bounds)-2])))
	truncated, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	lastTable := filepath.Join(dir, "000003.sst")
	lastTableBefore, err := os.ReadFile(lastTable)
	require.NoError(t, err)

	opened, openErr := Open(dir, cfg)
	if opened != nil {
		_ = opened.Close()
	}
	require.Nil(t, opened)
	require.ErrorIs(t, openErr, errDamagedManifest)
	require.ErrorContains(t, openErr, "MANIFEST does not name every table file")
	var unavailable *StoreUnavailableError
	require.ErrorAs(t, openErr, &unavailable)
	require.FileExists(t, historicalRecoveryBaselinePath(dir))
	require.FileExists(t, lastTable)
	manifestAfter, err := os.ReadFile(manifestPath)
	require.NoError(t, err)
	require.Equal(t, truncated, manifestAfter)
	lastTableAfter, err := os.ReadFile(lastTable)
	require.NoError(t, err)
	require.Equal(t, lastTableBefore, lastTableAfter)
}

// Badger legitimately removes unreferenced SSTs left by a crash between table
// creation or deletion and its MANIFEST record. Normal opens must keep that
// recovery.
func TestOrdinaryOpenRemovesLegitimateOrphanTable(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false

	for _, tc := range []struct {
		name             string
		manifestDeletion bool
	}{
		{name: "crash-before-manifest-create"},
		{name: "crash-after-manifest-delete-before-unlink", manifestDeletion: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := singleTableStore(t, cfg)
			live, err := filepath.Glob(filepath.Join(dir, "*.sst"))
			require.NoError(t, err)
			orphan := nextTableTestPath(t, dir)
			data, err := os.ReadFile(live[0])
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(orphan, data, 0o600))
			orphanID, ok := table.ParseFileID(filepath.Base(orphan))
			require.True(t, ok)
			if tc.manifestDeletion {
				appendManifestTestChange(t, dir, []*pb.ManifestChange{{
					Id:          orphanID,
					Op:          pb.ManifestChange_CREATE,
					Level:       0,
					Compression: 1,
				}})
				appendManifestTestChange(t, dir, []*pb.ManifestChange{{
					Id: orphanID,
					Op: pb.ManifestChange_DELETE,
				}})
			}

			db, err := Open(dir, cfg)
			require.NoError(t, err)
			rows, err := db.ExecuteCypher(t.Context(), "MATCH (n:Doc) RETURN n.id", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{"one"}}, rows.Rows)
			require.NoFileExists(t, orphan)
			require.NoError(t, db.Close())
		})
	}
}

// The pending legacy baseline gate is conservative: even a legitimate
// unreferenced table blocks that open until the operator resolves the store.
func TestPendingLegacyBaselineRefusesUnreferencedTable(t *testing.T) {
	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	cfg := plaintextTestConfig()
	cfg.Memory.EmbeddingEnabled = false
	cfg.Memory.AutoLinksEnabled = false
	cfg.Memory.DecayEnabled = false
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Database.AllowStorageUpgrade = true

	dir := fixtureowner.ExtractZip(t, filepath.Join("testdata", "s05-b6-recovery.zip"), "data/")
	source, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	require.NoError(t, err)
	require.NotEmpty(t, source)
	orphan := nextTableTestPath(t, dir)
	data, err := os.ReadFile(source[0])
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(orphan, data, 0o600))

	opened, openErr := Open(dir, cfg)
	if opened != nil {
		_ = opened.Close()
	}
	require.Nil(t, opened)
	require.ErrorIs(t, openErr, errDamagedManifest)
	require.ErrorContains(t, openErr, "MANIFEST does not name every table file")
	require.FileExists(t, orphan)
	require.FileExists(t, historicalRecoveryBaselinePath(dir))
}
