package nornicdb

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"hash/crc32"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const (
	vlogRecoveryChild    = "NORNIC_TEST_VLOG_RECOVERY_CHILD"
	vlogRecoveryExitCode = 43
	vlogRecoveryPayload  = "vlog-tail-payload-"
)

func newEncryptedVlogRecoveryConfig() *Config {
	cfg := testEncryptionConfig(externalTestPassword)
	cfg.Database.EncryptionSuite = storage.BadgerEncryptionXChaCha20Poly1305
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Database.AsyncWritesEnabled = false
	cfg.Memory.EmbeddingEnabled = false
	return cfg
}

// runEncryptedVlogCrashFixture creates a real XChaCha encrypted store whose
// acknowledged large value reaches the native Badger value log, then exits
// without closing so the next open must iterate the encrypted vlog tail.
func runEncryptedVlogCrashFixture(t *testing.T, cfg *Config, payload string) {
	t.Helper()
	const dir = "fixture"
	require.NoError(t, os.Mkdir(dir, 0700))
	db, err := Open(dir, cfg)
	require.NoError(t, err)
	_, err = db.ExecuteCypher(t.Context(), "CREATE CONSTRAINT doc_id FOR (n:Document) REQUIRE n.id IS UNIQUE", nil)
	require.NoError(t, err)
	_, err = db.CreateNodeWithID(t.Context(), "before", []string{"Document"}, map[string]any{
		"part": "snapshot", "id": "before",
	})
	require.NoError(t, err)
	snapshots := filepath.Join(dir, "snapshots")
	require.NoError(t, os.MkdirAll(snapshots, 0700))
	require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), db.baseStorage, filepath.Join(snapshots, "snapshot-replay.json"), storage.SnapshotOptions{
		Sequence: db.wal.Sequence(), EncryptionKey: mustReadStorageKey(t, dir, cfg),
	}))
	_, err = db.CreateNodeWithID(t.Context(), "after", []string{"Document"}, map[string]any{
		"part": "journal", "id": "after", "payload": payload,
	})
	require.NoError(t, err)
	require.NoError(t, db.wal.Sync())
	os.Exit(vlogRecoveryExitCode)
}

func crashEncryptedVlogFixture(t *testing.T, testName string, cfg *Config, payload string) string {
	t.Helper()
	parent := t.TempDir()
	binaryPath, err := os.Executable()
	require.NoError(t, err)
	cmd := exec.CommandContext(t.Context(), binaryPath, "-test.run=^"+testName+"$")
	cmd.Dir = parent
	cmd.Env = append(os.Environ(), vlogRecoveryChild+"=1")
	out, err := cmd.CombinedOutput()
	var exited *exec.ExitError
	require.ErrorAs(t, err, &exited, "%s", out)
	require.Equal(t, vlogRecoveryExitCode, exited.ExitCode(), "%s", out)
	return filepath.Join(parent, "fixture")
}

func vlogFID(t *testing.T, path string) uint64 {
	t.Helper()
	stem := strings.TrimSuffix(filepath.Base(path), ".vlog")
	fid, err := strconv.ParseUint(stem, 10, 32)
	require.NoError(t, err)
	return fid
}

func vlogTailPath(t *testing.T, root string) string {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(root, "*.vlog"))
	require.NoError(t, err)
	require.NotEmpty(t, paths)
	tail := paths[0]
	tailFID := vlogFID(t, tail)
	for _, path := range paths[1:] {
		if fid := vlogFID(t, path); fid > tailFID {
			tail, tailFID = path, fid
		}
	}
	return tail
}

// corruptEncryptedVlogTail models a truncated XChaCha encrypted vlog tail on a
// stopped test store. Badger's value log header is 20 bytes: an 8-byte key ID
// and a 12-byte base IV.
func corruptEncryptedVlogTail(t *testing.T, tail string, offset int64, count int) {
	t.Helper()
	const fileHeader = 20
	f, err := os.OpenFile(tail, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt(make([]byte, count), fileHeader+offset)
	require.NoError(t, errors.Join(err, f.Sync(), f.Close()))
}

// assertEncryptedVlogRecovered checks the snapshot/journal nodes, the large
// journal payload, and the schema restored from the same recovery source.
func assertEncryptedVlogRecovered(t *testing.T, recovered *DB, payload string) {
	t.Helper()
	for id, part := range map[string]string{"before": "snapshot", "after": "journal"} {
		node, err := recovered.GetNode(t.Context(), id)
		require.NoError(t, err)
		require.Equal(t, part, node.Properties["part"])
		require.Equal(t, id, node.Properties["id"])
	}
	after, err := recovered.GetNode(t.Context(), "after")
	require.NoError(t, err)
	require.Equal(t, payload, after.Properties["payload"])

	definition, err := storage.NewNamespacedEngine(recovered.GetBaseStorageForManager(), recovered.defaultDatabaseName()).GetSchema().ExportDefinition(t.Context())
	require.NoError(t, err)
	require.Len(t, definition.Constraints, 1)
	require.Equal(t, "doc_id", definition.Constraints[0].Name)
	_, err = recovered.ExecuteCypher(t.Context(), "CREATE (:Document {id:'before'})", nil)
	require.ErrorContains(t, err, "UNIQUE", "restored UNIQUE constraint must reject a duplicate")
}

// reopenEncryptedVlogRecovery opens the recovered store twice so the assertions
// prove the recovered nodes, payload and schema survive an independent reopen.
func reopenEncryptedVlogRecovery(t *testing.T, root string, cfg *Config, payload, originalTail string) []string {
	t.Helper()
	for range 2 {
		recovered, err := Open(root, cfg)
		require.NoError(t, err)
		t.Cleanup(func() { _ = recovered.Close() })
		assertEncryptedVlogRecovered(t, recovered, payload)
		require.NoError(t, recovered.Close())
	}
	preserved, err := filepath.Glob(root + ".corrupted-*")
	require.NoError(t, err)
	require.Len(t, preserved, 1)
	require.FileExists(t, filepath.Join(preserved[0], filepath.Base(originalTail)))
	return preserved
}

func TestEncryptedVlogTailFailureRequiresIndependentRecovery(t *testing.T) {
	payload := strings.Repeat(vlogRecoveryPayload, 200000)
	cfg := newEncryptedVlogRecoveryConfig()
	if os.Getenv(vlogRecoveryChild) == "1" {
		runEncryptedVlogCrashFixture(t, cfg, payload)
	}

	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	for _, tc := range []struct {
		name    string
		offset  int64
		count   int
		message string
	}{
		{"missing record start", 0, 5, "invalid XChaCha20-Poly1305 log padding"},
		{"incomplete record", 20, 16, "chacha20poly1305: message authentication failed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("refuses without independent recovery source", func(t *testing.T) {
				root := crashEncryptedVlogFixture(t, "TestEncryptedVlogTailFailureRequiresIndependentRecovery", cfg, payload)
				tail := vlogTailPath(t, root)
				corruptEncryptedVlogTail(t, tail, tc.offset, tc.count)

				// With recovery disabled the raw encrypted-tail failure stays visible.
				t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "false")
				failed, err := Open(root, cfg)
				if failed != nil {
					_ = failed.Close()
				}
				require.ErrorContains(t, err, "During db.vlog.open")
				require.ErrorContains(t, err, "while iterating over")
				require.ErrorContains(t, err, tc.message)
				require.FileExists(t, tail)

				// An invalid key stays visible and does not move the store.
				t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
				wrong := *cfg
				wrong.Database.EncryptionPassword += "-wrong"
				failed, err = Open(root, &wrong)
				if failed != nil {
					_ = failed.Close()
				}
				require.ErrorContains(t, err, "cipher marker authentication failed")
				require.FileExists(t, tail)

				// With neither a verified snapshot nor a complete initial
				// journal there is no independent recovery source; refuse to
				// replace the damaged store.
				snapshots := filepath.Join(root, "snapshots")
				walDir := filepath.Join(root, "wal")
				require.NoError(t, os.Rename(snapshots, snapshots+".saved"))
				require.NoError(t, os.Rename(walDir, walDir+".saved"))
				failed, err = Open(root, cfg)
				if failed != nil {
					_ = failed.Close()
				}
				require.Error(t, err)
				require.ErrorContains(t, err, "During db.vlog.open")
				require.ErrorContains(t, err, tc.message)
				require.FileExists(t, tail)
				preserved, err := filepath.Glob(root + ".corrupted-*")
				require.NoError(t, err)
				require.Empty(t, preserved)
			})

			t.Run("recovers from verified snapshot and journal", func(t *testing.T) {
				root := crashEncryptedVlogFixture(t, "TestEncryptedVlogTailFailureRequiresIndependentRecovery", cfg, payload)
				tail := vlogTailPath(t, root)
				corruptEncryptedVlogTail(t, tail, tc.offset, tc.count)

				reopenEncryptedVlogRecovery(t, root, cfg, payload, tail)
			})

			t.Run("recovers from complete initial journal", func(t *testing.T) {
				root := crashEncryptedVlogFixture(t, "TestEncryptedVlogTailFailureRequiresIndependentRecovery", cfg, payload)
				tail := vlogTailPath(t, root)
				corruptEncryptedVlogTail(t, tail, tc.offset, tc.count)

				// Hide the snapshot so the verified complete initial journal is
				// the only independent recovery source.
				snapshots := filepath.Join(root, "snapshots")
				require.NoError(t, os.Rename(snapshots, snapshots+".saved"))
				preserved := reopenEncryptedVlogRecovery(t, root, cfg, payload, tail)
				require.NoDirExists(t, filepath.Join(preserved[0], "snapshots"))
				require.DirExists(t, filepath.Join(preserved[0], "snapshots.saved"))

				manifestBytes, err := os.ReadFile(filepath.Join(preserved[0], "recovery-manifest.json"))
				require.NoError(t, err)
				var manifest RecoveryStatus
				require.NoError(t, json.Unmarshal(manifestBytes, &manifest))
				require.Equal(t, RecoveryPhaseComplete, manifest.Phase)
				require.Empty(t, manifest.SnapshotPath)
				require.Greater(t, manifest.WALEntries, uint64(0))
				require.Greater(t, manifest.Applied, 0)
			})
		})
	}
}

// Authenticated journal frames altered away from the tail are never truncated,
// skipped or replaced by vlog-tail recovery.
func TestEncryptedVlogRecoveryRefusesTamperedJournal(t *testing.T) {
	payload := strings.Repeat(vlogRecoveryPayload, 200000)
	cfg := newEncryptedVlogRecoveryConfig()
	if os.Getenv(vlogRecoveryChild) == "1" {
		runEncryptedVlogCrashFixture(t, cfg, payload)
	}

	t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
	root := crashEncryptedVlogFixture(t, "TestEncryptedVlogRecoveryRefusesTamperedJournal", cfg, payload)
	tail := vlogTailPath(t, root)
	corruptEncryptedVlogTail(t, tail, 0, 5)

	active := filepath.Join(root, "wal", "wal.log")
	raw, err := os.ReadFile(active)
	require.NoError(t, err)
	const frameHeader = 9
	require.Greater(t, len(raw), frameHeader)
	frameSize := int64(binary.LittleEndian.Uint32(raw[5:frameHeader]))
	frameLen := (frameHeader + frameSize + 4 + 8 + 7) &^ 7
	require.Greater(t, int64(len(raw)), frameLen, "journal must hold frames after the tampered non-tail frame")
	stored := raw[frameHeader : frameHeader+int(frameSize)]
	stored[len(stored)-1] ^= 0xff
	binary.LittleEndian.PutUint32(raw[frameHeader+int(frameSize):], crc32.Checksum(stored, crc32.MakeTable(crc32.Castagnoli)))
	require.NoError(t, os.WriteFile(active, raw, 0o600))

	failed, err := Open(root, cfg)
	if failed != nil {
		_ = failed.Close()
	}
	require.ErrorContains(t, err, "frame authentication failed")
	require.FileExists(t, tail)
	preserved, err := filepath.Glob(root + ".corrupted-*")
	require.NoError(t, err)
	require.Empty(t, preserved)
}

func TestEncryptedLogReplayRecoveryScope(t *testing.T) {
	const badgerOpen = "failed to open BadgerDB: "
	const memChain = badgerOpen + "while opening memtables err: while opening fid: 7 err: while updating skiplist err: while iterating wal: "
	const memFile = "/tmp/data/00007.mem err: "
	const vlogChain = badgerOpen + "During db.vlog.open err: while iterating over: "
	const vlogFile = "/tmp/data/000001.vlog err: "
	const auth = "chacha20poly1305: message authentication failed"
	const padding = "invalid XChaCha20-Poly1305 log padding"
	for _, cause := range []string{auth, padding} {
		require.True(t, looksLikeCorruption(errors.New(memChain+memFile+cause)))
		require.True(t, looksLikeCorruption(errors.New(vlogChain+vlogFile+cause)))
		for _, other := range []string{
			cause,
			"open key registry: " + cause,
			"snapshot: " + cause,
			"WAL: " + cause,
			memChain + "/tmp/data/00007.vlog err: " + cause,
			memChain + "/tmp/data/00008.mem err: " + cause,
			memChain + memFile + cause + ": access denied",
			vlogChain + memFile + cause,
			vlogChain + "/tmp/data/00007.vlog err: " + cause,
			vlogChain + "/tmp/data/000001.vlog err: " + cause + ": access denied",
			badgerOpen + "while iterating over: /tmp/data/000001.vlog err: " + cause,
			badgerOpen + "During db.vlog.open err: Open existing file: \"/tmp/data/000001.vlog\" err: " + cause,
			badgerOpen + "During db.vlog.open err: while iterating over: /tmp/data/000001.vlog err: cipher marker authentication failed: " + cause,
		} {
			require.False(t, looksLikeCorruption(errors.New(other)), other)
		}
	}
	require.False(t, looksLikeCorruption(errors.New(vlogChain+vlogFile+"permission denied")))
	require.False(t, looksLikeCorruption(errors.New(vlogChain+vlogFile+"cipher marker authentication failed")))
	require.False(t, looksLikeCorruption(errors.New(vlogChain+vlogFile+"invalid XChaCha20-Poly1305 log record")))
}
