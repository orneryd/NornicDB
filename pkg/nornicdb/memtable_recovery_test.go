package nornicdb

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/audit"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEncryptedMemtableReplayFailureRequiresIndependentRecovery(t *testing.T) {
	const child = "NORNIC_TEST_MEMTABLE_RECOVERY_CHILD"
	const interrupted = 42
	cfg := testEncryptionConfig(externalTestPassword)
	cfg.Database.EncryptionSuite = storage.BadgerEncryptionXChaCha20Poly1305
	cfg.Database.WALAutoCompactionEnabled = false
	cfg.Database.AsyncWritesEnabled = false
	cfg.Memory.EmbeddingEnabled = false
	if os.Getenv(child) == "1" {
		// Only the child creates a store, in its private temporary directory.
		const dir = "fixture"
		require.NoError(t, os.Mkdir(dir, 0700))
		db, err := Open(dir, cfg)
		require.NoError(t, err)
		_, err = db.CreateNodeWithID(t.Context(), "before", []string{"Document"}, map[string]any{"part": "snapshot"})
		require.NoError(t, err)
		snapshots := filepath.Join(dir, "snapshots")
		require.NoError(t, os.MkdirAll(snapshots, 0700))
		require.NoError(t, storage.SaveStreamingSnapshot(t.Context(), db.baseStorage, filepath.Join(snapshots, "snapshot-replay.json"), storage.SnapshotOptions{
			Sequence: db.wal.Sequence(), EncryptionKey: mustReadStorageKey(t, dir, cfg),
		}))
		_, err = db.CreateNodeWithID(t.Context(), "after", []string{"Document"}, map[string]any{"part": "journal"})
		require.NoError(t, err)
		require.NoError(t, db.wal.Sync())
		os.Exit(interrupted) // Leave the actual Badger memtable for crash replay.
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
			parent := t.TempDir()
			binary, err := os.Executable()
			require.NoError(t, err)
			cmd := exec.CommandContext(t.Context(), binary, "-test.run=^TestEncryptedMemtableReplayFailureRequiresIndependentRecovery$")
			cmd.Dir = parent
			cmd.Env = append(os.Environ(), child+"=1")
			out, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			require.ErrorAs(t, err, &exited, "%s", out)
			require.Equal(t, interrupted, exited.ExitCode(), "%s", out)

			root := filepath.Join(parent, "fixture")
			tables, err := filepath.Glob(filepath.Join(root, "*.mem"))
			require.NoError(t, err)
			require.Len(t, tables, 1)
			// Model a missing region on a stopped test store only. Badger's
			// file header contains an 8-byte key ID and 12-byte base IV.
			const fileHeader = 20
			f, err := os.OpenFile(tables[0], os.O_WRONLY, 0)
			require.NoError(t, err)
			_, err = f.WriteAt(make([]byte, tc.count), fileHeader+tc.offset)
			require.NoError(t, errors.Join(err, f.Sync(), f.Close()))

			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "false")
			failed, err := Open(root, cfg)
			if failed != nil {
				_ = failed.Close()
			}
			require.ErrorContains(t, err, tc.message)
			require.FileExists(t, tables[0])
			t.Setenv("NORNICDB_AUTO_RECOVER_ON_CORRUPTION", "")
			wrong := *cfg
			wrong.Database.EncryptionPassword += "-wrong"
			failed, err = Open(root, &wrong)
			if failed != nil {
				_ = failed.Close()
			}
			require.ErrorContains(t, err, "cipher marker authentication failed")
			require.FileExists(t, tables[0])

			// With neither snapshot nor journal available there is no complete
			// recovery source; refuse to replace the damaged store.
			snapshots := filepath.Join(root, "snapshots")
			walDir := filepath.Join(root, "wal")
			require.NoError(t, os.Rename(snapshots, snapshots+".saved"))
			require.NoError(t, os.Rename(walDir, walDir+".saved"))
			failed, err = Open(root, cfg)
			if failed != nil {
				_ = failed.Close()
			}
			require.Error(t, err)
			require.FileExists(t, tables[0])
			require.NoError(t, os.Rename(snapshots+".saved", snapshots))
			require.NoError(t, os.Rename(walDir+".saved", walDir))

			// The audit log lies in the data directory by default. Recovery
			// moves that directory, and the log must stay in one piece.
			auditLog := audit.DefaultPath(root)
			auditFiles := []string{auditLog, auditLog + ".20260301T080000.000000000Z"}
			require.NoError(t, os.MkdirAll(filepath.Dir(auditLog), 0700))
			for _, path := range auditFiles {
				require.NoError(t, os.WriteFile(path, []byte(filepath.Base(path)), 0600))
			}

			for range 2 {
				recovered, err := Open(root, cfg)
				require.NoError(t, err)
				t.Cleanup(func() { _ = recovered.Close() })
				for id, part := range map[string]string{"before": "snapshot", "after": "journal"} {
					node, err := recovered.GetNode(t.Context(), id)
					require.NoError(t, err)
					require.Equal(t, part, node.Properties["part"])
				}
				require.NoError(t, recovered.Close())
			}
			preserved, err := filepath.Glob(root + ".corrupted-*")
			require.NoError(t, err)
			require.Len(t, preserved, 1)
			require.FileExists(t, filepath.Join(preserved[0], filepath.Base(tables[0])))
			for _, path := range auditFiles {
				content, err := os.ReadFile(path)
				require.NoError(t, err)
				require.Equal(t, filepath.Base(path), string(content))
			}
			require.NoDirExists(t, filepath.Dir(audit.DefaultPath(preserved[0])))
		})
	}
}

func TestMemtableReplayRecoveryScope(t *testing.T) {
	const prefix = "failed to open BadgerDB: while opening memtables err: while opening fid: 7 err: while updating skiplist err: while iterating wal: "
	const auth = "chacha20poly1305: message authentication failed"
	const padding = "invalid XChaCha20-Poly1305 log padding"
	const replay = prefix + "/tmp/data/00007.mem err: "
	for _, message := range []string{auth, padding} {
		require.True(t, looksLikeCorruption(errors.New(replay+message)))
		for _, other := range []string{
			message, "open key registry: " + message, "snapshot: " + message, "WAL: " + message,
			prefix + "/tmp/data/000007.vlog err: " + message,
			prefix + "/tmp/data/00008.mem err: " + message,
			replay + message + ": access denied",
		} {
			require.False(t, looksLikeCorruption(errors.New(other)), other)
		}
	}
	require.False(t, looksLikeCorruption(errors.New(replay+"permission denied")))
	require.False(t, looksLikeCorruption(errors.New(replay+"cipher marker authentication failed")))
}
