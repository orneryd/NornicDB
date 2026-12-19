package nornicdb

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOpenAfterInterruptedPreservation(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "data")
	preserved := data + ".corrupted-test"
	require.NoError(t, os.Mkdir(data, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(data, "MANIFEST"), []byte("original"), 0600))
	path, err := preserveCorruptedDataDir(data, preserved, os.Rename)
	require.NoError(t, err)
	require.Equal(t, preserved, path)
	original, err := os.ReadFile(filepath.Join(preserved, "MANIFEST"))
	require.NoError(t, err)
	require.Equal(t, "original", string(original))
	for range 2 {
		db, err := Open(data, plaintextTestConfig())
		if db != nil {
			require.NoError(t, db.Close())
		}
		require.ErrorContains(t, err, "previous recovery did not complete")
		require.ErrorContains(t, err, preserved)
		require.ErrorContains(t, err, "restore")
		require.NoFileExists(t, filepath.Join(data, "MANIFEST"))
	}
}

func TestOpenAfterInterruptedNativeRestore(t *testing.T) {
	ctx := t.Context()
	source, err := Open(t.TempDir(), plaintextTestConfig())
	require.NoError(t, err)
	_, err = source.CreateNode(ctx, []string{"New"}, map[string]any{"name": "restored"})
	require.NoError(t, err)
	backup := filepath.Join(t.TempDir(), "native.backup")
	require.NoError(t, source.Backup(ctx, backup))
	require.NoError(t, source.Close())
	data := t.TempDir()
	target, err := Open(data, plaintextTestConfig())
	require.NoError(t, err)
	_, err = target.CreateNode(ctx, []string{"Old"}, map[string]any{"name": "original"})
	require.NoError(t, err)
	// Force publication of the WAL boundary to fail after the validated
	// replacement. Remove the injected fault before attempting to reopen.
	marker := filepath.Join(data, nativeRestoreMarker)
	require.NoError(t, os.Mkdir(marker, 0700))
	err = target.Restore(ctx, backup)
	require.ErrorContains(t, err, "record native restore recovery boundary")
	require.NoError(t, os.Remove(marker))
	require.NoError(t, target.Close())
	for range 2 {
		reopened, err := Open(data, plaintextTestConfig())
		if reopened != nil {
			require.NoError(t, reopened.Close())
		}
		require.ErrorContains(t, err, "unfinished native restore")
		require.ErrorContains(t, err, "separate directory")
	}
}

func TestRecoveryIntentCoversMissingDestination(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	preserved := data + ".corrupted-test"
	require.NoError(t, os.Mkdir(data, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(data, "MANIFEST"), []byte("source"), 0600))
	require.PanicsWithValue(t, "interrupted", func() {
		_, _ = preserveCorruptedDataDir(data, preserved, func(old, next string) error {
			require.NoError(t, os.Rename(old, next))
			panic("interrupted")
		})
	})
	for range 2 {
		db, err := Open(data, plaintextTestConfig())
		if db != nil {
			require.NoError(t, db.Close())
		}
		require.ErrorContains(t, err, "previous recovery did not complete")
		require.ErrorContains(t, err, preserved)
		require.NoDirExists(t, data)
		require.FileExists(t, filepath.Join(preserved, "MANIFEST"))
	}
}

func TestRecoveryIntentPreservesExistingFile(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	preserved := data + ".corrupted-test"
	require.NoError(t, os.Mkdir(data, 0700))
	pending := data + ".recovery-pending"
	require.NoError(t, os.WriteFile(pending, []byte("other owner"), 0600))
	_, err := preserveCorruptedDataDir(data, preserved, os.Rename)
	require.ErrorIs(t, err, os.ErrExist)
	require.DirExists(t, data)
	require.NoDirExists(t, preserved)
	got, err := os.ReadFile(pending)
	require.NoError(t, err)
	require.Equal(t, "other owner", string(got))
	db, err := Open(data, plaintextTestConfig())
	if db != nil {
		require.NoError(t, db.Close())
	}
	require.ErrorContains(t, err, "read recovery status")
}

func TestRecoveryIntentSurvivesFailedFailureReport(t *testing.T) {
	data := filepath.Join(t.TempDir(), "data")
	preserved := data + ".corrupted-test"
	require.NoError(t, os.Mkdir(data, 0700))
	_, err := preserveCorruptedDataDir(data, preserved, os.Rename)
	require.NoError(t, err)
	status, err := readRecoveryManifest(data)
	require.NoError(t, err)
	// Block diagnostic publication. The intent already exists even when
	// the recovery process cannot write a final error report.
	require.NoError(t, os.Mkdir(filepath.Join(preserved, recoveryManifestName), 0700))
	status.Phase = RecoveryPhaseReplay
	err = finishRecoveryFailure(status, preserved, syscall.ENOSPC)
	require.ErrorIs(t, err, syscall.ENOSPC)
	require.ErrorContains(t, err, "write recovery manifest")
	db, err := Open(data, plaintextTestConfig())
	if db != nil {
		require.NoError(t, db.Close())
	}
	require.ErrorContains(t, err, "previous recovery did not complete")
	require.ErrorContains(t, err, preserved)
}
