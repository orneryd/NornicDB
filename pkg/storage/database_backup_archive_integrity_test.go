package storage

import (
	"archive/zip"
	"bytes"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	"github.com/stretchr/testify/require"
)

func TestSealedArchiveIntegrity(t *testing.T) {
	db := createTestBadgerEngine(t)
	_, err := db.CreateNode(t.Context(), &Node{ID: "archive:one"})
	require.NoError(t, err)
	id, key := uuid.NewString(), bytes.Repeat([]byte{0x71}, 32)
	dir := t.TempDir()
	path := filepath.Join(dir, "full.backup")
	require.NoError(t, WriteDatabaseBackupArchiveWithKey(t.Context(), path, map[string]Engine{"": db, id: db}, key))
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	open := func(t *testing.T, data []byte) (*DatabaseBackupArchive, error) {
		file := filepath.Join(t.TempDir(), "fixture.backup")
		require.NoError(t, os.WriteFile(file, data, 0600))
		f, err := os.Open(file)
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, f.Close()) })
		return ReadDatabaseBackupArchive(f)
	}
	t.Run("original", func(t *testing.T) {
		a, err := open(t, data)
		require.NoError(t, err)
		require.NotNil(t, a)
		require.True(t, a.Sealed)
		for _, bad := range [][]byte{nil, bytes.Repeat([]byte{0x74}, 32)} {
			r, err := a.OpenMember("", bad)
			require.Error(t, err)
			require.Nil(t, r)
		}
		for _, name := range []string{"", id} {
			r, err := a.OpenMember(name, key)
			require.NoError(t, err)
			n, err := io.Copy(io.Discard, r)
			require.NoError(t, err)
			require.Positive(t, n)
			require.NoError(t, r.Close())
		}
	})
	t.Run("legacy", func(t *testing.T) {
		var buf bytes.Buffer
		buf.WriteString("NORNICDB-SEALED\n")
		archiveID := bytes.Repeat([]byte{0x36}, 32)
		buf.Write(archiveID)
		z := zip.NewWriter(&buf)
		require.NoError(t, z.SetComment(backupArchiveEncryptedSource))
		w, err := z.CreateHeader(&zip.FileHeader{Name: backupSharedMember, Method: zip.Store})
		require.NoError(t, err)
		identity := string(archiveID) + backupArchiveEncryptedSource + "\x00" + backupSharedMember
		require.NoError(t, writeSealedBackup(w, key, identity, func(out io.Writer) error {
			_, err := io.WriteString(out, "legacy data")
			return err
		}))
		require.NoError(t, z.Close())
		a, err := open(t, buf.Bytes())
		require.NoError(t, err)
		require.True(t, a.RequiresEncryption)
		r, err := a.OpenMember("", key)
		require.NoError(t, err)
		got, err := io.ReadAll(r)
		require.NoError(t, err)
		require.Equal(t, "legacy data", string(got))
		require.NoError(t, r.Close())
	})
	t.Run("cannot strip archive tag", func(t *testing.T) {
		old := bytes.Clone(data[:len(data)-32])
		copy(old, "NORNICDB-SEALED\n")
		a, err := open(t, old)
		require.NoError(t, err)
		r, err := a.OpenMember("", key)
		if err == nil {
			_, err = io.ReadAll(r)
			require.NoError(t, r.Close())
		}
		require.Error(t, err)
	})
	local := bytes.Index(data, []byte("PK\x03\x04"))
	central := bytes.LastIndex(data, []byte("PK\x01\x02"))
	require.Positive(t, local)
	require.Positive(t, central)
	for name, index := range map[string]int{"local-date": local + 12, "central-date": central + 14, "end": len(data) - 1, "member": local + 30 + len(backupArchivePrefix) + 64} {
		t.Run(name, func(t *testing.T) {
			changed := bytes.Clone(data)
			changed[index] ^= 0x80
			a, err := open(t, changed)
			require.NoError(t, err)
			for _, name := range []string{"", id} {
				r, err := a.OpenMember(name, key)
				require.ErrorIs(t, err, ErrInvalidData)
				require.Nil(t, r)
			}
		})
	}
}
