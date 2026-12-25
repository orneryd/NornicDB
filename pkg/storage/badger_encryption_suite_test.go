package storage

import (
	"bytes"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	badger "github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestBadgerEncryptionSuiteMarkerRejectsTamperAndSwitch(t *testing.T) {
	key := bytes.Repeat([]byte{0x42}, 32)
	dir := t.TempDir()
	suite, err := EnsureBadgerEncryptionSuite(dir, BadgerEncryptionXChaCha20Poly1305, key)
	require.NoError(t, err)
	require.Equal(t, BadgerEncryptionXChaCha20Poly1305, suite)
	_, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir}))
	require.ErrorIs(t, err, ErrInvalidData, "a store with a cipher marker cannot be opened as plaintext")
	_, err = EnsureBadgerEncryptionSuite(dir, BadgerEncryptionAES256, key)
	require.ErrorIs(t, err, ErrInvalidData)
	path := filepath.Join(dir, BadgerEncryptionSuiteFile)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	data[len(data)-1] ^= 1
	require.NoError(t, os.WriteFile(path, data, 0600))
	_, err = ReadBadgerEncryptionSuite(dir, key)
	require.ErrorIs(t, err, ErrInvalidData)
	_, err = ReadBadgerEncryptionSuite(dir, bytes.Repeat([]byte{0x43}, 32))
	require.ErrorIs(t, err, ErrInvalidData)
	require.NoError(t, os.WriteFile(path, []byte("NDC1short"), 0600))
	_, err = ReadBadgerEncryptionSuite(dir, key)
	require.ErrorIs(t, err, ErrInvalidData)
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte{'x'}, badgerEncryptionSuiteMarkerMaxBytes+1), 0600))
	_, err = ReadBadgerEncryptionSuite(dir, key)
	require.ErrorIs(t, err, ErrInvalidData)
}

func TestMissingMarkerRejectsExistingXChaChaDataKeys(t *testing.T) {
	key := bytes.Repeat([]byte{0x53}, 32)
	dir := t.TempDir()
	_, err := EnsureBadgerEncryptionSuite(dir, BadgerEncryptionXChaCha20Poly1305, key)
	require.NoError(t, err)
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, EncryptionKey: key, EncryptionSuite: BadgerEncryptionXChaCha20Poly1305}))
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "nornic:record", Properties: map[string]any{"value": 1}})
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	require.NoError(t, os.Remove(filepath.Join(dir, BadgerEncryptionSuiteFile)))
	_, err = EnsureBadgerEncryptionSuite(dir, BadgerEncryptionAES256, key)
	require.ErrorIs(t, err, ErrInvalidData)
	_, err = EnsureBadgerEncryptionSuite(dir, BadgerEncryptionXChaCha20Poly1305, key)
	require.ErrorIs(t, err, ErrInvalidData)
}

func TestUnmarkedLegacyAESStoreKeepsAES(t *testing.T) {
	key := bytes.Repeat([]byte{0x66}, 32)
	dir := t.TempDir()
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: dir, EncryptionKey: key}))
	require.NoError(t, err)
	_, err = engine.CreateNode(t.Context(), &Node{ID: "nornic:legacy"})
	require.NoError(t, err)
	require.NoError(t, engine.Close())
	_, err = EnsureBadgerEncryptionSuite(dir, BadgerEncryptionAES256, key)
	require.NoError(t, err)
	_, err = EnsureBadgerEncryptionSuite(dir, BadgerEncryptionXChaCha20Poly1305, key)
	require.ErrorIs(t, err, ErrInvalidData)
}

func TestNewStoreRejectsShortAESAndXChaChaKeysButLegacyAESReopens(t *testing.T) {
	for _, suite := range []string{BadgerEncryptionAES256, BadgerEncryptionXChaCha20Poly1305} {
		_, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: filepath.Join(t.TempDir(), "no-key"), EncryptionSuite: suite}))
		require.ErrorIs(t, err, ErrInvalidData, "an explicit cipher cannot open plaintext storage")
	}
	for _, size := range []int{16, 24} {
		t.Run(strconv.Itoa(size)+"-bytes", func(t *testing.T) {
			key := bytes.Repeat([]byte{0x18}, size)
			newAES := filepath.Join(t.TempDir(), "new-aes")
			_, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: newAES, EncryptionKey: key}))
			require.ErrorContains(t, err, "32 bytes")
			_, err = os.Stat(newAES)
			require.ErrorIs(t, err, os.ErrNotExist)
			_, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: filepath.Join(t.TempDir(), "new-x"), EncryptionKey: key, EncryptionSuite: BadgerEncryptionXChaCha20Poly1305}))
			require.ErrorContains(t, err, "32 bytes")

			legacy := t.TempDir()
			upstream, err := fixtureowner.TrackResult[*badger.DB](t, nil)(badger.Open(badger.DefaultOptions(legacy).WithLogger(nil).WithIndexCacheSize(4 << 20).WithEncryptionKey(key)))
			require.NoError(t, err)
			require.NoError(t, upstream.Update(func(txn *badger.Txn) error { return txn.Set([]byte("legacy-key"), []byte("legacy-value")) }))
			require.NoError(t, upstream.Close())
			reopened, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: legacy, EncryptionKey: key}))
			require.NoError(t, err)
			require.NoError(t, reopened.Close())
			_, err = fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{DataDir: legacy, EncryptionKey: key, EncryptionSuite: BadgerEncryptionAES256}))
			require.ErrorContains(t, err, "32 bytes")
		})
	}
}

func TestOpenRefusesCorruptTableBeforeServingRows(t *testing.T) {
	for _, suite := range []string{"", BadgerEncryptionAES256, BadgerEncryptionXChaCha20Poly1305} {
		t.Run("suite_"+suite, func(t *testing.T) {
			opts := BadgerOptions{DataDir: t.TempDir(), EncryptionSuite: suite, LowMemory: true}
			if suite != "" {
				opts.EncryptionKey = bytes.Repeat([]byte{0x53}, 32)
			}
			open := func() (*BadgerEngine, error) {
				return fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(opts))
			}
			engine, err := open()
			require.NoError(t, err)
			for i := range 400 {
				id := "nornic:item" + strconv.Itoa(i)
				_, err = engine.CreateNode(t.Context(), &Node{ID: NodeID(id), Labels: []string{"Item"}, Properties: map[string]any{"name": id}})
				require.NoError(t, err)
			}
			require.NoError(t, engine.Close())
			tables, err := filepath.Glob(filepath.Join(opts.DataDir, "*.sst"))
			require.NoError(t, err)
			var path string
			var contents []byte
			for _, file := range tables {
				data, err := os.ReadFile(file)
				require.NoError(t, err)
				if len(data) > len(contents) {
					contents, path = data, file
				}
			}
			require.Greater(t, len(contents), 8192)
			contents[16] ^= 1
			require.NoError(t, os.WriteFile(path, contents, 0600))
			damaged, err := open()
			if damaged != nil {
				require.NoError(t, damaged.Close())
			}
			require.Error(t, err)
			require.Nil(t, damaged)
			contents[16] ^= 1
			require.NoError(t, os.WriteFile(path, contents, 0600))
			restored, err := open()
			require.NoError(t, err)
			defer restored.Close()
			for i := range 400 {
				id := "nornic:item" + strconv.Itoa(i)
				node, err := restored.GetNode(t.Context(), NodeID(id))
				require.NoError(t, err)
				require.Equal(t, id, node.Properties["name"])
			}
		})
	}
}
