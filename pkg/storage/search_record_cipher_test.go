package storage

import (
	"bytes"
	"io"
	"path/filepath"
	"testing"

	"github.com/google/uuid"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func TestSearchRecordCipherBindsARecordToItsPlace(t *testing.T) {
	for _, suite := range []snapshotEnvelopeSuite{snapshotEnvelopeSuiteAES256GCM, snapshotEnvelopeSuiteXChaCha20Poly1305} {
		root := &SearchCheckpointCipher{key: bytes.Repeat([]byte{7}, 32), suite: suite}
		header := bytes.Repeat([]byte{1}, 64)
		records, err := root.Records(header)
		require.NoError(t, err)
		content := []byte("sixteen bytes ok")
		sealed, err := records.Seal(nil, content, 5)
		require.NoError(t, err)
		require.Len(t, sealed, len(content)+root.RecordOverhead())
		require.False(t, bytes.Contains(sealed, content))
		again, err := records.Seal(nil, content, 5)
		require.NoError(t, err)
		require.NotEqual(t, sealed, again, "the nonce is new for every record")

		into := make([]byte, 0, len(content))
		opened, err := records.Open(into, sealed, 5)
		require.NoError(t, err)
		require.Equal(t, content, opened)
		require.Same(t, &into[:1][0], &opened[0], "opened into the caller's buffer")

		_, err = records.Open(nil, sealed, 6)
		require.ErrorIs(t, err, ErrSearchRecord)
		for i := range sealed {
			changed := bytes.Clone(sealed)
			changed[i] ^= 1
			_, err = records.Open(nil, changed, 5)
			require.ErrorIs(t, err, ErrSearchRecord)
			_, err = records.Open(nil, sealed[:i], 5)
			require.ErrorIs(t, err, ErrSearchRecord)
		}
		for i := range header {
			changed := bytes.Clone(header)
			changed[i] ^= 1
			other, err := root.Records(changed)
			require.NoError(t, err)
			_, err = other.Open(nil, sealed, 5)
			require.ErrorIs(t, err, ErrSearchRecord, "header byte %d", i)
		}
		elsewhere, err := root.For("another place").Records(header)
		require.NoError(t, err)
		_, err = elsewhere.Open(nil, sealed, 5)
		require.ErrorIs(t, err, ErrSearchRecord)

		for _, ordinal := range []int64{-1, 1 << 32} {
			_, err = records.Seal(nil, content, ordinal)
			require.Error(t, err)
		}
	}
}

func TestSearchCheckpointCipherOfAClosedStoreRefuses(t *testing.T) {
	var plaintext *SearchCheckpointCipher
	require.Nil(t, plaintext.For("place"))
	require.Zero(t, plaintext.RecordOverhead())
	closed := (&SearchCheckpointCipher{}).For("place")
	require.NotNil(t, closed)
	var written bytes.Buffer
	require.Error(t, closed.Seal(&written, func(dst io.Writer) error { _, err := dst.Write([]byte("content")); return err }))
	require.Zero(t, written.Len(), "nothing is written, least of all in the clear")
	_, err := closed.Records(make([]byte, 64))
	require.ErrorIs(t, err, ErrSnapshotEncryptionKeyInvalid)
}

// Every way to get an engine gives the keys of its search files the store's
// identity. Two stores with one encryption key never share a key, a store keeps
// its keys over a restart, and a restore gives the store a new identity.
func TestSearchCheckpointCipherAlwaysHasTheStoresIdentity(t *testing.T) {
	for _, suite := range []string{BadgerEncryptionAES256, BadgerEncryptionXChaCha20Poly1305} {
		t.Run(suite, func(t *testing.T) {
			encryption := bytes.Repeat([]byte{9}, 32)
			options := func(dir string) BadgerOptions {
				return BadgerOptions{DataDir: dir, LowMemory: true, EncryptionKey: encryption, EncryptionSuite: suite}
			}
			key := func(engine Engine) string {
				t.Helper()
				b := UnwrapEngine(engine).(*BadgerEngine)
				identity := b.propKeyDict.walIdentity.Load()
				require.NotNil(t, identity)
				_, err := uuid.Parse(*identity)
				require.NoError(t, err)
				cipher := NewSearchCheckpointCipher(engine, "db", "saved-files")
				require.Len(t, cipher.key, 32)
				return string(cipher.key)
			}
			open := func(dir string) *BadgerEngine {
				t.Helper()
				engine, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(options(dir)))
				require.NoError(t, err)
				return engine
			}
			dir := t.TempDir()
			first := open(dir)
			original := key(first)
			require.Equal(t, original, key(NewNamespacedEngine(first, "db")))
			backup := filepath.Join(t.TempDir(), "backup")
			require.NoError(t, first.Backup(backup))
			require.NoError(t, first.Close())
			require.Empty(t, NewSearchCheckpointCipher(first, "db", "saved-files").key, "a closed store has none")
			again := open(dir)
			require.Equal(t, original, key(again), "a restart keeps the key")
			require.NoError(t, again.Close())

			imported, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(OpenBadgerForOfflineImport(dir, "db", encryption))
			require.NoError(t, err)
			require.Equal(t, original, key(imported))
			require.NoError(t, imported.Close())
			importDir := t.TempDir()
			seed := open(importDir) // names the suite of the new store
			other := key(seed)
			require.NotEqual(t, original, other, "another store with the same encryption key")

			require.NoError(t, seed.Restore(backup))
			restored := key(seed)
			require.NotEqual(t, original, restored)
			require.NotEqual(t, other, restored)
			require.NoError(t, seed.Close())
			require.Equal(t, restored, key(open(importDir)))

			// What cannot happen refuses instead of using a key without identity.
			last := open(t.TempDir())
			identity := last.propKeyDict.walIdentity.Swap(nil)
			cipher := NewSearchCheckpointCipher(last, "db", "saved-files")
			require.NotNil(t, cipher)
			require.Error(t, cipher.Seal(io.Discard, func(io.Writer) error { return nil }))
			require.Error(t, cipher.For("place").Seal(io.Discard, func(io.Writer) error { return nil }))
			last.propKeyDict.walIdentity.Store(identity) // for its Close
		})
	}
}
