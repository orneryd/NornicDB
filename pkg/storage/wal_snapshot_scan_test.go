package storage

import (
	"bytes"
	"crypto/cipher"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// Count payload-sized opens without relying on process-wide heap counters.
type walScanObserver struct {
	cipher.AEAD
	opens, fresh int
}

func (o *walScanObserver) Open(dst, nonce, sealed, aad []byte) ([]byte, error) {
	o.opens++
	if cap(dst)-len(dst) < len(sealed)-o.Overhead() {
		o.fresh++
	}
	return o.AEAD.Open(dst, nonce, sealed, aad)
}

func TestEncryptedSnapshotScanReusesFrames(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	key := encryptedWALTestKey(2)
	cfg := encryptedWALTestConfig(dir, key)
	cfg.MaxEntries = 6
	w, err := NewWAL(dir, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	var cut uint64
	for i := range 18 {
		cut = appendEncryptedTestEntry(t, w, string(bytes.Repeat([]byte{'a' + byte(i)}, (1+i%3)<<16)))
	}
	first := appendEncryptedTestEntry(t, w, "retained one")
	second := appendEncryptedTestEntry(t, w, "retained two")
	observer := &walScanObserver{AEAD: w.cipher.aead}
	w.cipher.aead = observer
	seq, err := w.loadLastSequence()
	require.NoError(t, err)
	require.Equal(t, second, seq)
	require.Equal(t, 20, observer.opens)
	require.Zero(t, observer.fresh, "finding the last sequence must not retain each decrypted frame")
	*observer = walScanObserver{AEAD: observer.AEAD}
	var retained []WALEntry
	require.NoError(t, w.VisitEntriesAfter(t.Context(), cut, func(entry WALEntry) error {
		retained = append(retained, entry)
		return nil
	}))
	require.Len(t, retained, 2)
	require.Contains(t, string(retained[0].Data), "retained one")
	require.Contains(t, string(retained[1].Data), "retained two")
	*observer = walScanObserver{AEAD: observer.AEAD}
	require.NoError(t, w.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate))
	entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, key)
	require.NoError(t, err)
	require.Equal(t, []uint64{first, second}, encryptedWALSequences(entries))
	require.Equal(t, retained[0].Data, entries[0].Data)
	require.Equal(t, retained[1].Data, entries[1].Data)
	require.Contains(t, string(entries[0].Data), "retained one")
	require.Contains(t, string(entries[1].Data), "retained two")
	require.GreaterOrEqual(t, observer.opens, 20)
	require.Zero(t, observer.fresh, "covered WAL frames must not allocate individual plaintext buffers")
}

// A borrowed result must not escape to a retaining visitor, even when
// that visitor is handed a reader that already has reusable scratch.
func TestWALScanBorrowedReaderRetainedVisitor(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for _, key := range [][]byte{nil, encryptedWALTestKey(6)} {
		t.Run(map[bool]string{true: "encrypted", false: "plaintext"}[len(key) > 0], func(t *testing.T) {
			dir := t.TempDir()
			w, err := NewWAL(dir, encryptedWALTestConfig(dir, key))
			require.NoError(t, err)
			t.Cleanup(func() { _ = w.Close() })
			appendEncryptedTestEntry(t, w, "first")
			appendEncryptedTestEntry(t, w, "other")
			reader := w.frameReader().borrowing()
			path := walActivePath(dir)
			require.NoError(t, validateWALFileVersion(path, false, reader))
			var kept [][]byte
			require.NoError(t, visitWALEntriesWithLogger(t.Context(), path, nil, walPayloadRetained, reader, func(entry WALEntry) error {
				kept = append(kept, entry.Data)
				return nil
			}))
			require.NoError(t, visitWALEntriesWithLogger(t.Context(), path, nil, walPayloadBorrowed, reader, func(WALEntry) error { return nil }))
			clear(*reader.scratch)
			require.Len(t, kept, 2)
			require.Contains(t, string(kept[0]), "first")
			require.Contains(t, string(kept[1]), "other")
		})
	}
}
