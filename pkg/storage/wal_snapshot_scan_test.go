package storage

import (
	"bytes"
	"crypto/cipher"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

// Count payload-sized opens without relying on process-wide heap counters.
type walScanObserver struct {
	cipher.AEAD
	opens, fresh, firstSealAt int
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
	require.Equal(t, len(retained), observer.opens, "authenticate each frame that stays once, and none that goes")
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

// A normal entry visitor stops before authenticating an incomplete frame.
// Truncation must still check a complete ciphertext even without its CRC.
func TestEncryptedSnapshotTruncationAuthenticatesIncompleteTail(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	for _, kind := range []string{"missing CRC", "broken trailer", "unknown partial version", "damaged ciphertext"} {
		t.Run(kind, func(t *testing.T) {
			dir := t.TempDir()
			cfg := encryptedWALTestConfig(dir, encryptedWALTestKey(2))
			w, err := NewWAL(dir, cfg)
			require.NoError(t, err)
			t.Cleanup(func() { _ = w.Close() })
			cut := appendEncryptedTestEntry(t, w, "snapshot")
			path := walActivePath(dir)
			before, err := os.ReadFile(path)
			require.NoError(t, err)
			appendEncryptedTestEntry(t, w, "after snapshot")
			file, err := os.ReadFile(path)
			require.NoError(t, err)
			tail := file[len(before):]
			end := 9 + int(binary.LittleEndian.Uint32(tail[5:]))
			tail[end-1] ^= 1
			want := ErrWALCorrupted
			switch kind {
			case "missing CRC":
				file = file[:len(before)+end]
			case "broken trailer":
				binary.LittleEndian.PutUint32(tail[end:], crc32Checksum(tail[9:end]))
				tail[end+4] ^= 1
			case "unknown partial version":
				tail[4] = 0xff
				file = file[:len(before)+5]
				want = ErrWALUnsupportedVersion
			}
			require.NoError(t, os.WriteFile(path, file, 0600))
			err = w.ManageSnapshot(t.Context(), cut, WALSnapshotTruncate)
			require.ErrorIs(t, err, want)
			require.True(t, bytes.Equal(file, onlyJournalFile(t, dir)))
		})
	}
}

// onlyJournalFile returns the content of the one file that holds records. A cut
// in the middle of the active file seals it.
func onlyJournalFile(t *testing.T, dir string) []byte {
	t.Helper()
	paths, err := filepath.Glob(filepath.Join(walSegmentsDir(dir), "seg-*.wal"))
	require.NoError(t, err)
	var content []byte
	for _, path := range append(paths, walActivePath(dir)) {
		raw, err := os.ReadFile(path)
		require.NoError(t, err)
		require.True(t, len(content) == 0 || len(raw) == 0, "more than one file holds records")
		content = append(content, raw...)
	}
	return content
}

func (o *walScanObserver) Seal(dst, nonce, data, aad []byte) []byte {
	if o.firstSealAt == 0 {
		o.firstSealAt = o.opens
	}
	return o.AEAD.Seal(dst, nonce, data, aad)
}
