package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// A laid-out encrypted frame needs ciphertext and an atomic output record,
// not an additional full-size plaintext join of the layout's existing pieces.
func TestEncryptedWALLayoutDoesNotJoinPlaintext(t *testing.T) {
	const size = 2 << 20
	entry := WALEntry{Sequence: 1, Operation: OpCheckpoint, Database: "test", Data: bytes.Repeat([]byte{0x9b}, size)}
	entry.Checksum = crc32Checksum(entry.Data)
	layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, false)
	require.NoError(t, err)
	cipher, err := newWALFrameCipher(encryptedWALTestKey(3))
	require.NoError(t, err)
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	written, err := writeWALFrameData(cipher, io.Discard, nil, &layout, walFormatVersionCurrent)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Equal(t, walFrameAlignedLen(cipher, layout.size(), walFormatVersionCurrent), written)
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(2*layout.size()+(128<<10)),
		"encrypted layout writing must not allocate a third payload-sized plaintext buffer")
}

func TestEncryptedWALLayoutPreservesCallerAndAuthentication(t *testing.T) {
	for _, version := range []uint8{walFormatVersionCurrent, walFormatVersionSpanned} {
		for _, size := range []int{0, 257, 2 << 20} {
			t.Run(fmt.Sprintf("version=%d/bytes=%d", version, size), func(t *testing.T) {
				entry := WALEntry{Sequence: 1, Operation: OpCheckpoint, Database: "test", Data: bytes.Repeat([]byte{0x9b}, size)}
				entry.Checksum = crc32Checksum(entry.Data)
				layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, false)
				require.NoError(t, err)
				want := layout.join()
				cipher, err := newWALFrameCipher(encryptedWALTestKey(3))
				require.NoError(t, err)
				var output bytes.Buffer
				written, err := writeWALFrameData(cipher, &output, nil, &layout, version)
				require.NoError(t, err)
				require.Equal(t, int64(output.Len()), written)
				require.Equal(t, want, layout.join(), "sealing must not mutate the caller's layout or data")
				record := output.Bytes()
				payloadLen := int(binary.LittleEndian.Uint32(record[5:9]))
				payload := record[9 : 9+payloadLen]
				opened, err := cipher.open(payload, record[4])
				require.NoError(t, err)
				require.Equal(t, want, opened)
				require.Equal(t, crc32Checksum(payload), binary.LittleEndian.Uint32(record[9+payloadLen:]))
				payload[len(payload)-1] ^= 1
				_, err = cipher.open(payload, record[4])
				require.Error(t, err, "a changed authentication tag must be refused")
			})
		}
	}
}

func TestWALFrameCipherSealBoundsBeforeCopy(t *testing.T) {
	cipher, err := newWALFrameCipher(encryptedWALTestKey(3))
	require.NoError(t, err)
	for _, tc := range []struct {
		name    string
		cipher  *walFrameCipher
		size    int
		version uint8
	}{
		{"missing key", nil, 1, walFormatVersionCurrent},
		{"negative size", cipher, -1, walFormatVersionCurrent},
		{"oversized frame", cipher, int(walMaxEntrySize) + 1, walFormatVersionCurrent},
		{"unsupported version", cipher, 1, 255},
	} {
		t.Run(tc.name, func(t *testing.T) {
			copied := false
			payload, _, err := tc.cipher.sealPayload(tc.size, func([]byte) { copied = true }, tc.version)
			require.Error(t, err)
			require.Nil(t, payload)
			require.False(t, copied, "refused frames must not access plaintext pieces")
		})
	}
}

func BenchmarkEncryptedWALLayoutWrite(b *testing.B) {
	for _, size := range []int{256, 2 << 20} {
		b.Run(fmt.Sprintf("%dB", size), func(b *testing.B) {
			entry := WALEntry{Sequence: 1, Operation: OpCheckpoint, Database: "test", Data: bytes.Repeat([]byte{0x9b}, size)}
			entry.Checksum = crc32Checksum(entry.Data)
			layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, false)
			if err != nil {
				b.Fatal(err)
			}
			cipher, err := newWALFrameCipher(encryptedWALTestKey(3))
			if err != nil {
				b.Fatal(err)
			}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := writeWALFrameData(cipher, io.Discard, nil, &layout, walFormatVersionCurrent); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
