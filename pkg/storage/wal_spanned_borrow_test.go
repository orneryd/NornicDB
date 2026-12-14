package storage

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestBorrowedWALPartsMatchOwnedParts(t *testing.T) {
	entry := WALEntry{
		Sequence: 17, Operation: OpCheckpoint, Database: "lab",
		Data: bytes.Repeat([]byte{0, 1, 2, 3, 4, 5, 6}, int(walMaxEntrySize)/7+153),
	}
	entry.Checksum = crc32Checksum(entry.Data)
	buf := new(bytes.Buffer)
	owned, err := encodeWALRecord(buf, &entry, true)
	require.NoError(t, err)
	layout, err := layoutWALEntryPayload(buf, &entry, true)
	require.NoError(t, err)
	borrowed, err := layout.appendFrames(buf, &entry)
	require.NoError(t, err)
	require.Len(t, borrowed.parts, 2)
	require.Len(t, owned.parts, 2)
	buf.Reset()
	buf.WriteString("overwrite entry scratch after preparing")
	for i := range owned.parts {
		require.True(t, bytes.Equal(owned.parts[i].join(), borrowed.parts[i].join()), "spanned frame %d byte mismatch", i)
	}
}

func BenchmarkSpannedWALPrepare(b *testing.B) {
	entry := WALEntry{
		Sequence: 17, Operation: OpCheckpoint, Database: "lab",
		Data: bytes.Repeat([]byte{0x9b}, 54<<20),
	}
	entry.Checksum = crc32Checksum(entry.Data)
	for _, name := range []string{"owned", "borrowed"} {
		b.Run(name, func(b *testing.B) {
			buf := new(bytes.Buffer)
			b.ReportAllocs()
			b.SetBytes(int64(len(entry.Data)))
			for b.Loop() {
				layout, err := layoutWALEntryPayload(buf, &entry, true)
				if err != nil {
					b.Fatal(err)
				}
				record, err := layout.frames(buf, &entry, name == "borrowed")
				if err != nil || len(record.parts) < 2 {
					b.Fatalf("prepared %d frames: %v", len(record.parts), err)
				}
			}
		})
	}
}
