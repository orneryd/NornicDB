package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// An encrypted layout needs one output frame, including its ciphertext.
func TestEncryptedWALLayoutDoesNotJoinPlaintext(t *testing.T) {
	// TotalAlloc belongs to the process. Isolate this budget from other
	// storage fixtures' background work rather than assuming suite quiescence.
	const probe = "NORNIC_TEST_WAL_LAYOUT_MEMORY_PROBE"
	const completed = "encrypted WAL allocation probe completed"
	if os.Getenv(probe) != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), probe+"=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)
		require.Contains(t, string(output), completed, "child must execute the allocation assertion")
		return
	}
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
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(layout.size()+(128<<10)),
		"encrypted layout writing must not allocate a second payload-sized buffer")
	// Frame preparation owns each spanned part until the write. Preparing
	// those parts needs one copy of the data plus small metadata headers.
	entry.Data = make([]byte, int(walMaxEntrySize)+size)
	entry.Checksum = crc32Checksum(entry.Data)
	runtime.GC()
	runtime.ReadMemStats(&before)
	record, err := encodeWALRecord(new(bytes.Buffer), &entry, true)
	runtime.ReadMemStats(&after)
	require.NoError(t, err)
	require.Len(t, record.parts, 2)
	require.LessOrEqual(t, after.TotalAlloc-before.TotalAlloc, uint64(len(entry.Data)+(256<<10)),
		"preparing spanned frames must not join an extra copy of each part")
	fmt.Println(completed)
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
				contiguous, contiguousVersion, err := cipher.seal(want, version)
				require.NoError(t, err)
				require.Equal(t, layout.join(), want, "contiguous encryption must not overwrite caller input")
				opened, err = cipher.open(contiguous, contiguousVersion)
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
		{"oversized frame", cipher, int(walMaxEntrySize) + 1, walFormatVersionCurrent},
		{"unsupported version", cipher, 1, 255},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := bytes.Repeat([]byte{0x9b}, tc.size)
			payload, _, err := tc.cipher.sealFramePayload(source, nil, tc.version)
			require.Error(t, err)
			require.Nil(t, payload)
			require.Equal(t, tc.size, bytes.Count(source, []byte{0x9b}), "refusal must not mutate the source")
			entry := WALEntry{Operation: OpCheckpoint, Data: source}
			layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, true)
			require.NoError(t, err)
			payload, _, err = tc.cipher.sealFramePayload(nil, &layout, tc.version)
			require.Error(t, err)
			require.Nil(t, payload)
			require.Equal(t, tc.size, bytes.Count(source, []byte{0x9b}))
		})
	}
}

func BenchmarkEncryptedWALLayoutWrite(b *testing.B) {
	benchmarkEncryptedWALFrameWrite(b, false)
}

func BenchmarkEncryptedWALContiguousWrite(b *testing.B) {
	benchmarkEncryptedWALFrameWrite(b, true)
}

func benchmarkEncryptedWALFrameWrite(b *testing.B, contiguous bool) {
	for _, size := range []int{256, 2 << 20, int(walMaxEntrySize) - 1024} {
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
			var payload []byte
			frameLayout := &layout
			if contiguous {
				payload = layout.join()
				frameLayout = nil
			}
			b.SetBytes(int64(size))
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := writeWALFrameData(cipher, io.Discard, payload, frameLayout, walFormatVersionCurrent); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func TestWALBatchFrameCarriesPayloadUntilAppend(t *testing.T) {
	data := bytes.Repeat([]byte("vector"), 1<<15)
	entry := WALEntry{Sequence: 17, Operation: OpCheckpoint, Data: data, Database: "batch"}
	record, err := new(WAL).encodeNewRecord(new(bytes.Buffer), &entry)
	require.NoError(t, err)
	require.NotNil(t, record.layout, "a synchronous batch append must avoid joining a second copy of the payload")
	require.Same(t, &data[0], &record.layout.data[0])
	want, err := encodeWALRecord(new(bytes.Buffer), &entry, false)
	require.NoError(t, err)
	require.Equal(t, want.single, record.layout.join())
}
