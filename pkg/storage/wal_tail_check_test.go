package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// tailCheckJournal is an active file with ordinary records and one record in
// several parts. The writer cuts a record into parts only from 16 MiB on; here
// it cuts a small one, so that every length of the file can be tried.
func tailCheckJournal(t *testing.T, cipher *walFrameCipher) []byte {
	t.Helper()
	previous := walSpannedChunkBytes
	walSpannedChunkBytes = 300
	defer func() { walSpannedChunkBytes = previous }()
	var file bytes.Buffer
	for i, text := range []string{"first", "second", "third", strings.Repeat("in parts ", 110), strings.Repeat("a long one ", 30), "last"} {
		data := fmt.Appendf(nil, `{"entry":%d,"text":%q}`, i, text)
		entry := WALEntry{Sequence: uint64(i + 1), Operation: OpCheckpoint, Database: "test", Data: data, Checksum: crc32Checksum(data)}
		payload, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, true)
		require.NoError(t, err)
		payload.large = i == 3
		frames, err := payload.frames(new(bytes.Buffer), &entry, false)
		require.NoError(t, err)
		_, err = frames.write(&file, cipher)
		require.NoError(t, err)
	}
	journal, versions := file.Bytes(), map[uint8]int{}
	for at := int64(0); at < int64(len(journal)); {
		versions[journal[at+4]]++
		at += alignUp(9 + int64(binary.LittleEndian.Uint32(journal[at+5:])) + 4 + 8)
	}
	want := map[uint8]int{walFormatVersionCurrent: 5, walFormatVersionSpanned: 4}
	if cipher != nil {
		want = map[uint8]int{walFormatVersionEncrypted: 5, walFormatVersionEncryptedSpanned: 4}
	}
	require.Equal(t, want, versions, "frames of each kind")
	return journal
}

// The check of the active file at a start decides what a crash has torn and is
// cut off. It reads the file in blocks. For a file cut off at any length, and
// with any one byte damaged, it must decide exactly what a check decides that
// reads each header, payload and trailer on its own.
func TestTailCheckInBlocksDecidesLikeSingleReads(t *testing.T) {
	testWALFrameFormats(t, func(t *testing.T, key []byte) {
		cipher, err := walConfigCipher(key)
		require.NoError(t, err)
		journal := tailCheckJournal(t, cipher)

		decide := func(file io.ReaderAt, size int) string {
			cut, last, reason, whole, err := scanAtomicWALForRepairWithReader(file, int64(size), walFrameReader{cipher: cipher})
			return fmt.Sprintf("cut at %d after sequence %d: %q, whole %t, error %v", cut, last, reason, whole, err)
		}
		seen := map[string]int{}
		compare := func(what string, file []byte, blocks ...int) {
			want := decide(bytes.NewReader(file), len(file))
			seen[want]++
			for _, block := range blocks {
				got := decide(&walBlockReader{file: bytes.NewReader(file), block: make([]byte, block)}, len(file))
				if got != want {
					t.Fatalf("%s, blocks of %d bytes: %s\nsingle reads: %s", what, block, got, want)
				}
			}
		}
		every := make([]int, 0, len(journal))
		for block := 9; block <= len(journal)+9; block++ {
			every = append(every, block)
		}
		compare("the whole journal", journal, every...) // a block ends at every byte of every record
		for length := range len(journal) + 1 {
			compare(fmt.Sprintf("cut off at %d of %d", length, len(journal)), journal[:length], 16, 61, 256, 1024, 256<<10)
		}
		for at := range journal {
			damaged := bytes.Clone(journal)
			damaged[at] ^= 0x40
			compare(fmt.Sprintf("damaged at %d", at), damaged, 16, 61, 256, 1024, 256<<10)
		}
		require.Greater(t, len(seen), 20, "the files lead to many different decisions")
		inParts := 0
		for decision := range seen {
			if strings.Contains(decision, "incomplete_spanned_record") || strings.Contains(decision, "invalid_spanned_record") {
				inParts++
			}
		}
		require.Positive(t, inParts, "some of them end inside the record in parts")
	})
}
