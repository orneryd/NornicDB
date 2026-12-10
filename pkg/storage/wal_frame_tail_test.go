package storage

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSpannedWALFrameUsesEnvelopeTail(t *testing.T) {
	data := spannedTestData(17 << 20)
	for _, spareMiB := range []int{0, 6, 10, 17} {
		t.Run(fmt.Sprintf("%dMiB", spareMiB), func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultWALConfig()
			cfg.EncryptionKey = encryptedWALTestKey(7)
			w := newSpannedTestWAL(t, dir, cfg)
			t.Cleanup(func() { require.NoError(t, w.Close()) })

			// Leave room for the serialized envelope plus the proposed frame loan.
			// Guard the replay region immediately after the envelope's capacity.
			const guardBytes = 64
			capacity := len(data) + 1024 + (spareMiB << 20)
			backing := bytes.Repeat([]byte{0xdb}, capacity+guardBytes)
			envelope := bytes.NewBuffer(backing[:0:capacity])
			admissions := 0
			seq, err := w.appendWithDatabase(OpEntityCommit, &walEntityCommitData{Payload: data}, "test", func() error {
				admissions++
				return nil
			}, envelope)
			require.NoError(t, err)
			require.Equal(t, 1, admissions)
			require.Equal(t, bytes.Repeat([]byte{0xdb}, guardBytes), backing[capacity:])
			usedTail := binary.LittleEndian.Uint32(backing[envelope.Len():]) == walMagic
			require.Equal(t, spareMiB >= 10, usedTail)

			entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, cfg.EncryptionKey)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, seq, entries[0].Sequence)
			require.True(t, bytes.Equal(data, spannedTestPayloads(t, entries)[0]))
		})
	}
}
