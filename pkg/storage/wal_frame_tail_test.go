package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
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

func TestEncryptedSingleWALFrameReusesPrivateEnvelope(t *testing.T) {
	data := spannedTestData(2 << 20)
	encoded, err := marshalWALRecoveryPayload(nil, &walEntityCommitData{Payload: data})
	require.NoError(t, err)
	t.Run("aligned capacity boundary", func(t *testing.T) {
		entry := WALEntry{Operation: OpEntityCommit, Sequence: 1, Database: "test", Data: encoded}
		layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, false)
		require.NoError(t, err)
		cipher, err := newWALFrameCipher(encryptedWALTestKey(7))
		require.NoError(t, err)
		size := int(walFrameAlignedLen(cipher, layout.size(), walFormatVersionCurrent))
		for _, capacity := range []int{size - 1, size} {
			backing := make([]byte, size+1)
			backing[capacity] = 0xee
			copy(backing, encoded)
			layout.data = backing[:len(encoded):capacity]
			record, err := layout.appendFrames(new(bytes.Buffer), &entry)
			require.NoError(t, err)
			record.reuseEncryptedEnvelope(cipher)
			require.Equal(t, capacity == size, record.batchScratch != nil)
			require.True(t, bytes.Equal(encoded, record.layout.data))
			require.Equal(t, byte(0xee), backing[capacity])
		}
	})
	for _, tc := range []struct {
		name  string
		spare int
		reuse bool
	}{
		{"too little room", 16, false},
		{"enough room for framing", 8192, true},
		{"room for another frame", 4 << 20, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			cfg := DefaultWALConfig()
			cfg.EncryptionKey = encryptedWALTestKey(7)
			w := newSpannedTestWAL(t, dir, cfg)
			t.Cleanup(func() { require.NoError(t, w.Close()) })

			capacity := len(encoded) + tc.spare
			const guard = 64
			backing := bytes.Repeat([]byte{0xdb}, capacity+guard)
			envelope := bytes.NewBuffer(backing[:0:capacity])
			input := bytes.Clone(data)
			seq, err := w.appendWithDatabase(OpEntityCommit, &walEntityCommitData{Payload: input}, "test", nil, envelope)
			require.NoError(t, err)
			require.Equal(t, tc.reuse, binary.LittleEndian.Uint32(backing) == walMagic)
			require.Equal(t, bytes.Repeat([]byte{0xdb}, guard), backing[capacity:])
			require.True(t, bytes.Equal(data, input))
			clear(backing)
			entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, cfg.EncryptionKey)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, seq, entries[0].Sequence)
			require.Equal(t, "test", entries[0].Database)
			require.Equal(t, OpEntityCommit, entries[0].Operation)
			require.True(t, bytes.Equal(encoded, entries[0].Data))
		})
	}
}

// A compact record can still require admission because its expanded form is
// large. Only the admitted append may consume the envelope. A write failure
// must leave the parked replay bytes and the codec input independently usable.
func TestSingleWALFrameRetainsReplayOnRefusalAndWriteFailure(t *testing.T) {
	data := spannedTestData(2 << 20)
	for _, cause := range []string{"admission", "writer"} {
		t.Run(cause, func(t *testing.T) {
			cfg := DefaultWALConfig()
			cfg.EncryptionKey = encryptedWALTestKey(9)
			w := newSpannedTestWAL(t, t.TempDir(), cfg)
			t.Cleanup(func() { require.NoError(t, w.Close()) })

			backing := make([]byte, 4*len(data))
			input := backing[len(backing)-len(data):]
			copy(input, data)
			envelope, replay, ok := compactReplayBuffers(backing, input)
			require.True(t, ok)
			record := &walEntityCommitData{Payload: input, expandedLarge: true}
			want, err := marshalWALRecoveryPayload(nil, record)
			require.NoError(t, err)
			failure := errors.New("injected " + cause + " failure")
			if cause == "writer" {
				w.mu.Lock()
				writer := w.writer
				w.writer = bufio.NewWriter(&testfixture.ErrorWriter{Err: failure})
				w.mu.Unlock()
				defer func() {
					w.mu.Lock()
					w.writer = writer
					w.mu.Unlock()
				}()
			}

			var admitted, pristine bool
			priorSeq := w.sequence.Load()
			seq, err := w.appendWithDatabase(OpEntityCommit, record, "test", func() error {
				admitted = true
				pristine = bytes.Equal(envelope.Bytes(), want)
				if cause == "admission" {
					return failure
				}
				return nil
			}, envelope)
			require.ErrorIs(t, err, failure)
			require.Zero(t, seq)
			require.Equal(t, priorSeq, w.sequence.Load())
			require.True(t, admitted && pristine)
			require.Equal(t, cause == "writer", binary.LittleEndian.Uint32(envelope.Bytes()) == walMagic)
			clear(envelope.Bytes())
			require.True(t, bytes.Equal(data, input))
			clear(input)
			require.True(t, bytes.Equal(data, replay))
		})
	}
}
