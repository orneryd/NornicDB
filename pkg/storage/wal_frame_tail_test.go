package storage

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func testWALFrameFormats(t *testing.T, check func(*testing.T, []byte)) {
	t.Helper()
	t.Run("plaintext", func(t *testing.T) { check(t, nil) })
	t.Run("encrypted", func(t *testing.T) { check(t, encryptedWALTestKey(7)) })
}

func TestSpannedWALFrameUsesEnvelopeTail(t *testing.T) {
	testWALFrameFormats(t, checkSpannedWALFrameUsesEnvelopeTail)
}

func checkSpannedWALFrameUsesEnvelopeTail(t *testing.T, key []byte) {
	for _, tc := range []struct {
		size, spareMiB int
		envelope, tail bool
	}{
		{17, 0, true, false}, {17, 6, true, false}, {17, 10, false, true}, {17, 17, false, true}, {35, 0, true, false},
	} {
		t.Run(fmt.Sprintf("%dMiB/%dMiB-spare", tc.size, tc.spareMiB), func(t *testing.T) {
			data := spannedTestData(tc.size << 20)
			dir := t.TempDir()
			cfg := DefaultWALConfig()
			cfg.EncryptionKey = key
			w := newSpannedTestWAL(t, dir, cfg)
			t.Cleanup(func() { require.NoError(t, w.Close()) })
			// The guard represents the parked replay image immediately after the
			// appender's private envelope. Neither framing strategy may consume it.
			const guardBytes = 64
			capacity := len(data) + 1024 + (tc.spareMiB << 20)
			backing := bytes.Repeat([]byte{0xdb}, capacity+guardBytes)
			envelope := bytes.NewBuffer(backing[:0:capacity])
			admissions := 0
			seq, err := w.appendWithDatabase(OpEntityCommit, &walEntityCommitData{Payload: data}, "test", func() error { admissions++; return nil }, envelope)
			require.NoError(t, err)
			require.Equal(t, 1, admissions)
			require.Equal(t, bytes.Repeat([]byte{0xdb}, guardBytes), backing[capacity:])
			require.Equal(t, tc.envelope, binary.LittleEndian.Uint32(backing) == walMagic)
			require.Equal(t, tc.tail, binary.LittleEndian.Uint32(backing[envelope.Len():]) == walMagic)
			clear(backing)
			entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, cfg.EncryptionKey)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, seq, entries[0].Sequence)
			require.True(t, bytes.Equal(data, spannedTestPayloads(t, entries)[0]))
		})
	}
}

func TestSpannedWALPrivateEnvelopeCapacityBoundary(t *testing.T) {
	testWALFrameFormats(t, checkSpannedWALPrivateEnvelopeCapacityBoundary)
}

func checkSpannedWALPrivateEnvelopeCapacityBoundary(t *testing.T, key []byte) {
	data := spannedTestData(17 << 20)
	cipher, err := walConfigCipher(key)
	require.NoError(t, err)
	entry := WALEntry{Operation: OpEntityCommit, Sequence: 1, Database: "test", Data: data}
	layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, true)
	require.NoError(t, err)
	initial, err := layout.appendFrames(new(bytes.Buffer), &entry)
	require.NoError(t, err)
	require.Len(t, initial.parts, 2)
	size := 0
	for i := range initial.parts {
		size += int(walFrameAlignedLen(cipher, initial.parts[i].size(), walFormatVersionSpanned))
	}
	for _, capacity := range []int{size - 1, size} {
		backing := make([]byte, size+1)
		backing[capacity] = 0xee
		copy(backing, data)
		layout.data = backing[:len(data):capacity]
		record, err := layout.appendFrames(new(bytes.Buffer), &entry)
		require.NoError(t, err)
		record.reusePrivateEnvelope(cipher, layout.data)
		pos := 0
		for i := range record.parts {
			part := &record.parts[i]
			require.Equal(t, capacity == size, part.frameScratch != nil)
			body := part.partData.pieces[3]
			require.True(t, bytes.Equal(data[pos:pos+len(body)], body))
			pos += len(body)
		}
		require.Equal(t, len(data), pos)
		require.Equal(t, byte(0xee), backing[capacity])
		if capacity < size {
			require.True(t, bytes.Equal(data, layout.data))
		}
	}
}

// Let the first frame reach disk, then refuse the next. The earlier
// acknowledged record and the parked replay image must both remain usable.
func TestSpannedWALPrivateEnvelopeSecondWriteFailure(t *testing.T) {
	testWALFrameFormats(t, checkSpannedWALPrivateEnvelopeSecondWriteFailure)
}

func checkSpannedWALPrivateEnvelopeSecondWriteFailure(t *testing.T, key []byte) {
	dir := t.TempDir()
	cfg := DefaultWALConfig()
	cfg.EncryptionKey = key
	w := newSpannedTestWAL(t, dir, cfg)
	t.Cleanup(func() { require.NoError(t, w.Close()) })
	previous := appendSpannedTestRecord(t, w, []byte("previous"))
	data := spannedTestData(19 << 20)
	capacity := len(data) + (32 << 10)
	backing := make([]byte, capacity+2*len(data))
	input := backing[capacity+len(data):]
	copy(input, data)
	envelope, replay, ok := compactReplayBuffers(backing, input)
	require.True(t, ok)
	budget := &storedWireBudgetWriter{remaining: int(walMaxEntrySize)}
	w.mu.Lock()
	w.physical.Writer().Reset(io.MultiWriter(budget, w.physical.Handle()))
	w.mu.Unlock()
	seq, err := w.appendWithDatabase(OpEntityCommit, &walEntityCommitData{Payload: input}, "test", nil, envelope)
	w.mu.Lock()
	w.physical.Writer().Reset(w.physical.Handle())
	w.mu.Unlock()
	require.ErrorIs(t, err, errStoredWireWrite)
	require.Zero(t, seq)
	require.Equal(t, previous, w.sequence.Load())
	require.Zero(t, budget.remaining)
	info, err := os.Stat(walActivePath(dir))
	require.NoError(t, err)
	require.Greater(t, info.Size(), int64(walSpannedChunkBytes))
	require.Equal(t, walMagic, binary.LittleEndian.Uint32(envelope.Bytes()))
	clear(envelope.Bytes())
	require.True(t, bytes.Equal(data, input))
	clear(input)
	require.True(t, bytes.Equal(data, replay))
	require.NoError(t, w.Close())
	entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, cfg.EncryptionKey)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("previous")}, spannedTestPayloads(t, entries))
	reopened := newSpannedTestWAL(t, dir, cfg)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	later := appendSpannedTestRecord(t, reopened, []byte("later"))
	require.Equal(t, previous+1, later)
	entries, err = ReadWALEntriesFromDirWithKey(t.Context(), dir, cfg.EncryptionKey)
	require.NoError(t, err)
	require.Equal(t, [][]byte{[]byte("previous"), []byte("later")}, spannedTestPayloads(t, entries))
}

func TestSingleWALFrameReusesPrivateEnvelope(t *testing.T) {
	testWALFrameFormats(t, checkSingleWALFrameReusesPrivateEnvelope)
}

func checkSingleWALFrameReusesPrivateEnvelope(t *testing.T, key []byte) {
	data := spannedTestData(2 << 20)
	encoded, err := marshalWALRecoveryPayload(nil, &walEntityCommitData{Payload: data})
	require.NoError(t, err)
	t.Run("aligned capacity boundary", func(t *testing.T) {
		entry := WALEntry{Operation: OpEntityCommit, Sequence: 1, Database: "test", Data: encoded}
		layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, false)
		require.NoError(t, err)
		cipher, err := walConfigCipher(key)
		require.NoError(t, err)
		size := int(walFrameAlignedLen(cipher, layout.size(), walFormatVersionCurrent))
		for _, capacity := range []int{size - 1, size} {
			backing := make([]byte, size+1)
			backing[capacity] = 0xee
			copy(backing, encoded)
			layout.data = backing[:len(encoded):capacity]
			record, err := layout.appendFrames(new(bytes.Buffer), &entry)
			require.NoError(t, err)
			record.reusePrivateEnvelope(cipher, layout.data)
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
			cfg.EncryptionKey = key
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
	testWALFrameFormats(t, checkSingleWALFrameRetainsReplayOnRefusalAndWriteFailure)
}

func checkSingleWALFrameRetainsReplayOnRefusalAndWriteFailure(t *testing.T, key []byte) {
	data := spannedTestData(2 << 20)
	for _, cause := range []string{"admission", "writer"} {
		t.Run(cause, func(t *testing.T) {
			cfg := DefaultWALConfig()
			cfg.EncryptionKey = key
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
				target := w.physical.Target()
				w.setWriterLocked(&testfixture.ErrorWriter{Err: failure})
				w.mu.Unlock()
				defer func() {
					w.mu.Lock()
					w.setWriterLocked(target)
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

// The portable writer has no compact scratch loan. Its encoded envelope is
// still private until the append returns, so consecutive physical frames can
// occupy adjacent regions of that buffer without touching the replay input.
func TestPortableWALFramesShareEncodedEnvelope(t *testing.T) {
	testWALFrameFormats(t, func(t *testing.T, key []byte) {
		dir := t.TempDir()
		cfg := DefaultWALConfig()
		cfg.EncryptionKey = key
		w := newSpannedTestWAL(t, dir, cfg)
		t.Cleanup(func() { require.NoError(t, w.Close()) })
		input := spannedTestData(17 << 20)
		want := bytes.Clone(input)
		var starts []uintptr
		var lengths []int
		w.mu.Lock()
		w.physical.Writer().Reset(walFlushProbe(func(frame []byte) (int, error) {
			starts = append(starts, reflect.ValueOf(frame).Pointer())
			lengths = append(lengths, len(frame))
			return w.physical.Handle().Write(frame)
		}))
		w.mu.Unlock()
		record := &walEntityCommitData{Payload: input}
		seq, err := w.AppendWithDatabaseReturningSeq(OpEntityCommit, record, "test")
		require.NoError(t, err)
		require.True(t, bytes.Equal(want, input))
		entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, key)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		require.Equal(t, seq, entries[0].Sequence)
		require.True(t, bytes.Equal(want, spannedTestPayloads(t, entries)[0]))
		require.Len(t, starts, 2)
		require.Equal(t, starts[0]+uintptr(lengths[0]), starts[1])
	})
}
