package storage

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"reflect"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func BenchmarkEncryptedWALBatchFrames(b *testing.B) {
	for _, size := range []int{256, 256 << 10, 2 << 20} {
		for _, reuse := range []bool{false, true} {
			b.Run(fmt.Sprintf("%dB/reuse=%t", size, reuse), func(b *testing.B) {
				entry := WALEntry{Sequence: 1, Operation: OpCheckpoint, Database: "test", Data: bytes.Repeat([]byte{0x9b}, size)}
				entry.Checksum = crc32Checksum(entry.Data)
				layout, err := layoutWALEntryPayload(new(bytes.Buffer), &entry, false)
				require.NoError(b, err)
				cipher, err := newWALFrameCipher(encryptedWALTestKey(3))
				require.NoError(b, err)
				writer := bufio.NewWriterSize(io.Discard, 64<<10)
				record := walRecordFrames{layout: &layout}
				b.SetBytes(int64(size) * 32)
				b.ReportAllocs()
				for b.Loop() {
					var scratch []byte
					if reuse {
						record.batchScratch = &scratch
					}
					for range 32 {
						if _, err := record.write(writer, cipher); err != nil {
							b.Fatal(err)
						}
					}
					if err := writer.Flush(); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestEncryptedWALBatchScratchReplay(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	key := encryptedWALTestKey(2)
	wal, err := NewWAL(dir, encryptedWALTestConfig(dir, key))
	require.NoError(t, err)
	batch := wal.NewBatch()
	ids := []NodeID{"doc-one", "doc-two", "doc-three", "doc-four"}
	sizes := []int{256 << 10, 128 << 10, 2 << 20, 256 << 10}
	for i, id := range ids {
		require.NoError(t, batch.AppendNode(OpCreateNode, &Node{
			ID: id, Properties: map[string]any{"body": string(bytes.Repeat([]byte{byte('a' + i)}, sizes[i]))},
		}))
	}
	first, last, err := batch.CommitWithSeq()
	require.NoError(t, err)
	require.Equal(t, first+3, last)
	require.NoError(t, wal.Close())
	active := walActivePath(dir)
	raw, err := os.ReadFile(active)
	require.NoError(t, err)
	cipher, err := newWALFrameCipher(key)
	require.NoError(t, err)
	frames := readEncryptedWALFrames(t, active, cipher)
	entries := encryptedWALFrameEntries(t, frames)
	require.Len(t, entries, len(ids))
	for i, entry := range entries {
		require.Equal(t, first+uint64(i), entry.Sequence)
		require.Equal(t, walFormatVersionEncrypted, frames[i].version)
		body := string(bytes.Repeat([]byte{byte('a' + i)}, sizes[i]))
		require.False(t, bytes.Contains(raw, []byte(body)))
		var image WALNodeData
		require.NoError(t, decodeRecoveryPayload(entry.Data, &image))
		require.Equal(t, ids[i], image.Node.ID)
		require.Equal(t, body, image.Node.Properties["body"])
	}
}

func TestAnchorWriterReusesFramesAcrossSyncs(t *testing.T) {
	testWALFrameFormats(t, checkAnchorWriterReusesFramesAcrossSyncs)
}

func checkAnchorWriterReusesFramesAcrossSyncs(t *testing.T, key []byte) {
	t.Cleanup(config.WithWALEnabled())
	dir := t.TempDir()
	w, err := NewWAL(dir, encryptedWALTestConfig(dir, key))
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close() })
	batch := w.newManagedVectorAnchorBatch()
	var expected []*Node
	var first *byte
	// The middle record exceeds the retention limit. A later small flush
	// should reuse the first buffer without retaining the oversized frame.
	for i, chunks := range []int{4, 40, 4} {
		image := managedAnchorBatchImage(NodeID(fmt.Sprintf("test:anchor-%d", i)), chunkVectors(chunks, 8192, float32(i))...)
		identity, digest := managedAnchorBatchProof(t, image)
		payload, _, err := managedVectorAnchorRecord(t.Context(), image)
		require.NoError(t, err)
		expected = append(expected, payload.SourceNode)
		queued, err := batch.anchored(t.Context(), image, identity, digest)
		require.NoError(t, err)
		require.True(t, queued)
		require.NoError(t, batch.flush(t.Context()))
		frame := batch.batch.anchorBuffers.frame
		require.NotEmpty(t, frame)
		require.LessOrEqual(t, cap(frame), maxWALBatchFrameScratchBytes)
		if first == nil {
			first = &frame[0]
		} else {
			require.Same(t, first, &frame[0])
		}
	}
	require.NoError(t, w.Close())
	entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, key)
	require.NoError(t, err)
	require.Len(t, entries, len(expected))
	for i, e := range entries {
		require.Equal(t, opManagedVectorAnchor, e.Operation)
		require.Equal(t, uint64(i+1), e.Sequence)
		require.Equal(t, i == 1, len(e.Data) > maxWALBatchFrameScratchBytes)
		var got walManagedVectorAnchorPayload
		require.NoError(t, decodeRecoveryPayload(e.Data, &got))
		require.Equal(t, managedVectorAnchorProofVersion, got.Version)
		source := *expected[i]
		source.ID = NodeID(e.Database + ":" + string(source.ID))
		identity, digest := managedAnchorBatchProof(t, &source)
		require.Equal(t, identity, got.ProofIdentity)
		require.Equal(t, digest, got.ProofDigest)
		require.Equal(t, expected[i].ID, got.SourceNode.ID)
		requireExactManagedVectors(t, expected[i].ChunkEmbeddings, got.SourceNode.ChunkEmbeddings, string(expected[i].ID))
	}
}

func TestSpannedFrameBufferLifetime(t *testing.T) {
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%t", encrypted), func(t *testing.T) {
			var cipher *walFrameCipher
			if encrypted {
				var err error
				cipher, err = newWALFrameCipher(encryptedWALTestKey(9))
				require.NoError(t, err)
			}
			// All parts exceed the writer's between-record retention limit.
			batch := make([]byte, 128)
			record := walRecordFrames{batchScratch: &batch}
			for i := range 3 {
				data := bytes.Repeat([]byte{byte(i + 1)}, (2<<20)-128*i)
				entry := &WALEntry{Operation: OpRecordPart, Data: data, Checksum: crc32Checksum(data)}
				layout, err := layoutWALEntryPayload(new(bytes.Buffer), entry, false)
				require.NoError(t, err)
				record.parts = append(record.parts, layout)
			}
			var addresses []uintptr
			writer := walFlushProbe(func(frame []byte) (int, error) {
				// Record the address only. Writers cannot keep the slice after Write.
				addresses = append(addresses, reflect.ValueOf(frame).Pointer())
				size := binary.LittleEndian.Uint32(frame[5:9])
				payload, version, err := (walFrameReader{cipher: cipher}).plaintext(frame[9:9+size], frame[4])
				require.NoError(t, err)
				require.Equal(t, walFormatVersionSpanned, version)
				require.Equal(t, record.parts[len(addresses)-1].join(), payload)
				return len(frame), nil
			})
			_, err := record.write(writer, cipher)
			require.NoError(t, err)
			require.Len(t, addresses, len(record.parts))
			require.Equal(t, addresses[0], addresses[1])
			require.Equal(t, addresses[0], addresses[2])
			require.Equal(t, 128, cap(batch))
		})
	}
}
