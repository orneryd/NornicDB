package storage

import (
	"bytes"
	"encoding/binary"
	"testing"

	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestBorrowedLargeFrameReturnedAfterEncryptedAnchor(t *testing.T) {
	for _, tc := range []struct {
		name    string
		regions int
	}{
		{"frame only", 1}, {"frame and payload", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Cleanup(config.WithWALEnabled())
			dir := t.TempDir()
			key := encryptedWALTestKey(2)
			w, err := NewWAL(dir, encryptedWALTestConfig(dir, key))
			require.NoError(t, err)
			t.Cleanup(func() { _ = w.Close() })
			batch := w.newManagedVectorAnchorBatch()
			var backing []byte
			var calls, room int
			batch.borrowFrame = func(size int) []byte {
				calls++
				room = size
				size *= tc.regions
				backing = bytes.Repeat([]byte{0xaa}, size+64)
				return backing[32 : 32 : 32+size]
			}
			image := managedAnchorBatchImage("test:large-frame", chunkVectors(64, 8192, 1.0)...)
			proof, digest := managedAnchorBatchProof(t, image)
			queued, err := batch.anchored(t.Context(), image, proof, digest)
			require.NoError(t, err)
			require.True(t, queued)
			require.NoError(t, batch.flush(t.Context()))
			require.Equal(t, 1, calls)
			require.Equal(t, uint32(walMagic), binary.LittleEndian.Uint32(backing[32:36]))
			require.Equal(t, bytes.Repeat([]byte{0xaa}, 32), backing[:32])
			require.Equal(t, backing[:32], backing[len(backing)-32:])
			require.Equal(t, room, cap(batch.batch.anchorBuffers.frame))
			if tc.regions == 2 {
				require.True(t, bytes.HasPrefix(backing[32+room:], []byte(serializationMagic)), "the frame must not overwrite the borrowed payload")
			}
			clear(backing)
			require.NoError(t, w.Close())
			entries, err := ReadWALEntriesFromDirWithKey(t.Context(), dir, key)
			require.NoError(t, err)
			require.Len(t, entries, 1)
			require.Equal(t, opManagedVectorAnchor, entries[0].Operation)
			var saved walManagedVectorAnchorPayload
			require.NoError(t, decodeRecoveryPayload(entries[0].Data, &saved))
			require.Equal(t, "test", entries[0].Database)
			require.Equal(t, NodeID("large-frame"), saved.SourceNode.ID)
			require.Equal(t, image.ID, NodeID(entries[0].Database+":"+string(saved.SourceNode.ID)))
			requireExactManagedVectors(t, image.ChunkEmbeddings, saved.SourceNode.ChunkEmbeddings, "encrypted anchor")
		})
	}
}
