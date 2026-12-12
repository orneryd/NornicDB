package storage

import (
	"bytes"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAnchorTerminalEncoderOwnership(t *testing.T) {
	for _, outcome := range []string{"commit", "failed-write", "rollback"} {
		t.Run(outcome, func(t *testing.T) {
			wal := managedAnchorBatchJournal(t, t.TempDir())
			b := &BatchWriter{wal: wal, anchorBuffers: new(anchorRecordBuffers)}
			var expected [][]byte
			for i, width := range []int{850 << 10, 256 << 10} {
				node := managedAnchorBatchImage("test:anchor", []float32{0, float32(i + 1)})
				node.Properties["text"] = strings.Repeat("body", width/4)
				value, db, err := managedVectorAnchorRecord(t.Context(), node)
				require.NoError(t, err)
				require.NoError(t, b.append(opManagedVectorAnchor, &value, db))
				expected = append(expected, bytes.Clone(b.pending[i].Data))
				node.ChunkEmbeddings[0][1] = -1
				node.Properties["text"] = "mutated"
				if i == 0 {
					require.Nil(t, b.anchorBuffers.terminal)
				}
			}
			e := b.anchorBuffers.terminal
			require.NotNil(t, e)
			require.Same(t, &e.buffer.Bytes()[0], &b.pending[1].Data[0])
			switch outcome {
			case "commit":
				require.NoError(t, b.Commit())
				require.Nil(t, b.anchorBuffers.terminal)
				require.NoError(t, wal.Close())
				entries, err := ReadWALEntriesFromDir(t.Context(), wal.Config().Dir)
				require.NoError(t, err)
				require.Len(t, entries, len(expected))
				for i, entry := range entries {
					require.Equal(t, expected[i], []byte(entry.Data))
				}
			case "failed-write":
				require.NoError(t, wal.Close())
				require.Error(t, b.Commit())
				require.Same(t, e, b.anchorBuffers.terminal)
				require.Equal(t, expected[1], b.pending[1].Data)
				b.Rollback()
			case "rollback":
				b.Rollback()
			}
			require.Nil(t, b.anchorBuffers.terminal)
			require.Zero(t, b.Len())
		})
	}
}
