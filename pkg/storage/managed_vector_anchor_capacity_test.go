package storage

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestLargeAnchorReserveEquivalence(t *testing.T) {
	for _, dims := range []int{1, 209715, 209716, 524288, 4 << 20} {
		t.Run(fmt.Sprint(dims), func(t *testing.T) {
			v := make([]float32, dims)
			for i := range v {
				v[i] = float32(i%1777) - 0.25
			}
			node := managedAnchorBatchImage("test:large", v)
			node.Properties = map[string]any{"body": strings.Repeat("body", 70000)}
			rec, _, err := managedVectorAnchorRecord(t.Context(), node)
			require.NoError(t, err)
			want, err := marshalWALRecoveryPayload(nil, &rec)
			require.NoError(t, err)
			b := BatchWriter{anchorBuffers: new(anchorRecordBuffers)}
			got, err := b.encode(&rec)
			require.NoError(t, err)
			var a, z walManagedVectorAnchorPayload
			require.NoError(t, decodeRecoveryPayload(want, &a))
			require.NoError(t, decodeRecoveryPayload(got, &z))
			require.Equal(t, a.SourceNode.Properties, z.SourceNode.Properties)
			require.Equal(t, a.SourceNode.ChunkEmbeddings, z.SourceNode.ChunkEmbeddings)
			require.Equal(t, a.Version, z.Version)
			prev := bytes.Clone(got)
			v[0] = 800
			_, err = b.encode(&rec)
			require.NoError(t, err)
			require.True(t, bytes.Equal(prev, got))
		})
	}
}
