package storage

import (
	"bytes"
	"encoding/gob"
	"fmt"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEmbeddingChunkDecodeReservation(t *testing.T) {
	// Pre-sizing a destination must not decide whether a stored value is valid.
	check := func(data []byte) {
		t.Helper()
		var want []float32
		expected := decodeValue(data, &want)
		got, err := decodeEmbedding(data)
		if expected != nil {
			require.EqualError(t, err, expected.Error())
			require.Nil(t, got)
			return
		}
		require.NoError(t, err)
		sameFloatBits(t, want, got)
	}
	for _, n := range []int{0, 1, 15, 16, 2048, maxChunkDecodeValueBytes / 4, maxChunkDecodeValueBytes/4 + 1} {
		values := make([]float32, n)
		if n > 0 {
			values[0] = math.Float32frombits(0x80000000)
		}
		if n > 1 {
			values[n-1] = math.Float32frombits(0x7fc00001)
		}
		raw, err := encodeEmbedding(values)
		require.NoError(t, err)
		check(raw)
		check(raw[:len(raw)-1])
		if n > 0 {
			raw[len(raw)-5] = 0xc1
			check(raw)
		}
	}
	for _, v := range []any{[]float32(nil), []int{1, 2, 3}, []float64{1.125, -2.5}, "incompatible"} {
		raw, err := encodeValue(v)
		require.NoError(t, err)
		check(raw)
	}
	var buf bytes.Buffer
	require.NoError(t, gob.NewEncoder(&buf).Encode([]float32{1, 2, 3}))
	check(buf.Bytes())
	header := append([]byte(serializationMagic), serializationVersion, serializerIDMsgpack)
	check(append(header, 0xdd, 0x00, 0x01, 0x00, 0x00))
}

func BenchmarkEmbeddingChunkDecodeReservation(b *testing.B) {
	for _, dims := range []int{16, 768, 2048, maxChunkDecodeValueBytes / 4, 8192} {
		b.Run(fmt.Sprint(dims), func(b *testing.B) {
			values := chunkVectors(1, dims, 0)[0]
			data, err := encodeEmbedding(values)
			require.NoError(b, err)
			b.ReportAllocs()
			b.SetBytes(int64(len(data)))
			b.ResetTimer()
			for b.Loop() {
				got, err := decodeEmbedding(data)
				if err != nil || len(got) != dims || got[dims-1] != values[dims-1] {
					b.Fatalf("decode length %d, error %v", len(got), err)
				}
			}
		})
	}
}
