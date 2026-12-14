package storage

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// Repeated conversions must produce the same checksum, including its decimal
// length in the outer WAL frame. Compare exact bytes before exercising replay.
func TestV4EntityConversionMapOrder(t *testing.T) {
	vectors := make(map[string][]float32)
	for i := range 16 {
		vectors[fmt.Sprintf("v%d", i)] = []float32{float32(i), 1}
	}
	props := map[string]any{"z": "last", "a": map[string]any{"b": true, "a": "first"}}
	stable := func(t *testing.T, encode func() ([]byte, error)) []byte {
		t.Helper()
		first, err := encode()
		require.NoError(t, err)
		for range 32 {
			next, err := encode()
			require.NoError(t, err)
			require.Equal(t, first, next)
		}
		return first
	}
	t.Run("node", func(t *testing.T) {
		historical, err := json.Marshal(v4GobNodePayload{ID: "test:n", NamedEmbeddings: vectors, Properties: props})
		require.NoError(t, err)
		wire := stable(t, func() ([]byte, error) { return TranscodeV4EntityChange(EntityCreateNode, historical) })
		node, err := DecodeNodePayload(wire)
		require.NoError(t, err)
		require.Equal(t, vectors, node.NamedEmbeddings)
		require.Equal(t, props, node.Properties)
	})
	t.Run("edge", func(t *testing.T) {
		historical, err := json.Marshal(v4GobEdgePayload{ID: "test:e", StartNode: "test:n", EndNode: "test:m", Type: "LINK", Properties: props})
		require.NoError(t, err)
		wire := stable(t, func() ([]byte, error) { return TranscodeV4EntityChange(EntityUpdateEdge, historical) })
		edge, err := DecodeEdgePayload(wire)
		require.NoError(t, err)
		require.Equal(t, props, edge.Properties)
	})
	t.Run("transaction", func(t *testing.T) {
		ops := []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:n", NamedEmbeddings: vectors, Properties: map[string]any{"a": int64(1), "b": "two"}}}}
		historical, err := encodeV4GobEntityTransaction("test", "old", ops, CommitModeImplicit)
		require.NoError(t, err)
		wire := stable(t, func() ([]byte, error) { return TranscodeV4EntityTransaction(historical) })
		_, got, err := DecodeEntityTransaction(wire)
		require.NoError(t, err)
		require.Len(t, got, 1)
		require.Equal(t, vectors, got[0].Node.NamedEmbeddings)
		require.Equal(t, ops[0].Node.Properties, got[0].Node.Properties)
	})
}

func TestV4MapOrderPreservesWireTypes(t *testing.T) {
	// A nested map with a signed byte and an unsigned byte. The outer
	// transport struct remains in declaration order, even if unsorted.
	wire := []byte{0x82, 0xa1, 'z', 0x91, 0x82, 0xa1, 'b', 0xcc, 1, 0xa1, 'a', 0xd0, 1, 0xa1, 'a', 0xc0}
	got, err := orderV4EntityMaps(wire, nil)
	require.NoError(t, err)
	require.Equal(t, []byte{0x82, 0xa1, 'z', 0x91, 0x82, 0xa1, 'a', 0xd0, 1, 0xa1, 'b', 0xcc, 1, 0xa1, 'a', 0xc0}, got)
	_, err = orderV4EntityMaps(nil, ErrInvalidID)
	require.ErrorIs(t, err, ErrInvalidID)
	for _, malformed := range [][]byte{
		{0xdf, 0xff, 0xff, 0xff, 0xff}, // impossible count
		{0x81, 0xc0},                   // missing value
		{0x81, 0xa1, 'z', 0x82, 0xa1, 'a', 0xc0, 0xa1, 'a', 0xc0}, // duplicate property key
		{0xc0, 0xc0}, // trailing value
	} {
		_, err = orderV4EntityMaps(malformed, nil)
		require.Error(t, err, "malformed wire %x", malformed)
	}
	_, err = orderWireMaps([]byte{0x91, 0x82, 0xa1, 'a', 0xc0, 0xa1, 'a', 0xc0}, false)
	require.ErrorIs(t, err, ErrInvalidData)
}

// A previous upgrade could durably publish one converted segment before a
// restart. Do not reorder fixed fields of an already deterministic image.
func TestV4EntityConversionKeepsSingleMapWire(t *testing.T) {
	ops := []Operation{{Type: OpCreateNode, Node: &Node{ID: "test:n", NamedEmbeddings: map[string][]float32{"v": {1, 2}}, Properties: map[string]any{"Node": "string"}}}}
	historical, err := encodeV4GobEntityTransaction("test", "old", ops, CommitModeImplicit)
	require.NoError(t, err)
	envelope, decoded, err := decodeV4GobEntityTransaction(historical)
	require.NoError(t, err)
	original, err := EncodeEntityTransaction(EntityTransactionRequest{Namespace: envelope.Namespace, LogicalID: envelope.LogicalTxID, Operations: decoded, Mode: envelope.Mode})
	require.NoError(t, err)
	got, err := TranscodeV4EntityTransaction(historical)
	require.NoError(t, err)
	require.Equal(t, original, got)
}

// Exercise the first Map32 length without materializing a Go map of entities.
func TestV4MapOrderLargePropertyDictionary(t *testing.T) {
	const count = 1 << 16
	wire := []byte{0x81, 0xaa, 'P', 'r', 'o', 'p', 'e', 'r', 't', 'i', 'e', 's', 0xdf, 0, 1, 0, 0}
	header := len(wire)
	for i := count; i > 0; i-- {
		wire = append(wire, 0xce)
		wire = binary.BigEndian.AppendUint32(wire, uint32(i))
		wire = append(wire, 0xc0)
	}
	ordered, err := orderV4EntityMaps(wire, nil)
	require.NoError(t, err)
	require.Len(t, ordered, header+6*count)
	for i := range count {
		pair := ordered[header+6*i:]
		if pair[0] != 0xce || binary.BigEndian.Uint32(pair[1:]) != uint32(i+1) || pair[5] != 0xc0 {
			t.Fatalf("wrong pair at position %d", i)
		}
	}
}
