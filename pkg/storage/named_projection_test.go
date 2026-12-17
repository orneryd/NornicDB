package storage

import (
	"bytes"
	"context"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestStrippedScanNamedVectors(t *testing.T) {
	node := Node{ID: "db:p", Labels: []string{"Point"}, NamedEmbeddings: map[string][]float32{"default": make([]float32, 768), "second": {1, 2}}}
	body, err := encodeValue(node)
	require.NoError(t, err)
	scan := newProjectedNodeDecoder(nil, nil, StreamNodesOptions{StripEmbeddings: true})
	var got Node
	require.NoError(t, scan.decodeMetadata(body, &got))
	require.True(t, got.NamedEmbeddings == nil, "stripped scan materialized named vectors")
	require.Equal(t, node.ID, got.ID)
	require.Equal(t, node.Labels, got.Labels)
	full := newProjectedNodeDecoder(nil, nil, StreamNodesOptions{WithEmbeddings: true})
	var hydrated Node
	require.NoError(t, full.decodeMetadata(body, &hydrated))
	require.Equal(t, node.NamedEmbeddings, hydrated.NamedEmbeddings)
}

func TestOrderedPrefixKeepsPendingWrites(t *testing.T) {
	ctx := context.Background()
	db, err := NewBadgerEngine(t.TempDir())
	require.NoError(t, err)
	defer db.Close()
	for _, id := range []NodeID{"db:b", "db:c", "db:d", "db:e"} {
		_, err := db.CreateNode(ctx, &Node{ID: id, Labels: []string{"Point"}})
		require.NoError(t, err)
	}
	overlay := &capturedNodes{touched: map[NodeID]bool{"db:a": true, "db:c": true}, nodes: []*Node{{ID: "db:a"}}}
	read := func(ctx context.Context, fn func(*badger.Txn) error) error { return db.withView(fn) }
	var ids []NodeID
	opts := StreamNodesOptions{Prefix: "db:", OrderedPrefixDone: func() bool { return len(ids) == 2 }}
	require.NoError(t, db.streamNodesWithOptionsAtView(ctx, read, overlay, opts, nodeBodyCacheAdmit, func(node *Node) error {
		ids = append(ids, node.ID)
		return nil
	}))
	require.Equal(t, []NodeID{"db:b", "db:d", "db:a"}, ids)
}

func TestStrippedScanRejectsDamagedNamedVectors(t *testing.T) {
	node := Node{ID: "test", NamedEmbeddings: map[string][]float32{"probe": {1, 2}}}
	body, err := encodeValue(node)
	require.NoError(t, err)
	pos := bytes.Index(body, []byte("probe"))
	require.GreaterOrEqual(t, pos, 0)
	// Keep the canonical suffix. A skip based solely on the byte length
	// would accept an invalid element marker or a truncated float.
	start := pos + len("probe") + 1
	require.Equal(t, byte(0xca), body[start])
	broken := bytes.Clone(body)
	broken[start] = 0xc1
	short := append(bytes.Clone(body[:start]), body[start+1:]...)
	scan := newProjectedNodeDecoder(nil, nil, StreamNodesOptions{StripEmbeddings: true})
	for _, data := range [][]byte{broken, short} {
		require.Error(t, decodeValue(data, &Node{}))
		require.Error(t, scan.decodeMetadata(data, &Node{}))
		require.Zero(t, scan.reader.Len())
	}
	var got Node
	require.NoError(t, scan.decodeMetadata(body, &got))
	require.Equal(t, node.ID, got.ID)
	require.Nil(t, got.NamedEmbeddings)
}

func TestStrippedScanNamedVectorsWithMetadata(t *testing.T) {
	node := Node{ID: "test:sample", NamedEmbeddings: map[string][]float32{"default": {1, 2, 3}}, EmbedMeta: map[string]any{"chunk_count": int64(2)}}
	metadata := node.RuntimeMetadata()
	metadata.EmbeddingsStoredSeparately = true
	metadata.VisibilitySuppressed = true
	node.SetRuntimeMetadata(metadata)
	body, err := encodeValue(node)
	require.NoError(t, err)
	scan := newProjectedNodeDecoder(nil, nil, StreamNodesOptions{StripEmbeddings: true})
	var got Node
	require.NoError(t, scan.decodeMetadata(body, &got))
	require.Nil(t, got.NamedEmbeddings)
	require.Equal(t, node.EmbedMeta, got.EmbedMeta)
	require.Equal(t, metadata, got.RuntimeMetadata())
	require.Error(t, scan.decodeMetadata(body[:len(body)-1], &Node{}))
}

func TestPropertyKeysOnlyLabelScan(t *testing.T) {
	db := newTestEngine(t)
	ctx := t.Context()
	node := &Node{ID: "test:sample", Labels: []string{"Sample"}, Properties: map[string]any{"key": int64(4), "items": []int64{1, 2}}, NamedEmbeddings: map[string][]float32{"main": {1, 2}}}
	_, err := db.CreateNode(ctx, node)
	require.NoError(t, err)
	for _, cold := range []bool{false, true} {
		if cold {
			db.cacheDeleteNode(node.ID, nodeCacheAllForms)
		}
		seen := 0
		require.NoError(t, db.StreamNodesWithOptions(ctx, StreamNodesOptions{
			Label: "Sample", QueryNodes: true, StripEmbeddings: true, PropertyKeysOnly: true, ApplyDecayFilter: true,
		}, func(row *Node) error {
			seen++
			require.Equal(t, node.ID, row.ID)
			require.Equal(t, map[string]any{"key": nil, "items": nil}, row.Properties)
			require.Nil(t, row.NamedEmbeddings)
			row.Properties["key"] = "mutated"
			return nil
		}))
		require.Equal(t, 1, seen)
	}
	got, err := db.GetNode(ctx, node.ID)
	require.NoError(t, err)
	require.Equal(t, node.Properties, got.Properties)
	require.Equal(t, node.NamedEmbeddings, got.NamedEmbeddings)
}
