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
