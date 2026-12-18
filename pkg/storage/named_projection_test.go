package storage

import (
	"bytes"
	"context"
	"testing"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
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
	db, err := fixtureowner.OwnResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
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
	scan := newProjectedNodeDecoder(nil, nil, StreamNodesOptions{StripEmbeddings: true})
	for _, named := range []map[string][]float32{node.NamedEmbeddings, nil} {
		node.NamedEmbeddings = named
		body, err := encodeValue(node)
		require.NoError(t, err)
		if named == nil {
			_, fields, found := bytes.Cut(body, []byte("NamedEmbeddings"))
			require.True(t, found)
			rest, ok := afterCanonicalNamedEmbeddings(fields)
			require.True(t, ok, "a nil named vector map should not restart the decoder")
			require.Equal(t, fields[1:], rest)
		}
		for end := 0; end <= len(body); end++ {
			var got, want Node
			err := scan.decodeMetadata(body[:end], &got)
			if ref := decodeValue(body[:end], &want); ref != nil {
				require.EqualError(t, err, ref.Error(), "prefix %d", end)
			} else {
				require.NoError(t, err)
				want.NamedEmbeddings = nil
				require.Equal(t, want, got)
				require.Equal(t, node.EmbedMeta, got.EmbedMeta)
				require.Equal(t, metadata, got.RuntimeMetadata())
			}
			require.Zero(t, scan.reader.Len())
		}
	}
}

func TestPropertyKeysOnlyLabelScan(t *testing.T) {
	db := newTestEngine(t)
	ctx := t.Context()
	ids := []NodeID{"test:one", "test:two"}
	for _, id := range ids {
		_, err := db.CreateNode(ctx, &Node{ID: id, Labels: []string{"Sample"}, Properties: map[string]any{"key": int64(4), string(id): []int64{1, 2}}, NamedEmbeddings: map[string][]float32{"main": {1, 2}}, ChunkEmbeddings: [][]float32{{1, 2, 3}}})
		require.NoError(t, err)
		_, err = db.GetNode(ctx, id)
		require.NoError(t, err)
	}
	for _, cold := range []bool{false, true} {
		if cold {
			for _, id := range ids {
				db.cacheDeleteNode(id, nodeCacheAllForms)
			}
		}
		var rows []*Node
		require.NoError(t, db.StreamNodesWithOptions(ctx, StreamNodesOptions{
			Label: "Sample", QueryNodes: true, StripEmbeddings: true, PropertyKeysOnly: true, ApplyDecayFilter: true,
		}, func(row *Node) error {
			require.Equal(t, map[string]any{"key": nil, string(row.ID): nil}, row.Properties)
			require.Nil(t, row.NamedEmbeddings)
			require.Empty(t, row.ChunkEmbeddings)
			row.Properties["key"] = row.ID
			row.Labels[0] = string(row.ID)
			rows = append(rows, row)
			return nil
		}))
		require.Len(t, rows, 2)
		require.ElementsMatch(t, ids, []NodeID{rows[0].ID, rows[1].ID})
		for _, row := range rows {
			require.Equal(t, row.ID, row.Properties["key"])
			require.Equal(t, []string{string(row.ID)}, row.Labels)
			got, err := db.GetNode(ctx, row.ID)
			require.NoError(t, err)
			require.Equal(t, []string{"Sample"}, got.Labels)
			require.Equal(t, int64(4), got.Properties["key"])
			require.Equal(t, []float32{1, 2}, got.NamedEmbeddings["main"])
			require.Equal(t, [][]float32{{1, 2, 3}}, got.ChunkEmbeddings)
		}
	}
}
