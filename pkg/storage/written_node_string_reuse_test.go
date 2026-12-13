package storage

import (
	"strings"
	"testing"
	"unsafe"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"
)

func TestWrittenBodyUsesOnlyVerifiedCachedStrings(t *testing.T) {
	e := newTestEngine(t)
	id := NodeID("test:doc")
	text := strings.Repeat("read image ", 3000)
	body := func(n *Node) []byte {
		var data []byte
		require.NoError(t, e.withUpdate(t.Context(), updateRequest{}, func(tx *badger.Txn) error {
			var err error
			data, _, err = e.encodeNode(tx, n)
			return err
		}))
		return data
	}
	old, err := e.decodeWrittenNode(id, body(&Node{ID: id, Properties: map[string]any{"match": text, "changed": text, "typed": text, "removed": text}}))
	require.NoError(t, err)
	src := &Node{ID: id, Properties: map[string]any{"match": strings.Clone(text), "changed": text + "!", "typed": []byte(text), "added": "new"}, ChunkEmbeddings: [][]float32{{1, 2}}}
	data := body(src)
	e.cacheStoreNodeBody(id, 7, old, ^uint64(0))
	cached, ok := e.cacheLoadNodeBody(id, 7, nil, nodeBodyBorrowed)
	require.True(t, ok, "fixture must admit a decoded snapshot body after setup writes")
	got, err := e.writtenNodeImage(data, src)
	require.NoError(t, err)
	require.Equal(t, src.Properties, got.Properties)
	require.True(t, unsafe.StringData(cached.Properties["match"].(string)) == unsafe.StringData(got.Properties["match"].(string)))
	got.Properties["changed"] = "mutated"
	require.Equal(t, text, old.Properties["changed"])
	_, err = e.decodeWrittenNode(id, data[:len(data)/2])
	require.Error(t, err)
}

func TestWrittenBodyDuringCacheEviction(t *testing.T) {
	e := newTestEngine(t)
	id := NodeID("test:evict")
	value := strings.Repeat("base", 4096)
	var data []byte
	require.NoError(t, e.withUpdate(t.Context(), updateRequest{}, func(tx *badger.Txn) error {
		var err error
		data, _, err = e.encodeNode(tx, &Node{ID: id, Properties: map[string]any{"text": value}})
		return err
	}))
	decoded, err := e.decodeWrittenNode(id, data)
	require.NoError(t, err)
	stale := copyNode(decoded)
	stale.Properties["text"] = strings.Repeat("zero", 4096)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := range 100 {
			e.cacheStoreNodeBody(id, uint64(i+1), stale, ^uint64(0))
			e.cacheDeleteNode(id, nodeCacheBodyOnly)
			e.cacheStoreNodeBody(id, uint64(i+1), decoded, ^uint64(0))
		}
	}()
	defer func() { <-done }()
	for range 100 {
		got, err := e.decodeWrittenNode(id, data)
		require.NoError(t, err)
		require.Equal(t, value, got.Properties["text"])
	}
}
