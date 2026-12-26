package storage

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// lazyEmbeddingCase is a committed node whose chunk vectors live in the
// embedding key space: written by the body encoder when the node is too large
// (legacy), or by the embed worker's sidecar.
type lazyEmbeddingCase struct {
	name   string
	chunks int
	create func(t *testing.T, b *BadgerEngine, id NodeID) [][]float32
}

func lazyEmbeddingCases() []lazyEmbeddingCase {
	return []lazyEmbeddingCase{
		{name: "body-overflow", chunks: 4, create: func(t *testing.T, b *BadgerEngine, id NodeID) [][]float32 {
			chunks := makeLargeChunkEmbeddings()
			_, err := b.CreateNode(context.Background(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"title": "t"}, ChunkEmbeddings: chunks})
			require.NoError(t, err)
			return chunks
		}},
		{name: "worker-sidecar", chunks: 1, create: func(t *testing.T, b *BadgerEngine, id NodeID) [][]float32 {
			_, err := b.CreateNode(context.Background(), &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"title": "t"}})
			require.NoError(t, err)
			vector := make([]float32, 2048)
			for i := range vector {
				vector[i] = float32(i%7) + 0.5
			}
			chunks := [][]float32{vector}
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), embeddingWriteback(t, b, id, chunks, map[string]any{"has_embedding": true, "chunk_count": 1}, time.Time{})))
			return chunks
		}},
	}
}

// corruptFirstEmbeddingChunk overwrites the node's first stored chunk with a
// value no reader can decode, so any read of it fails.
func corruptFirstEmbeddingChunk(t *testing.T, b *BadgerEngine, id NodeID) {
	t.Helper()
	require.NoError(t, b.withUpdate(context.Background(), updateRequest{}, func(txn *badger.Txn) error {
		return txn.Set(embeddingKey(id, 0), []byte{0xc1})
	}))
}

// TestTransactionGetQueryNodeReadsNoChunk: the transaction's
// embedding-free read, which query execution uses, settles the node's
// embedding metadata (the sidecar's included) but never reads a stored chunk
// vector, on a body-cache miss and hit alike; GetNode still reads them all.
func TestTransactionGetQueryNodeReadsNoChunk(t *testing.T) {
	for _, tc := range lazyEmbeddingCases() {
		t.Run(tc.name, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			id := NodeID("test:lazy")
			chunks := tc.create(t, b, id)

			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			full, err := tx.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, chunks, full.ChunkEmbeddings)
			require.NoError(t, tx.Rollback())

			corruptFirstEmbeddingChunk(t, b, id)
			tx, err = b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			for read := 0; read < 2; read++ {
				node, err := tx.GetQueryNode(t.Context(), id)
				require.NoError(t, err)
				require.Empty(t, node.ChunkEmbeddings)
				require.False(t, node.RuntimeMetadata().EmbeddingsStoredSeparately)
				require.Equal(t, tc.chunks, chunkCountFromMeta(node.EmbedMeta))
				require.True(t, node.HasChunkEmbeddings())
				require.Equal(t, "t", node.Properties["title"])
				require.Equal(t, []string{"Doc"}, node.Labels)
			}
			_, err = tx.GetNode(t.Context(), id)
			require.ErrorContains(t, err, "embedding chunk 0")
		})
	}
}

// TestTransactionGetQueryNodeKeepsFullReads: an embedding-free
// read leaves no embedding-free node behind for later full reads (body cache,
// node cache), and an update written from it keeps the stored vectors while
// the embedding source is unchanged and, for the worker's managed embeddings,
// drops them when it changes (#963), as an update from a full read does.
func TestTransactionGetQueryNodeKeepsFullReads(t *testing.T) {
	for _, tc := range lazyEmbeddingCases() {
		t.Run(tc.name, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Exclude: []string{"other"}, IncludeLabels: true})
			id := NodeID("test:lazy")
			chunks := tc.create(t, b, id)

			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			node, err := tx.GetQueryNode(t.Context(), id)
			require.NoError(t, err)
			require.Empty(t, node.ChunkEmbeddings)
			full, err := tx.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, chunks, full.ChunkEmbeddings)

			node.Properties["other"] = int64(1)
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
			require.NoError(t, tx.Commit())

			stored, err := b.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, int64(1), stored.Properties["other"])
			require.Equal(t, chunks, stored.ChunkEmbeddings)
			require.Equal(t, tc.chunks, chunkCountFromMeta(stored.EmbedMeta))

			tx, err = b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			reread, err := tx.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, chunks, reread.ChunkEmbeddings)
			require.NoError(t, tx.Rollback())

			if tc.name != "worker-sidecar" {
				return // managed embeddings only
			}
			tx, err = b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			node, err = tx.GetQueryNode(t.Context(), id)
			require.NoError(t, err)
			node.Properties["title"] = "new text"
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
			require.NoError(t, tx.Commit())
			stored, err = b.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Empty(t, stored.ChunkEmbeddings)
			require.False(t, stored.HasChunkEmbeddings())
		})
	}
}

// TestTransactionGetQueryNodeVisibility: the embedding-free read
// sees what GetNode sees in the transaction (its pending writes, its
// deletes), sharing in-memory vectors instead of copying them.
func TestTransactionGetQueryNodeVisibility(t *testing.T) {
	b := newSidecarTestBadger(t)
	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()

	pending := &Node{ID: "test:pending", Labels: []string{"Doc"}, Properties: map[string]any{"title": "p"}, ChunkEmbeddings: [][]float32{{1, 2}}}
	_, err = tx.CreateNode(t.Context(), pending)
	require.NoError(t, err)
	got, err := tx.GetQueryNode(t.Context(), pending.ID)
	require.NoError(t, err)
	require.Equal(t, "p", got.Properties["title"])
	require.True(t, got.HasChunkEmbeddings())
	got.Properties["title"] = "changed"
	again, err := tx.GetNode(t.Context(), pending.ID)
	require.NoError(t, err)
	require.Equal(t, "p", again.Properties["title"])

	require.NoError(t, tx.DeleteGraphNode(t.Context(), pending.ID, CascadeEdges))
	_, err = tx.GetQueryNode(t.Context(), pending.ID)
	require.ErrorIs(t, err, ErrNotFound)
	_, err = tx.GetQueryNode(t.Context(), "test:missing")
	require.ErrorIs(t, err, ErrNotFound)
}

func TestNodeHasChunkEmbeddings(t *testing.T) {
	require.False(t, (*Node)(nil).HasChunkEmbeddings())
	require.False(t, (&Node{}).HasChunkEmbeddings())
	require.False(t, (&Node{ChunkEmbeddings: [][]float32{{}}}).HasChunkEmbeddings())
	require.True(t, (&Node{ChunkEmbeddings: [][]float32{{1}}}).HasChunkEmbeddings())
	require.True(t, (&Node{EmbedMeta: map[string]any{"chunk_count": int64(2)}}).HasChunkEmbeddings())
	require.False(t, (&Node{EmbedMeta: map[string]any{"chunk_count": 0}}).HasChunkEmbeddings())
}

// A batch read without vectors tells that a node has some as the single read does, also
// when the node was written without a count of them.
func TestBatchWithoutEmbeddingsKeepsTheEmbeddingState(t *testing.T) {
	engine := fixtureowner.Own(t, fixtureowner.Track(t, NewMemoryEngine(), ErrStorageClosed))
	for id, vectors := range map[NodeID][][]float32{"nornic:with": {{1, 2}, {3, 4}}, "nornic:without": nil} {
		_, err := engine.CreateNode(t.Context(), &Node{ID: id, Labels: []string{"Article"}, ChunkEmbeddings: vectors})
		require.NoError(t, err)
	}
	for _, attempt := range []string{"stored", "cached"} {
		nodes, err := engine.BatchGetNodesWithoutEmbeddings(t.Context(), []NodeID{"nornic:with", "nornic:without"})
		require.NoError(t, err)
		for id, node := range nodes {
			single, err := engine.GetQueryNode(t.Context(), id)
			require.NoError(t, err)
			require.Empty(t, node.ChunkEmbeddings, attempt)
			require.Equal(t, single.HasChunkEmbeddings(), node.HasChunkEmbeddings(), "%s, %s", id, attempt)
		}
		require.True(t, nodes["nornic:with"].HasChunkEmbeddings(), attempt)
		require.False(t, nodes["nornic:without"].HasChunkEmbeddings(), attempt)
	}
}

// TestTransactionGetQueryNodeKeepsEmbeddingKeyLifecycle: a node
// read without vectors and then written back or deleted in the same
// transaction leaves the stored embedding keys exactly as a full read does:
// the write-back keeps what the full read keeps, and the delete removes them.
func TestTransactionGetQueryNodeKeepsEmbeddingKeyLifecycle(t *testing.T) {
	type outcome struct {
		keysAfterCreate int
		keysAfterUpdate int
		chunksAfter     [][]float32
		keysAfterDelete int
	}
	run := func(t *testing.T, tc lazyEmbeddingCase, vectorFree bool) outcome {
		b := newSidecarTestBadger(t)
		id := NodeID("test:lazy-lifecycle")
		tc.create(t, b, id)
		read := func(tx *BadgerTransaction) (*Node, error) {
			if vectorFree {
				return tx.GetQueryNode(t.Context(), id)
			}
			return tx.GetNode(t.Context(), id)
		}
		var out outcome
		out.keysAfterCreate = countQueryReadEmbeddingKeys(t, b, id)

		tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		node, err := read(tx)
		require.NoError(t, err)
		node.Properties["seen"] = true
		require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: node, Policy: ClientNodeEdits}))
		require.NoError(t, tx.Commit())
		out.keysAfterUpdate = countQueryReadEmbeddingKeys(t, b, id)
		b.invalidateCachesAfterRestore()
		stored, err := b.GetNode(t.Context(), id)
		require.NoError(t, err)
		out.chunksAfter = stored.ChunkEmbeddings

		tx, err = b.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		_, err = read(tx)
		require.NoError(t, err)
		require.NoError(t, tx.DeleteGraphNode(t.Context(), id, CascadeEdges))
		require.NoError(t, tx.Commit())
		out.keysAfterDelete = countQueryReadEmbeddingKeys(t, b, id)
		return out
	}
	for _, tc := range lazyEmbeddingCases() {
		t.Run(tc.name, func(t *testing.T) {
			full := run(t, tc, false)
			lazy := run(t, tc, true)
			require.Positive(t, full.keysAfterCreate)
			require.Equal(t, full, lazy)
			require.Zero(t, lazy.keysAfterDelete, "delete must remove the stored embedding keys")
		})
	}
}

// TestEngineGetQueryNodeReadsNoChunk: the engine stack's query-node read
// (BadgerEngine, through the WAL and namespaced wrappers) settles the node's
// embedding metadata as GetNode does, the worker sidecar's included, without
// reading a stored chunk vector; GetNode still reads them.
func TestEngineGetQueryNodeReadsNoChunk(t *testing.T) {
	for _, tc := range lazyEmbeddingCases() {
		t.Run(tc.name, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			id := NodeID("test:lazy")
			chunks := tc.create(t, b, id)
			full, err := b.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, chunks, full.ChunkEmbeddings)

			walLog, err := NewWAL(t.TempDir(), &WALConfig{SyncMode: "none"})
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, walLog.Close()) })
			stack := NewNamespacedEngine(NewWALEngine(b, walLog), "test")

			b.invalidateCachesAfterRestore()
			corruptFirstEmbeddingChunk(t, b, id)
			_, err = b.GetNode(t.Context(), id)
			require.Error(t, err, "the full read reads the corrupted chunk")
			for name, read := range map[string]func() (*Node, error){
				"badger": func() (*Node, error) { return b.GetQueryNode(t.Context(), id) },
				"stack":  func() (*Node, error) { return stack.GetQueryNode(t.Context(), "lazy") },
			} {
				node, err := read()
				require.NoError(t, err, name)
				require.Empty(t, node.ChunkEmbeddings, name)
				require.False(t, node.RuntimeMetadata().EmbeddingsStoredSeparately, name)
				require.Equal(t, tc.chunks, chunkCountFromMeta(node.EmbedMeta), name)
				require.True(t, node.HasChunkEmbeddings(), name)
				require.Equal(t, "t", node.Properties["title"], name)
			}
			node, err := stack.GetQueryNode(t.Context(), "lazy")
			require.NoError(t, err)
			require.Equal(t, NodeID("lazy"), node.ID)
			_, err = b.GetQueryNode(t.Context(), "test:missing")
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

// TestEngineGetQueryNodeMatchesGetNode: apart from the vectors, the query-node
// read returns what GetNode returns apart from persisted vectors, including
// after a full read, and from the write-behind overlay before a flush,
// buffered deletes included.
func TestEngineGetQueryNodeMatchesGetNode(t *testing.T) {
	stripVectors := func(n *Node) *Node {
		c := CopyNode(n)
		c.ChunkEmbeddings = nil
		c.NamedEmbeddings = nil
		// A query image decoded after a cached write carries the pinned
		// physical revision, while the write's cached full image carries its
		// existing current-image provenance. Compare the complete delivered
		// value here; source identity is independently checked below and by
		// the point/scan provenance and writeback regressions.
		c.runtime = nil
		return c
	}
	t.Run("node-cache", func(t *testing.T) {
		b := newSidecarTestBadger(t)
		id := NodeID("test:lazy")
		chunks := lazyEmbeddingCases()[0].create(t, b, id)
		full, err := b.GetNode(t.Context(), id) // fills the node cache
		require.NoError(t, err)
		node := mustReadNode(t, b.GetQueryNode, id)
		require.Empty(t, node.ChunkEmbeddings, "warming a full read must not change the metadata-read contract")
		require.True(t, node.HasChunkEmbeddings())
		reread := mustReadNode(t, b.GetNode, id)
		require.Equal(t, chunks, reread.ChunkEmbeddings, "full reads still return every persisted vector")
		require.Equal(t, stripVectors(full), stripVectors(node))
		require.Equal(t, full.RuntimeMetadata(), node.RuntimeMetadata())
		require.Equal(t, full.runtime.embeddingOwner, node.runtime.embeddingOwner)
		require.Equal(t, full.runtime.embeddingOwnerID, node.runtime.embeddingOwnerID)
	})
	t.Run("write-behind", func(t *testing.T) {
		b := newWriteBehindTestEngine(t, time.Hour)
		id := NodeID("test:buffered")
		bufferedCreate(t, b, &Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"title": "t"}, ChunkEmbeddings: [][]float32{{1, 2, 3}}})
		full, err := b.GetNode(t.Context(), id)
		require.NoError(t, err)
		node := mustReadNode(t, b.GetQueryNode, id)
		require.Equal(t, stripVectors(full), stripVectors(node))
		require.Equal(t, full.RuntimeMetadata(), node.RuntimeMetadata())
		require.True(t, node.HasChunkEmbeddings())

		tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
		require.NoError(t, err)
		require.NoError(t, tx.SetImplicit(true))
		require.NoError(t, tx.SetNamespace("test"))
		require.NoError(t, tx.DeleteGraphNode(t.Context(), id, CascadeEdges))
		require.NoError(t, tx.Commit())
		_, err = b.GetNode(t.Context(), id)
		require.ErrorIs(t, err, ErrNotFound)
		_, err = b.GetQueryNode(t.Context(), id)
		require.ErrorIs(t, err, ErrNotFound)
	})
}

// TestEngineGetQueryNodeCache: the engine keeps the vector-free node it read
// for later query-node reads, apart from the node cache: a full read still
// reads the stored vectors, and a body update, an embedding sidecar write and
// a delete are seen by the next query-node read.
func TestEngineGetQueryNodeCache(t *testing.T) {
	for _, tc := range lazyEmbeddingCases() {
		t.Run(tc.name, func(t *testing.T) {
			b := newSidecarTestBadger(t)
			id := NodeID("test:lazy")
			chunks := tc.create(t, b, id)
			b.invalidateCachesAfterRestore()

			for read := 0; read < 2; read++ {
				hits := atomic.LoadInt64(&b.cacheHits)
				node := mustReadNode(t, b.GetQueryNode, id)
				require.Equal(t, int64(read), atomic.LoadInt64(&b.cacheHits)-hits, "the second read is a cache hit")
				require.Empty(t, node.ChunkEmbeddings)
				require.True(t, node.HasChunkEmbeddings())
				require.Equal(t, "t", node.Properties["title"])
				node.Properties["title"] = "caller's copy"
			}
			full, err := b.GetNode(t.Context(), id)
			require.NoError(t, err)
			require.Equal(t, chunks, full.ChunkEmbeddings, "a full read never takes the vector-free entry")
			require.Equal(t, "t", full.Properties["title"])

			b.invalidateCachesAfterRestore()
			mustReadNode(t, b.GetQueryNode, id)
			updated := CopyNode(full)
			updated.Properties["other"] = int64(2)
			require.NoError(t, b.UpdateNode(t.Context(), NodeUpdateRequest{After: updated}))
			node := mustReadNode(t, b.GetQueryNode, id)
			require.Equal(t, int64(2), node.Properties["other"])

			// The writeback reads the node in full; build it first so the
			// query-node entry is in place when the sidecar is written.
			writeback := embeddingWriteback(t, b, id, [][]float32{{1, 2}, {3, 4}, {5, 6}}, map[string]any{"has_embedding": true, "chunk_count": 3}, time.Time{})
			b.invalidateCachesAfterRestore()
			mustReadNode(t, b.GetQueryNode, id)
			require.NoError(t, b.UpdateNodeEmbeddingSidecar(context.Background(), writeback))
			node = mustReadNode(t, b.GetQueryNode, id)
			require.Equal(t, 3, chunkCountFromMeta(node.EmbedMeta), "a sidecar write is seen")

			require.NoError(t, b.DeleteNode(t.Context(), id))
			_, err = b.GetQueryNode(t.Context(), id)
			require.ErrorIs(t, err, ErrNotFound)
		})
	}
}

// TestEngineGetQueryNodeCacheConcurrentWrites: query-node reads running
// alongside full reads and updates never serve a write's predecessor once the
// write returns: the last update is what the next query-node read returns.
func TestEngineGetQueryNodeCacheConcurrentWrites(t *testing.T) {
	b := newSidecarTestBadger(t)
	id := NodeID("test:lazy")
	lazyEmbeddingCases()[0].create(t, b, id)
	stop := make(chan struct{})
	var readers sync.WaitGroup
	for r := 0; r < 4; r++ {
		readers.Add(1)
		go func(full bool) {
			defer readers.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var err error
				if full {
					_, err = b.GetNode(t.Context(), id)
				} else {
					_, err = b.GetQueryNode(t.Context(), id)
				}
				if err != nil {
					t.Error(err)
					return
				}
			}
		}(r%2 == 0)
	}
	for v := int64(1); v <= 200; v++ {
		node, err := b.GetNode(t.Context(), id)
		require.NoError(t, err)
		node.Properties["v"] = v
		require.NoError(t, b.UpdateNode(t.Context(), NodeUpdateRequest{After: node}))
		got := mustReadNode(t, b.GetQueryNode, id)
		require.Equal(t, v, got.Properties["v"])
	}
	close(stop)
	readers.Wait()
}
