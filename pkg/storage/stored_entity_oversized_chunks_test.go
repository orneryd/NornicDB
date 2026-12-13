package storage

import (
	"hash/maphash"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestStoredEntityOversizedChunkCapture(t *testing.T) {
	for _, scenario := range []string{"carry", "memo-carry", "memo-missing", "memo-mismatch", "staged-replace", "staged-delete", "staged-corrupt", "source-changed", "different-snapshot", "full-observer", "metadata-count", "mixed-width"} {
		t.Run(scenario, func(t *testing.T) {
			const id NodeID = "test:wide"
			f := newCommitImagesFixture(t, false)
			f.base.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
			f.create(&Node{ID: id, Labels: []string{"Doc"}, Properties: map[string]any{"text": "alpha", "flag": false}})
			vectors := chunkVectors(2, 8192, 3)
			if scenario == "memo-carry" || scenario == "memo-missing" || scenario == "memo-mismatch" {
				vectors = chunkVectors(2, 2048, 3)
			}
			if scenario == "mixed-width" {
				vectors[1] = vectors[1][:64]
			}
			f.embed(id, vectors)
			if scenario != "full-observer" {
				require.NoError(t, f.base.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
					return s.ObserveCounts(func(string, int64, int64) (func(), error) { return nil, nil }), nil
				}, nil))
			}
			tx, err := f.base.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.SetNamespace("test"))
			f.update(tx, id, func(n *Node) {
				n.Properties["flag"] = true
				if scenario == "source-changed" {
					n.Properties["text"] = "beta"
				}
			})
			require.NotZero(t, tx.operations[len(tx.operations)-1].chunkSourceReadTS)
			var cached []float32
			switch scenario {
			case "memo-carry", "memo-missing", "memo-mismatch":
				key := maphash.Bytes(chunkDecodeSeed, embeddingKey(id, 0))
				entry := tx.chunkDecodes.byKeyHash[key]
				require.NotEmpty(t, entry.vector)
				cached = entry.vector
				if scenario == "memo-missing" {
					delete(tx.chunkDecodes.byKeyHash, key)
				}
				if scenario == "memo-mismatch" {
					cached[0]++
				}
			case "metadata-count":
				key := embeddingMetaKey(id)
				var meta map[string]any
				require.NoError(t, decodeValue(tx.pendingWrites[string(key)], &meta))
				meta["chunk_count"] = int64(1)
				encoded, err := encodeValue(meta)
				require.NoError(t, err)
				tx.bufferSet(key, encoded)
			case "different-snapshot":
				tx.operations[len(tx.operations)-1].chunkSourceReadTS++
			case "staged-replace":
				replacement, err := encodeValue(vectors[1])
				require.NoError(t, err)
				tx.bufferSet(embeddingKey(id, 0), replacement)
			case "staged-corrupt":
				tx.bufferSet(embeddingKey(id, 0), []byte{0xc1})
			case "staged-delete":
				tx.bufferDelete(embeddingKey(id, 0))
			}
			var p *PreparedEntityCommit
			f.measure(func() { p, err = tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: tx.ID}) })
			if p != nil {
				defer p.Abort()
			}
			if scenario == "staged-corrupt" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Len(t, p.changes, 1)
			got := p.changes[0]
			require.Equal(t, vectors, got.BeforeNode.ChunkEmbeddings)
			if scenario == "source-changed" {
				require.Empty(t, got.AfterNode.ChunkEmbeddings)
				return
			}
			if scenario == "carry" {
				require.Zero(t, f.counts.decodes.Load(), "a carried oversized vector already read at this cut must not decode twice")
			}
			if scenario == "full-observer" || scenario == "different-snapshot" {
				require.Positive(t, f.counts.decodes.Load())
			}
			want := vectors
			switch scenario {
			case "metadata-count":
				want = vectors[:1]
			case "staged-replace":
				want = [][]float32{vectors[1], vectors[1]}
			case "staged-delete":
				want = vectors[1:]
			}
			require.Equal(t, want, got.AfterNode.ChunkEmbeddings)
			if cached != nil {
				require.Equal(t, scenario == "memo-carry", &cached[0] == &got.AfterNode.ChunkEmbeddings[0][0])
			}
			got.AfterNode.ChunkEmbeddings[0][0] = -5
			require.Equal(t, vectors, got.BeforeNode.ChunkEmbeddings)
		})
	}
}

func TestVerifiedChunkMemoPreservesFloatBits(t *testing.T) {
	const id NodeID = "test:bits"
	negZero := math.Float32frombits(1 << 31)
	nan := math.Float32frombits(0x7fc00023)
	memo := embeddingChunkDecodes{byKeyHash: map[uint64]decodedEmbeddingChunk{}}
	pinned := [][]float32{{negZero}, {nan}, nil, {}}
	entries := [][]float32{{0}, {nan}, {}, nil}
	for i, v := range entries {
		memo.byKeyHash[maphash.Bytes(chunkDecodeSeed, embeddingKey(id, i))] = decodedEmbeddingChunk{vector: v}
	}
	got := memo.detachVerifiedChunks(id, pinned)
	require.Equal(t, math.Float32bits(negZero), math.Float32bits(got[0][0]))
	require.Equal(t, math.Float32bits(nan), math.Float32bits(got[1][0]))
	require.Same(t, &entries[1][0], &got[1][0])
	require.Nil(t, got[2])
	require.NotNil(t, got[3])
	got[0][0] = 42
	require.Equal(t, math.Float32bits(negZero), math.Float32bits(pinned[0][0]))
	require.Len(t, memo.byKeyHash, 3)
}
