package search

import (
	"fmt"
	"math/rand"
	"path/filepath"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// BenchmarkVectorFileRows compares the vector file of a plaintext store with
// that of an encrypted one, for vectors of 1,024 numbers: one append, the final
// ranking of 100 candidates of a search, and one distance of a graph build.
func BenchmarkVectorFileRows(b *testing.B) {
	const dimensions, count = 1024, 4000
	vectors := make([][]float32, count)
	random := rand.New(rand.NewSource(1))
	for i := range vectors {
		vectors[i] = make([]float32, dimensions)
		for k := range vectors[i] {
			vectors[i][k] = float32(random.NormFloat64())
		}
		vectors[i] = normalizeVectorCopy(vectors[i])
	}
	for _, suite := range []string{"plaintext", storage.BadgerEncryptionAES256, storage.BadgerEncryptionXChaCha20Poly1305} {
		var cipher *storage.SearchCheckpointCipher
		if suite != "plaintext" {
			cipher = storage.NewSearchCheckpointCipher(encryptedCheckpointSource(b, suite, 1), "db", "vector-metadata")
		}
		open := func(b *testing.B) *VectorFileStore {
			store, err := newVectorFileStore(filepath.Join(b.TempDir(), "vectors"), dimensions, cipher)
			require.NoError(b, err)
			b.Cleanup(func() { _ = store.Close() })
			return store
		}
		b.Run(suite+"/append", func(b *testing.B) {
			store := open(b)
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if err := store.addNormalized("one", vectors[i%count], 1); err != nil {
					b.Fatal(err)
				}
			}
		})
		store := open(b)
		candidates := make([]Candidate, 100)
		for i, vec := range vectors {
			require.NoError(b, store.addNormalized(fmt.Sprint(i), vec, 1))
		}
		b.Run(suite+"/rank100", func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				for k := range candidates {
					candidates[k].ID = fmt.Sprint((i*37 + k*101) % count)
				}
				if hits, err := store.scoreCandidatesDot(b.Context(), vectors[i%count], candidates); err != nil || len(hits) != 100 {
					b.Fatal(len(hits), err)
				}
			}
		})
		b.Run(suite+"/build-distance", func(b *testing.B) {
			lease, err := store.beginReadLease()
			require.NoError(b, err)
			defer lease.Close()
			b.ReportAllocs()
			for i := 0; b.Loop(); i++ {
				if _, ok := lease.Lookup(fmt.Sprint(i % count)); !ok {
					b.Fatal("missing")
				}
			}
		})
	}
}
