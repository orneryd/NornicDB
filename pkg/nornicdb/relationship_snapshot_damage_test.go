package nornicdb

import (
	"bytes"
	"context"
	"encoding/gob"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// relationshipCountingEmbedder counts the texts of relationships it embeds.
type relationshipCountingEmbedder struct {
	staticTestEmbedder
	relationships atomic.Int32
}

func (e *relationshipCountingEmbedder) EmbedBatch(ctx context.Context, texts []string) ([][]float32, error) {
	for _, text := range texts {
		if strings.Contains(text, "zephyrine") {
			e.relationships.Add(1)
		}
	}
	return e.staticTestEmbedder.EmbedBatch(ctx, texts)
}

// The saved relationship vectors are derived data. Whatever is wrong with their
// file, the database opens; with relationship search on, it finds every
// relationship and saves a file that the next start uses.
func TestDatabaseOpensWithADamagedRelationshipSnapshot(t *testing.T) {
	const relationships = 3
	for _, mode := range []string{"plaintext", storage.BadgerEncryptionAES256, storage.BadgerEncryptionXChaCha20Poly1305} {
		t.Run(mode, func(t *testing.T) {
			t.Parallel()
			start := func(dir string, searching, saving bool) (*DB, *relationshipCountingEmbedder) {
				t.Helper()
				cfg := plaintextTestConfig()
				if mode != "plaintext" {
					cfg = testEncryptionConfig("search-persist-password-12345")
					cfg.Database.EncryptionSuite = mode
				}
				cfg.Memory.EmbeddingEnabled = true
				cfg.Memory.SearchRelationshipsEnabled = searching
				cfg.Memory.DecayEnabled = false
				cfg.Memory.AutoLinksEnabled = false
				cfg.Database.PersistSearchIndexes = saving
				db, err := Open(dir, cfg)
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				embedder := &relationshipCountingEmbedder{staticTestEmbedder: staticTestEmbedder{dims: cfg.Memory.EmbeddingDimensions}}
				require.True(t, db.SetEmbedder(embedder))
				svc, err := db.GetOrCreateSearchService(db.defaultDatabaseName(), nil)
				require.NoError(t, err)
				if searching {
					if len(relationshipsOf(t, db)) == 0 {
						for i := range relationships {
							_, err = db.ExecuteCypher(t.Context(), "CREATE (:Doc)-[:CITES {reason: $r}]->(:Doc)", map[string]any{"r": fmt.Sprintf("zephyrine bridge %d", i)})
							require.NoError(t, err)
						}
					}
					require.Eventually(t, func() bool { return svc.RelationshipEmbeddingCount() == relationships }, 20*time.Second, 10*time.Millisecond)
					response, err := svc.Search(t.Context(), "zephyrine", nil, &search.SearchOptions{Limit: 10, Relationships: true})
					require.NoError(t, err)
					require.Len(t, response.Results, relationships)
				}
				return db, embedder
			}
			dir := t.TempDir()
			saved := func(dir string) (string, []byte) {
				t.Helper()
				files, err := filepath.Glob(filepath.Join(dir, "search", "nornic", "g-*", "bm25.v2.relationships"))
				require.NoError(t, err)
				require.Len(t, files, 1)
				data, err := os.ReadFile(files[0])
				require.NoError(t, err)
				return files[0], data
			}
			db, embedder := start(dir, true, true)
			require.EqualValues(t, relationships, embedder.relationships.Load())
			require.NoError(t, db.Close())
			path, intact := saved(dir)
			db, embedder = start(dir, true, true)
			require.Zero(t, embedder.relationships.Load(), "an intact file is used")
			require.NoError(t, db.Close())

			other := t.TempDir() // The file of another store has another key.
			db, _ = start(other, true, true)
			require.NoError(t, db.Close())
			_, foreign := saved(other)

			changed := func(at int) []byte {
				data := bytes.Clone(intact)
				data[at] ^= 0xff
				return data
			}
			var old bytes.Buffer
			require.NoError(t, gob.NewEncoder(&old).Encode(historicalRelationshipSnapshot{Format: 2, Entries: map[string]*historicalRelationshipEntry{"r": {Source: 1, Vectors: [][]float32{{1, 0}}}}}))
			damages := map[string][]byte{
				"empty":                  {},
				"cut in its first bytes": intact[:5],
				"cut near the start":     intact[:60],
				"cut in the middle":      intact[:len(intact)/2],
				"cut by one byte":        intact[:len(intact)-1],
				"longer by one byte":     append(bytes.Clone(intact), 0),
				"first byte changed":     changed(0),
				"of no known form":       []byte("neither a snapshot nor anything else that was ever saved here"),
				"old form, cut":          old.Bytes()[:old.Len()-3],
			}
			if mode == "plaintext" {
				// Only its form is protected. A change inside one entry costs that
				// entry, or goes unnoticed, as before.
				damages["changed in the middle"] = bytes.Replace(intact, []byte("Vectors"), []byte("Vektors"), 1)
			} else {
				damages["changed in the middle"] = changed(len(intact) / 2)
				damages["changed near the start"] = changed(30)
				damages["last byte changed"] = changed(len(intact) - 1)
				damages["of another store"] = foreign
			}
			for name, damaged := range damages {
				for _, saving := range []bool{true, false} {
					for _, searching := range []bool{true, false} {
						what := fmt.Sprintf("%s, saving %t, relationship search %t", name, saving, searching)
						require.NoError(t, os.WriteFile(path, damaged, 0o600), what)
						db, embedder := start(dir, searching, saving)
						if searching {
							require.EqualValues(t, relationships, embedder.relationships.Load(), what)
						}
						require.NoError(t, db.Close(), what)
						if searching && saving {
							db, embedder = start(dir, true, true)
							require.Zero(t, embedder.relationships.Load(), "%s: the file saved anew is used", what)
							require.NoError(t, db.Close(), what)
						}
					}
				}
			}
		})
	}
}

func relationshipsOf(t *testing.T, db *DB) []*storage.Edge {
	t.Helper()
	edges, err := db.GetStorage().AllEdges(t.Context())
	require.NoError(t, err)
	return edges
}
