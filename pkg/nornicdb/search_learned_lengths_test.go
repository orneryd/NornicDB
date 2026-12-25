package nornicdb

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
	"github.com/vmihailenco/msgpack/v5"
)

// dropRowLengths leaves the saved vector file as a version writes it that kept no
// lengths.
func dropRowLengths(t *testing.T, meta string) {
	t.Helper()
	data, err := os.ReadFile(meta)
	require.NoError(t, err)
	var fields map[string]msgpack.RawMessage
	require.NoError(t, msgpack.Unmarshal(data, &fields))
	require.Contains(t, fields, "row_lengths")
	delete(fields, "row_lengths")
	data, err = msgpack.Marshal(fields)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(meta, data, 0o644))
}

// The first search over a vector file of an earlier version learns the lengths of
// the vectors from their nodes. An orderly stop, or the delay of an index save,
// saves them although nothing was written, and after the next start the same search
// reads no node.
func TestLearnedVectorLengthsAreSavedWithoutAWrite(t *testing.T) {
	const count = 60
	for _, how := range []string{"orderly stop", "delayed save"} {
		t.Run(how, func(t *testing.T) {
			if how == "delayed save" {
				t.Setenv("NORNICDB_SEARCH_INDEX_PERSIST_DELAY_SEC", "1")
			}
			dataDir := t.TempDir()
			start := func(dir string) (*DB, *search.Service) {
				db, err := Open(dir, shutdownRefreshConfig(dir))
				require.NoError(t, err)
				t.Cleanup(func() { _ = db.Close() })
				svc, err := db.EnsureSearchIndexes(t.Context(), db.defaultDatabaseName(), nil, SearchIndexBuildWait)
				require.NoError(t, err)
				waitDBWorkIdle(t, db)
				require.Equal(t, count, svc.EmbeddingCount())
				return db, svc
			}
			// searched returns the hits and how many nodes the search read.
			searched := func(svc *search.Service) ([]search.VectorQueryHit, int64) {
				observer := &fixtureowner.QueryReadObserver{}
				hits, err := svc.VectorQueryNodesWithOptions(queryprofile.WithObserver(t.Context(), observer), []float32{1, 0, 0},
					search.VectorQuerySpec{Similarity: "dot", Limit: count, Exact: true}, nil)
				require.NoError(t, err)
				require.Len(t, hits, count)
				nodes, _, _ := observer.Reads(queryprofile.KindNodeByIDSeek, "")
				return hits, nodes
			}

			db, err := Open(dataDir, shutdownRefreshConfig(dataDir))
			require.NoError(t, err)
			for i := range count {
				_, err := db.storage.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%02d", i)), Labels: []string{"Doc"},
					Properties: map[string]any{"content": fmt.Sprintf("word%d", i)}, ChunkEmbeddings: [][]float32{{0.6, 0.8, 0}}})
				require.NoError(t, err)
			}
			require.NoError(t, db.Close())
			db, svc := start(dataDir) // builds the index and saves it
			want, _ := searched(svc)
			require.NoError(t, db.Close())
			var metas []string
			require.NoError(t, filepath.WalkDir(dataDir, func(path string, entry os.DirEntry, err error) error {
				if err == nil && entry.Name() == "vectors.meta" {
					metas = append(metas, path)
				}
				return err
			}))
			require.Len(t, metas, 1)
			dropRowLengths(t, metas[0])
			before, err := os.ReadFile(metas[0])
			require.NoError(t, err)

			db, svc = start(dataDir)
			got, read := searched(svc)
			require.Equal(t, want, got)
			require.Equal(t, int64(count), read, "the file was not used as it was saved")
			if how == "delayed save" {
				require.Eventually(t, func() bool {
					now, err := os.ReadFile(metas[0])
					return err == nil && len(now) > len(before)
				}, 30*time.Second, 20*time.Millisecond)
				crashed := t.TempDir() // as after a kill, without a stop
				require.NoError(t, os.CopyFS(crashed, os.DirFS(filepath.Dir(metas[0]))))
				require.NoError(t, db.Close())
				require.NoError(t, os.RemoveAll(filepath.Dir(metas[0])))
				require.NoError(t, os.CopyFS(filepath.Dir(metas[0]), os.DirFS(crashed)))
			} else {
				require.NoError(t, db.Close())
			}

			_, svc = start(dataDir)
			got, read = searched(svc)
			require.Equal(t, want, got)
			require.Zero(t, read)
			// All scores are equal: a limit cuts by ID, after a start as before.
			best, err := svc.VectorQueryNodes(t.Context(), []float32{1, 0, 0}, search.VectorQuerySpec{Similarity: "dot", Limit: 25, Exact: true})
			require.NoError(t, err)
			require.Equal(t, want[:25], best)
			for i, hit := range best {
				require.Equal(t, fmt.Sprintf("n%02d", i), hit.ID[len(hit.ID)-3:])
			}
		})
	}
}
