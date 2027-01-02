package cypher

import (
	"testing"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// More than 64 relationships share a value: after a restart each is counted once, also those
// that are written, and no deleted one (N152-1508).
func TestRelationshipIndexCountsRightAfterARestart(t *testing.T) {
	for _, parser := range relationshipEqualityParsers {
		for _, index := range []struct{ name, on, pattern string }{{"one property", "(r.k)", "{k: 1}"}, {"two properties", "(r.k, r.v)", "{k: 1, v: 2}"}} {
			t.Run(parser.name+", "+index.name, func(t *testing.T) {
				t.Cleanup(parser.setup())
				path := t.TempDir()
				var base *storage.BadgerEngine
				var exec *StorageExecutor
				open := func() {
					var err error
					base, err = runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(path))
					require.NoError(t, err)
					t.Cleanup(func() { _ = base.Close() })
					exec = NewStorageExecutor(storage.NewNamespacedEngine(base, "db"), QueryCachePolicy{MaxEntries: 0})
				}
				run := func(query string) [][]any {
					result, err := exec.Execute(t.Context(), query, nil)
					require.NoError(t, err)
					return result.Rows
				}
				ask := func() [][]any {
					return run("MATCH ()-[r:REL " + index.pattern + "]->() RETURN count(r), count(DISTINCT r.i), sum(r.i)")
				}
				open()
				run("CREATE INDEX rel_k FOR ()-[r:REL]-() ON " + index.on)
				run("CREATE (:A {id: 1}), (:B {id: 1})")
				run("MATCH (a:A), (b:B) UNWIND range(1, 100) AS i CREATE (a)-[:REL {k: 1, v: 2, i: i}]->(b)")
				require.NoError(t, base.Close())
				open()
				require.Equal(t, [][]any{{int64(100), int64(100), int64(5050)}}, ask())
				run("MATCH ()-[r:REL]->() WHERE r.i <= 16 SET r.note = 'x'")
				require.Equal(t, [][]any{{int64(100), int64(100), int64(5050)}}, ask())
				run("MATCH ()-[r:REL]->() WHERE r.i > 20 AND r.i <= 36 DELETE r")
				require.Equal(t, [][]any{{int64(84), int64(84), int64(4594)}}, ask())
			})
		}
	}
}
