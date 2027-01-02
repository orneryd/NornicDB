package cypher

import (
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A word search answers the same with and without indexes on the properties that the statement uses, in
// whichever way an index was made. Values of every kind are among them.
func TestSearchTakesValuesFromIndexes(t *testing.T) {
	const count = 3000
	for name, declare := range map[string][]string{
		"indexes":              {"CREATE INDEX a_key FOR (n:Article) ON (n.key)", "CREATE INDEX a_group FOR (n:Article) ON (n.group)"},
		"a rule and an index":  {"CREATE CONSTRAINT a_key FOR (n:Article) REQUIRE n.key IS UNIQUE", "CREATE INDEX a_group FOR (n:Article) ON (n.group)"},
		"an index made a rule": {"CREATE INDEX a_key FOR (n:Article) ON (n.key)", "DROP INDEX a_key", "CREATE CONSTRAINT a_key FOR (n:Article) REQUIRE n.key IS UNIQUE", "CREATE INDEX a_group FOR (n:Article) ON (n.group)"},
	} {
		for _, fractions := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/fractions %v", name, fractions), func(t *testing.T) {
				// The body cache holds fewer nodes than there are hits: kept bodies would answer first.
				badger, err := fixtureowner.TrackResult[*storage.MemoryEngine](t, storage.ErrStorageClosed)(storage.NewMemoryEngineWithOptions(storage.BadgerOptions{NodeCacheMaxEntries: 100}))
				require.NoError(t, err)
				engine := storage.NewNamespacedEngine(fixtureowner.Own(t, badger), "test")
				words, asked := "", 0 // a word of its own for each question: no result is kept for it
				for word := range 16 {
					words += fmt.Sprintf("common%d ", word)
				}
				nodes := make([]*storage.Node, count)
				for index := range nodes {
					properties := map[string]any{"key": int64(index), "group": fmt.Sprintf("group %d", index/10), "text": words}
					if fractions && index%2 == 0 {
						properties["key"] = float64(index)
					}
					if index%100 == 7 {
						properties["group"] = []any{"a", "list"}
					}
					if index%100 == 9 {
						delete(properties, "group")
					}
					nodes[index] = &storage.Node{ID: storage.NodeID(fmt.Sprintf("n%05d", index)), Labels: []string{"Article"}, Properties: properties}
				}
				require.NoError(t, engine.BulkCreateNodes(t.Context(), nodes))
				service := search.NewService(engine, 2, nil)
				t.Cleanup(func() { require.NoError(t, service.Close()) })
				service.SetFulltextProperties([]string{"text"})
				require.NoError(t, service.BuildIndexes(t.Context()))
				exec := NewStorageExecutor(engine, QueryCachePolicy{})
				exec.SetSearchService(service)
				_, err = exec.Execute(t.Context(), "CREATE FULLTEXT INDEX words FOR (n:Article) ON EACH [n.text]", nil)
				require.NoError(t, err)

				var walks int
				answers := func() (results [][][]any) {
					walks = 0
					for _, call := range []string{
						"CALL db.retrieve({query: 'common%d', limit: 100000, minRRFScore: 0, matches: false}) YIELD node, score ",
						"CALL db.index.fulltext.queryNodes('words', 'common%d') YIELD node, score ",
					} {
						for _, tail := range []string{
							"RETURN node.key AS key, node.group AS group ORDER BY key",
							"RETURN node.group AS group, count(*) AS hits ORDER BY hits, group",
							"RETURN node.key AS key, node.group AS group, labels(node) AS labels ORDER BY key",
							"RETURN node.key AS key, node ORDER BY key LIMIT 3",
						} {
							ctx := storage.WithReadMemory(t.Context(), func(bytes int64) error {
								if bytes > 0 {
									walks++
								}
								return nil
							})
							result, err := exec.Execute(ctx, fmt.Sprintf(call, asked)+tail, nil)
							asked++
							require.NoError(t, err)
							results = append(results, result.Rows)
						}
					}
					return results
				}
				records := answers()
				require.Len(t, records[0], count)
				require.Zero(t, walks)
				for _, statement := range declare {
					_, err := exec.Execute(t.Context(), statement, nil)
					require.NoError(t, err)
				}
				require.Equal(t, records, answers())
				require.Equal(t, 4, walks, "two statements of each search; one that uses labels or the node reads records")
			})
		}
	}
}
