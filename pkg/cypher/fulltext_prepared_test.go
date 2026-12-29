package cypher

import (
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// The indexes that are declared when a database starts, and one that is created later,
// are prepared by the search service. Nobody's question reads a whole index.
func TestFulltextIndexesArePreparedWithoutAQuestion(t *testing.T) {
	_, store := fulltextMaintainedFixture(t, 160)
	ctx := t.Context()
	service := search.NewService(store, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	exec := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	exec.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
	require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "link", StartNode: "n000000", EndNode: "n000040", Type: "LINK", Properties: map[string]any{"text": "hotel"}}))
	store.take()
	require.NoError(t, PrepareFulltextIndexes(ctx, service))
	scans, _ := store.take()
	require.Equal(t, 1, int(scans))
	ask := func(query string, rows int) {
		t.Helper()
		store.take()
		result, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, rows)
		scans, _ := store.take()
		require.Zero(t, scans, query)
	}
	ask("CALL db.index.fulltext.queryNodes('source_text','hotel') YIELD node RETURN node.id", 4)
	for _, statement := range []string{
		"CREATE FULLTEXT INDEX links FOR ()-[r:LINK]-() ON EACH [r.text]",
		"CREATE FULLTEXT INDEX titles FOR (n:Unrelated) ON EACH [n.title]",
		"CALL db.index.fulltext.createNodeIndex('bodies', ['Unrelated'], ['text'])",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool { return len(service.FulltextRetention()) == 4 }, 10*time.Second, time.Millisecond)
	ask("CALL db.index.fulltext.queryRelationships('links','hotel') YIELD relationship RETURN type(relationship)", 1)
	ask("CALL db.index.fulltext.queryNodes('titles','correspondence') YIELD node RETURN node.id", 120)
	ask("CALL db.index.fulltext.queryNodes('bodies','routine') YIELD node RETURN node.id", 120)
	_, err := exec.Execute(ctx, "DROP INDEX titles", nil)
	require.NoError(t, err)
	_, err = exec.Execute(ctx, "DROP INDEX links", nil)
	require.NoError(t, err)
	require.Len(t, service.FulltextRetention(), 2)
	for _, status := range service.FulltextRetention() {
		require.NotEqual(t, "titles", status.Index, "the copy goes with its index")
	}
}
