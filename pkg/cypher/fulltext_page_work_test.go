package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/stretchr/testify/require"
)

func TestFulltextUnrankedPageStopsAtRequestedRows(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		fixture := newSeedFixture(t,
			"UNWIND range(0,63) AS i CREATE (:PageSource {id:i,title:'page source'})",
			"CREATE FULLTEXT INDEX page_source_title FOR (n:PageSource) ON EACH [n.title]",
		)
		const query = "CALL db.index.fulltext.queryNodes('page_source_title', $term, $options) YIELD node, score RETURN node.id AS id, score"
		forEachTraversalTransactionMode(t, fixture.exec, func(t *testing.T) {
			explicit := fixture.exec.txContext != nil && fixture.exec.txContext.active
			for _, term := range []string{"*", "*:*", "title:*"} {
				fixture.engine.reads.Store(0)
				all, err := fixture.exec.Execute(t.Context(), query, map[string]interface{}{"term": term, "options": map[string]interface{}{}})
				require.NoError(t, err)
				require.Len(t, all.Rows, 64)
				// Explicit reads use BadgerTransaction directly and bypass the live
				// engine meter. Exact rows/order cover both; acquisition counts
				// are asserted only for the automatic route this probe observes.
				if !explicit {
					require.GreaterOrEqual(t, fixture.engine.reads.Load(), int64(64), "positive control observes actual acquisition")
				}
				fixture.engine.reads.Store(0)
				page, err := fixture.exec.Execute(t.Context(), query, map[string]interface{}{"term": term, "options": map[string]interface{}{"skip": int64(2), "limit": int64(5)}})
				require.NoError(t, err)
				require.Equal(t, all.Rows[2:7], page.Rows, "preserve release order and exact row/score values")
				if !explicit {
					require.LessOrEqual(t, fixture.engine.reads.Load(), int64(8), "do not read the remaining corpus after the page is fulfilled")
				}
				for _, control := range []struct {
					skip, limit int64
					want        [][]interface{}
				}{
					{0, 0, nil}, {64, 5, nil}, {62, 5, all.Rows[62:]},
				} {
					got, err := fixture.exec.Execute(t.Context(), query, map[string]interface{}{"term": term, "options": map[string]interface{}{"skip": control.skip, "limit": control.limit}})
					require.NoError(t, err)
					if len(control.want) == 0 {
						require.Empty(t, got.Rows)
					} else {
						require.Equal(t, control.want, got.Rows)
					}
				}
			}
			missing, err := fixture.exec.Execute(t.Context(), query, map[string]interface{}{"term": "missing:*", "options": map[string]interface{}{"limit": int64(5)}})
			require.NoError(t, err)
			require.Empty(t, missing.Rows)
		})
	})
}

func TestFulltextRankedProcedureUsesTrailingLimitForEntityReads(t *testing.T) {
	_, counted := fulltextMaintainedFixture(t, 400)
	probe := &fulltextHydrationProbe{fulltextCountingStore: counted}
	service := search.NewService(probe, search.DefaultVectorDimensions, nil)
	t.Cleanup(func() { require.NoError(t, service.Close()) })
	executor := NewStorageExecutor(probe, QueryCachePolicy{MaxEntries: 0})
	executor.SetSearchServiceResolver("fulltext_fixture", func(string) *search.Service { return service })
	const base = "CALL db.index.fulltext.queryNodes('source_text', 'hotel') YIELD node, score RETURN node.id AS id, score"
	all, err := executor.Execute(t.Context(), base, nil)
	require.NoError(t, err)
	require.Len(t, all.Rows, 10)
	probe.nodeReads.Store(0)
	scans := counted.scans.Load()
	page, err := executor.Execute(t.Context(), base+" LIMIT 5", nil)
	require.NoError(t, err)
	require.Equal(t, all.Rows[:5], page.Rows)
	require.Equal(t, scans, counted.scans.Load(), "a warm page must reuse the retained corpus")
	require.Equal(t, int64(5), probe.nodeReads.Load(), "trailing LIMIT must avoid hydrating skipped entities")
	for _, query := range []string{
		base + " ORDER BY score DESC",
		"CALL db.index.fulltext.queryNodes('source_text', 'hotel') YIELD node, score RETURN node.id AS score ORDER BY score DESC",
	} {
		ordered, err := executor.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		paged, err := executor.Execute(t.Context(), query+" LIMIT 5", nil)
		require.NoError(t, err)
		require.Equal(t, ordered.Rows[:5], paged.Rows, "a pushed page must preserve the return order")
	}
}
