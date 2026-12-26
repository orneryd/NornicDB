package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A filter reads each candidate once, whatever the search does with it afterwards: in
// both branches, in wider steps, for the hits, and for the later pages of a cursor. A
// page reads only the nodes it delivers.
func TestFilterReadsEachCandidateOnce(t *testing.T) {
	const where = "coalesce(node.group, '') <> '3'" // 18 of the 24
	pages := func(t *testing.T, fixture *demandFixture, filter string, between func(page int)) (ids []any) {
		t.Helper()
		statement := "CALL db.rretrieve({query: 'common', limit: 4, n: 4, minRRFScore: 0, matches: false, " + filter + "}) YIELD page RETURN page"
		for page := 1; ; page++ {
			result, err := fixture.exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			answer := result.Rows[0][0].(map[string]any)
			for _, hit := range answer["results"].([]any) {
				ids = append(ids, hit.(map[string]any)["node"].(*storage.Node).ID)
			}
			if more, _ := answer["has_more"].(bool); !more {
				return ids
			}
			require.Less(t, page, 20)
			statement = "CALL db.rretrieve({qid: '" + answer["qid"].(string) + "', n: 4}) YIELD page RETURN page"
			if between != nil {
				between(page)
			}
		}
	}
	for name, filter := range map[string]string{"where": `where: "` + where + `"`, "filters": "filters: {group: ['0', '1', '2']}"} {
		t.Run("one answer, "+name, func(t *testing.T) {
			fixture := newDemandFixture(t)
			result, err := fixture.exec.Execute(t.Context(), "CALL db.retrieve({query: 'common', limit: 1000, minRRFScore: 0, matches: false, "+filter+"}) YIELD node RETURN count(node)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(18)}}, result.Rows)
			require.Equal(t, 24, fixture.store.asked, "%v", fixture.store.reads)
			require.Zero(t, fixture.store.points)
		})
		t.Run("a cursor, "+name, func(t *testing.T) {
			fixture := newDemandFixture(t)
			ids := pages(t, fixture, filter, nil)
			require.Len(t, ids, 18)
			require.Equal(t, 24+18, fixture.store.asked, "%v", fixture.store.reads)
			require.Zero(t, fixture.store.points)
		})
		t.Run("a cursor beside writes, "+name, func(t *testing.T) {
			fixture := newDemandFixture(t)
			ids := pages(t, fixture, filter, func(page int) {
				if page != 1 {
					return
				}
				// n23, of the group left out, is admitted now, and n22 no longer.
				for id, group := range map[storage.NodeID]string{"n23": "0", "n22": "3"} {
					node, err := fixture.store.NamespacedEngine.GetNode(t.Context(), id)
					require.NoError(t, err)
					node.Properties["group"] = group
					require.NoError(t, fixture.store.NamespacedEngine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: node}))
				}
			})
			require.Contains(t, ids, storage.NodeID("n23"))
			require.NotContains(t, ids, storage.NodeID("n22"))
			require.Len(t, ids, 18)
		})
	}
}

// A LIMIT behind db.retrieve ends the reading of hits, not the search: the rows are the
// first ones of the statement without it.
