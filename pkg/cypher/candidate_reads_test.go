package cypher

import (
	"context"
	"fmt"
	"strings"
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
func TestRetrieveReadsNoHitBehindTheLimit(t *testing.T) {
	const call = "CALL db.retrieve({query: 'common', limit: 1000, minRRFScore: 0, matches: false"
	fixture := newDemandFixture(t)
	for name, one := range map[string]struct {
		statement string
		limit     string
		from, to  int
		reads     int
	}{
		"rows":              {call + "}) YIELD node, score RETURN node, score", " LIMIT 5", 0, 5, 5},
		"rows, reranked":    {"CALL db.rretrieve({query: 'common', limit: 1000, minRRFScore: 0, matches: false}) YIELD node, score RETURN node, score", " LIMIT 5", 0, 5, 5},
		"a property":        {call + "}) YIELD node RETURN node.title AS title", " LIMIT 5", 0, 5, 5},
		"by score":          {call + "}) YIELD node, score RETURN node.title AS title, score ORDER BY score DESC", " LIMIT 5", 0, 5, 5},
		"behind a SKIP":     {call + "}) YIELD node, score RETURN node, score", " SKIP 3 LIMIT 5", 3, 8, 8},
		"a filter":          {call + ", where: \"node.group <> '3'\"}) YIELD node, score RETURN node, score", " LIMIT 5", 0, 5, 24},
		"by a property":     {call + "}) YIELD node RETURN node.title AS title ORDER BY title", " LIMIT 5", 0, 5, 24},
		"only a row number": {call + "}) YIELD score RETURN score", " LIMIT 5", 0, 5, 5},
	} {
		t.Run(name, func(t *testing.T) {
			// Each statement has an entry of its own in the result cache.
			limited := func(limit int) string {
				return strings.Replace(one.statement, "limit: 1000", fmt.Sprintf("limit: %d", limit+len(name)), 1)
			}
			complete, err := fixture.exec.Execute(t.Context(), limited(1000), nil)
			require.NoError(t, err)
			require.Greater(t, len(complete.Rows), one.to)
			fixture.store.asked, fixture.store.points, fixture.store.reads = 0, 0, nil
			page, err := fixture.exec.Execute(t.Context(), limited(2000)+one.limit, nil)
			require.NoError(t, err)
			require.Equal(t, complete.Rows[one.from:one.to], page.Rows)
			require.Equal(t, one.reads, fixture.store.asked+fixture.store.points, "%v", fixture.store.reads)
		})
	}
	t.Run("counted", func(t *testing.T) {
		result, err := fixture.exec.Execute(t.Context(), call+"}) YIELD node RETURN count(node) LIMIT 5", nil)
		require.NoError(t, err)
		require.Equal(t, [][]any{{int64(24)}}, result.Rows)
	})
}

// splitEmbedder splits a question at |.
type splitEmbedder struct{}

func (splitEmbedder) Embed(_ context.Context, text string) ([]float32, error) {
	return []float32{1, float32(len(text))}, nil
}
func (splitEmbedder) ChunkText(text string, _, _ int) ([]string, error) {
	return strings.Split(text, "|"), nil
}

// A question of several chunks and a graph search rank more hits than they return. The
// nodes of those that the fusion drops are not read.
func TestFusedSearchReadsTheHitsItReturns(t *testing.T) {
	for name, statement := range map[string]string{
		"chunks":            "CALL db.retrieve({query: 'common|other', limit: 5, minRRFScore: 0}) YIELD node, score RETURN node, score",
		"chunks, matches":   "CALL db.retrieve({query: 'common|other', limit: 5, minRRFScore: 0}) YIELD node, matches RETURN node, matches",
		"chunks, one field": "CALL db.retrieve({query: 'common|other', limit: 5, minRRFScore: 0}) YIELD node RETURN node.title",
		"graph":             "CALL db.retrieveGraph({query: 'common', limit: 5}) YIELD node, score RETURN node, score",
		"graph, no matches": "CALL db.retrieveGraph({query: 'common', limit: 5, matches: false}) YIELD node, score RETURN node, score",
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newDemandFixture(t)
			fixture.exec.SetEmbedder(splitEmbedder{})
			result, err := fixture.exec.Execute(t.Context(), statement, nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, 5)
			ranked := 0
			for _, read := range fixture.store.reads {
				if read == "presence" {
					ranked++
				}
			}
			require.Positive(t, ranked, "%v", fixture.store.reads)
			require.Len(t, fixture.store.reads, ranked+1, "one read of nodes: %v", fixture.store.reads)
			require.Zero(t, fixture.store.points)
		})
	}
}

// A SKIP or LIMIT that may differ the next time it is read is the projection's alone:
// the search returns every row, and the page is cut from them once.
func TestPageThatCanChangeReachesNoSearch(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, statement := range []string{
		"MATCH ()-[r:NEXT]->() SET r.reason = 'common', r.position = [1.0, 2.0]",
		"CREATE FULLTEXT INDEX links FOR ()-[r:NEXT]-() ON EACH [r.reason]",
		"CREATE VECTOR INDEX positions FOR ()-[r:NEXT]-() ON (r.position) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	require.Len(t, pagedSearchProcedures, 6)
	for name, call := range map[string]string{
		"db.retrieve":                          "CALL db.retrieve({query: 'common', limit: 100, minRRFScore: 0, matches: false}) YIELD node, score",
		"db.rretrieve":                         "CALL db.rretrieve({query: 'common', limit: 100, minRRFScore: 0, matches: false}) YIELD node, score",
		"db.index.fulltext.queryNodes":         "CALL db.index.fulltext.queryNodes('words', 'common') YIELD node, score",
		"db.index.fulltext.queryRelationships": "CALL db.index.fulltext.queryRelationships('links', 'common') YIELD relationship, score",
		"db.index.vector.queryNodes":           "CALL db.index.vector.queryNodes('vectors', 100, [1.0, 1.0]) YIELD node, score",
		"db.index.vector.queryRelationships":   "CALL db.index.vector.queryRelationships('positions', 100, [1.0, 1.0]) YIELD relationship, score",
	} {
		t.Run(name, func(t *testing.T) {
			require.True(t, pagedSearchProcedures[name])
			limit := func(page string) int {
				clauses, split := splitPipelineClausesAllowingProcedureCalls(t.Context(), "RETURN score "+page)
				require.True(t, split)
				ctx := context.WithValue(t.Context(), paramsKey, map[string]any{"n": int64(4)})
				return fixture.exec.searchProcedureTailLimit(ctx, call, clauses)
			}
			for page, want := range map[string]int{
				"LIMIT 5": 5, "SKIP 2 LIMIT 5": 7, "LIMIT 2 + 3": 5, "LIMIT $n": 4, "SKIP $n LIMIT $n * 2": 12,
				"LIMIT toInteger('5')": 5, "SKIP size('ab') LIMIT 5": 7,
				"LIMIT toInteger(rand() * 5) + 1": 0, "SKIP toInteger(rand() * 5) LIMIT 5": 0, "SKIP 1 LIMIT size(randomUUID())": 0,
			} {
				require.Equal(t, want, limit(page), page)
			}
			for range 40 {
				result, err := fixture.exec.Execute(t.Context(), call+" RETURN score SKIP toInteger(rand() * 6) LIMIT 5", nil)
				require.NoError(t, err)
				require.Len(t, result.Rows, 5)
			}
		})
	}
}

// The page behind a call is not the page of a call inside that statement.
func TestPageBehindACallIsNotThatOfACallInsideIt(t *testing.T) {
	fixture := newDemandFixture(t)
	outside := map[string]string{
		"fulltext": "CALL db.index.fulltext.queryNodes('words', 'common') YIELD node, score RETURN %s LIMIT 5",
		"vector":   "CALL db.index.vector.queryNodes('vectors', 12, [1.0, 1.0]) YIELD node, score RETURN %s LIMIT 5",
		"retrieve": "CALL db.retrieve({query: 'common', limit: 24, minRRFScore: 0, matches: false}) YIELD node, score RETURN %s LIMIT 5",
	}
	for name, call := range map[string]string{
		"fulltext": "CALL db.index.fulltext.queryNodes('words', 'common') YIELD node AS other",
		"vector":   "CALL db.index.vector.queryNodes('vectors', 24, [1.0, 1.0]) YIELD node AS other",
		"retrieve": "CALL db.retrieve({query: 'common', limit: 24, minRRFScore: 0, matches: false}) YIELD node AS other",
	} {
		hits := map[string]int{"fulltext": 24, "vector": 12, "retrieve": 24}[name]
		for form, inside := range map[string]string{
			"COUNT":   fmt.Sprintf("COUNT { %s RETURN other } = %d", call, hits),
			"EXISTS":  fmt.Sprintf("EXISTS { %s WITH other SKIP %d RETURN other }", call, hits-1),
			"COLLECT": fmt.Sprintf("size(COLLECT { %s RETURN other.title }) = %d", call, hits),
		} {
			statements := map[string]string{
				"argument":  "CALL db.index.fulltext.queryNodes('words', 'common', {limit: CASE WHEN " + inside + " THEN 24 ELSE 1 END}) YIELD node, score RETURN true LIMIT 5",
				"predicate": "CALL db.retrieve({query: 'common', limit: 24, minRRFScore: 0, matches: false, where: \"" + inside + "\"}) YIELD node, score RETURN true LIMIT 5",
			}
			for outer, statement := range outside {
				statements["projection of "+outer] = fmt.Sprintf(statement, inside)
			}
			for place, statement := range statements {
				t.Run(name+" in "+form+" in a "+place, func(t *testing.T) {
					result, err := fixture.exec.Execute(t.Context(), statement, nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{true}, {true}, {true}, {true}, {true}}, result.Rows)
				})
			}
		}
	}
}

// A hit whose node is gone, of which the index has not heard, makes room for the next one
// in the very search that meets it.
func TestPageThatLosesAHitIsFilled(t *testing.T) {
	retrieve := "CALL db.retrieve({query: 'common', limit: %d, minRRFScore: 0, matches: false}) YIELD node, score RETURN "
	for name, call := range map[string]string{
		"a property":        retrieve + "node.id",
		"whole nodes":       retrieve + "node",
		"scores":            retrieve + "id(node)",
		"hybrid":            "CALL db.retrieve({query: 'common', embedding: [1.0, 5.0], limit: %d, minRRFScore: 0, matches: false}) YIELD node, score RETURN node.id",
		"filter":            "CALL db.retrieve({query: 'common', limit: %d, minRRFScore: 0, matches: false, filters: {group: ['0', '1', '2']}}) YIELD node, score RETURN node.id",
		"graph":             "CALL db.retrieveGraph({query: 'common', limit: %d, matches: false}) YIELD node, score RETURN node.id",
		"vector procedure":  "CALL db.index.vector.queryNodes('vectors', %d, [1.0, 5.0]) YIELD node, score RETURN node.id",
		"vector shortcut":   "MATCH (n:Article) RETURN n.id ORDER BY vector.similarity.cosine(n.embedding, [1.0, 5.0]) DESC LIMIT %d",
		"fulltext":          "CALL db.index.fulltext.queryNodes('words', 'common', {limit: %d}) YIELD node, score RETURN node.id",
		"relationships":     "CALL db.index.vector.queryRelationships('positions', %d, [1.0, 5.0]) YIELD relationship, score RETURN relationship.id",
		"a page of vectors": "CALL db.index.vector.queryNodes('vectors', %d, [1.0, 5.0]) YIELD node, score RETURN node.id LIMIT 20",
	} {
		t.Run(name, func(t *testing.T) {
			fixture := newDemandFixture(t)
			fixture.exec.search().SetSearchResultCachePolicy(0, 0)
			for _, statement := range []string{
				"MATCH ()-[r:NEXT]->(n) SET r.id = 'r' + n.id, r.position = n.embedding",
				"CREATE VECTOR INDEX positions FOR ()-[r:NEXT]-() ON (r.position) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
			} {
				_, err := fixture.exec.Execute(t.Context(), statement, nil)
				require.NoError(t, err)
			}
			run := func(limit int) (found []string) {
				result, err := fixture.exec.Execute(t.Context(), fmt.Sprintf(call, limit), nil)
				require.NoError(t, err)
				for _, row := range result.Rows {
					id := fmt.Sprint(row[0])
					if node, whole := row[0].(*storage.Node); whole {
						id = string(node.ID)
					}
					found = append(found, id[len(id)-2:]) // the number of the node
				}
				return found
			}
			before := run(6)
			require.Len(t, before, 6)
			for _, gone := range before[:3] {
				if name == "relationships" {
					require.NoError(t, fixture.store.DeleteEdge(t.Context(), storage.EdgeID("e"+gone)))
				} else {
					require.NoError(t, fixture.store.DeleteNode(t.Context(), storage.NodeID("n"+gone)))
				}
			}
			page := run(2)
			// By then the index knows, and the ranks are what they are without the three.
			require.Equal(t, run(6)[:2], page)
			require.NotContains(t, before[:3], page[0])
			require.NotContains(t, before[:3], page[1])
		})
	}
}
