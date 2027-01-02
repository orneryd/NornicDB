package cypher

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A SKIP or LIMIT that may differ the next time it is read is the projection's alone:
// the search returns every row, and the page is cut from them once.
func TestPageThatCanChangeReachesNoSearch(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, statement := range []string{
		"MATCH ()-[r:NEXT]->() SET r.reason = 'common'",
		"CREATE FULLTEXT INDEX links FOR ()-[r:NEXT]-() ON EACH [r.reason]",
	} {
		_, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	for name, call := range map[string]string{
		"db.index.fulltext.queryNodes":         "CALL db.index.fulltext.queryNodes('words', 'common') YIELD node, score",
		"db.index.fulltext.queryRelationships": "CALL db.index.fulltext.queryRelationships('links', 'common') YIELD relationship, score",
	} {
		t.Run(name, func(t *testing.T) {
			limit := func(page string) int {
				clauses, split := splitPipelineClausesAllowingProcedureCalls(t.Context(), "RETURN score "+page)
				require.True(t, split)
				ctx := context.WithValue(t.Context(), paramsKey, map[string]any{"n": int64(4)})
				rows, _ := fixture.exec.fulltextProcedureTailLimit(ctx, call, clauses)
				return rows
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
