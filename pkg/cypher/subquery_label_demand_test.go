package cypher

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// A subquery may test a label of the node a search yields when the statement uses
// nothing else of that node: in the YIELD's WHERE, behind a WITH and in a RETURN.
func TestSubqueryTestsTheLabelOfAHit(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, call := range []string{
		demandCall,
		"CALL db.rretrieve({query: 'common', limit: 1000, minRRFScore: 0, matches: false}) ",
		"CALL db.index.fulltext.queryNodes('words', 'common') ",
	} {
		for test, want := range map[string]int64{
			"EXISTS { MATCH (m:Note) WHERE node:Article }":                             12,
			"EXISTS { MATCH (m:Note) WHERE NOT node:Article }":                         12,
			"EXISTS { MATCH (m:Note {id: 'id01'}) WHERE node:Article AND m.part > 9 }": 0,
			"EXISTS{MATCH (m:Note) WHERE node:Article|Note}":                           24,
			"COUNT { MATCH (m:Note) WHERE node:Article } = 12":                         12,
			"size(COLLECT { MATCH (m:Note) WHERE node:Article RETURN m.id }) = 12":     12,
		} {
			for _, tail := range []string{
				"YIELD node WHERE " + test + " RETURN count(node) AS hits",
				"YIELD node WITH node WHERE " + test + " RETURN count(node) AS hits",
				"YIELD node RETURN count(CASE WHEN " + test + " THEN 1 END) AS hits",
				"YIELD node WITH id(node) AS id, " + test + " AS tested WHERE tested RETURN count(id) AS hits",
			} {
				result, err := fixture.exec.Execute(t.Context(), call+tail, nil)
				require.NoError(t, err, call+tail)
				require.Equal(t, [][]any{{want}}, result.Rows, call+tail)
			}
		}
	}
}

// A yielded name that is also a word of the language is read as any other name.
func TestSearchProcedureReadsWhatAKeywordNames(t *testing.T) {
	fixture := newDemandFixture(t)
	for _, executor := range []*StorageExecutor{fixture.exec, fixture.reference} {
		executor.search().SetSearchResultCachePolicy(0, 0)
	}
	for _, name := range []string{"node", "asc", "case", "desc", "distinct", "end", "in", "is", "starts", "when", "where", "ends", "contains", "then", "else", "and", "or", "xor", "limit", "order", "skip"} {
		for _, expression := range []string{
			"EXISTS { MATCH (m:Note) WHERE %s:Article }", "COUNT { MATCH (m:Note) WHERE %s:Article }", "COLLECT { MATCH (m:Note) WHERE %s:Article RETURN m.title }",
			"EXISTS { MATCH (m:Note) WHERE %s['title'] IS NOT NULL }", "%s {.*}", "%s['title']", "%s.title", "labels(%s)", "CASE WHEN %s:Article THEN 1 ELSE 0 END", "%s:Article AND true",
		} {
			statement := demandCall + "YIELD node AS " + name + " RETURN " + fmt.Sprintf(expression, name) + " AS value"
			got, gotErr := fixture.exec.Execute(t.Context(), statement, nil)
			want, wantErr := fixture.reference.Execute(t.Context(), statement, nil)
			require.Equal(t, wantErr == nil, gotErr == nil, "%s: %v, %v", statement, gotErr, wantErr)
			if wantErr == nil {
				require.Equal(t, want.Rows, got.Rows, statement)
			}
		}
	}
}
