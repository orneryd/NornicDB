package cypher

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A MATCH over a relationship that the row has walks it as the statement sees it now, not as
// it was when the row took it: one that is deleted is not found, and one that is changed is
// tested by its new values.
func TestMatchOverABoundRelationshipSeesWhatItIsNow(t *testing.T) {
	fixture := newDemandFixture(t)
	const (
		found = "MATCH (x {id: 'id00'})-[r:NEXT]->(y) "
		ends  = " RETURN a.id AS a, b.id AS b ORDER BY a"
	)
	none, missed, both := [][]any{}, [][]any{{nil, nil}}, [][]any{{"id00", "id01"}}
	run := func(statement string) [][]any {
		result, err := fixture.exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		return append([][]any{}, result.Rows...)
	}
	for _, tc := range []struct {
		statement string
		want      [][]any
	}{
		{found + "WITH r MATCH (a)-[r]->(b)" + ends, both},
		{found + "WITH r MATCH (a)-[r:OTHER]->(b)" + ends, none},
		{found + "DELETE r WITH r MATCH (a)-[r]->(b)" + ends, none},
		{found + "DELETE r WITH r MATCH (a)-[r]-(b)" + ends, none},
		{found + "DELETE r WITH r OPTIONAL MATCH (a)-[r]->(b)" + ends, missed},
		{found + "WITH r, [r] AS rs DELETE r WITH rs UNWIND rs AS r MATCH (a)-[r]->(b)" + ends, none},
		{found + "WITH r, [r] AS rs DELETE r WITH rs UNWIND rs AS r OPTIONAL MATCH (a)-[r]->(b)" + ends, missed},
		{"MATCH p = (x {id: 'id00'})-[r:NEXT]->(y) WITH r, p DELETE r WITH p UNWIND relationships(p) AS r MATCH (a)-[r]->(b)" + ends, none},
		{found + "WITH r, [r] AS rs SET r.title = 'new' WITH rs UNWIND rs AS r MATCH (a)-[r {title: 'new'}]->(b)" + ends, both},
		{found + "WITH r, [r] AS rs SET r.title = 'new' WITH rs UNWIND rs AS r MATCH (a)-[r {title: 'edge 01'}]->(b)" + ends, none},
	} {
		run("BEGIN")
		assert.Equal(t, tc.want, run(tc.statement), tc.statement)
		run("ROLLBACK")
	}
	// In a statement by itself.
	require.Empty(t, run(found+"DELETE r WITH r MATCH (a)-[r]->(b)"+ends))
}
