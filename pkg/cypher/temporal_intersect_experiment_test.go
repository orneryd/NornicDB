package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestEdgeEndpointDualAxisCypher(t *testing.T) {
	db := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(db)
	run := func(q string, params map[string]any) [][]any {
		res, err := exec.Execute(t.Context(), q, params)
		require.NoError(t, err, q)
		return res.Rows
	}
	run(`CREATE (a:Origin)-[s:SUBJECT]->(b:Item),
       (c:Origin)-[t:CLOCK]->(d:Calendar),
       (x:Action)-[f:EVENT {activity:'first'}]->(y:State),
       (x)-[g:EVENT {activity:'second'}]->(y)
    CREATE [s]-[:ABOUT]->[f],
           [s]-[:ABOUT]->[g],
           [t]-[:NEXT {validFrom:1,validTo:4}]->[f],
           [t]-[:NEXT {validFrom:4,validTo:8}]->[g]`, nil)
	const query = `MATCH ()-[s:SUBJECT]->()
 MATCH ()-[t:CLOCK]->()
 MATCH [s]-[p:ABOUT*1..3]->[e]
 MATCH [t]-[q:NEXT*1..3]->[e]
 WHERE all(link IN q WHERE link.validFrom <= $at AND $at < link.validTo)
 RETURN e.activity, size(p) + size(q) AS distance ORDER BY distance`
	for i, want := range []string{"first", "second", ""} {
		rows := run(query, map[string]any{"at": []int64{3, 4, 8}[i]})
		if want == "" {
			require.Empty(t, rows)
		} else {
			require.Equal(t, [][]any{{want, int64(2)}}, rows)
		}
	}
}
