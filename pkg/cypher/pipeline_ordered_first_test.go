package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestOrderedFirstProjectionPreservesStableGroupAndValueSelection(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec, _ := newUnitExecutor(t)
		for _, order := range []string{"row.position, row.id", "row.position DESC, row.id"} {
			params := map[string]interface{}{"rows": []interface{}{
				map[string]interface{}{"group": "middle", "position": 3, "id": "a", "value": "later"},
				map[string]interface{}{"group": "first", "position": 1, "id": "b"},
				map[string]interface{}{"group": "first", "position": 4, "id": "a", "value": "stable-first"},
				map[string]interface{}{"group": "first", "position": 4, "id": "a", "value": "stable-second"},
				map[string]interface{}{"group": "middle", "position": 2, "id": "b", "value": "earlier"},
				map[string]interface{}{"group": "all-null", "position": 5, "id": "a"},
				map[string]interface{}{"group": "null-key", "id": "c", "value": "nil sort key"},
			}}
			prefix := "UNWIND $rows AS row WITH row, row.group AS g WITH g, row ORDER BY " + order
			suffix := " WITH g, collect(row.value)[0] AS value RETURN g, value"
			clauses, ok := pipelineClausesFor(t.Context(), prefix+suffix)
			require.True(t, ok)
			_, optimized := compileOrderedFirstProjection(t.Context(), clauses[2], clauses[3])
			require.True(t, optimized, "the grouped first-value shape must be admitted")
			actual, err := exec.Execute(t.Context(), prefix+suffix, params)
			require.NoError(t, err)
			control, err := exec.Execute(t.Context(), prefix+" SKIP 0"+suffix, params)
			require.NoError(t, err)
			require.Equal(t, control.Columns, actual.Columns)
			require.Equal(t, control.Rows, actual.Rows)
			require.Len(t, actual.Rows, 4)
			for _, row := range actual.Rows {
				if row[0] == "first" {
					require.Equal(t, "stable-first", row[1])
				}
			}
			empty, err := exec.Execute(t.Context(), prefix+suffix, map[string]interface{}{"rows": []interface{}{}})
			require.NoError(t, err)
			require.Empty(t, empty.Rows)
			require.Equal(t, []string{"g", "value"}, empty.Columns)
		}
	})
}
