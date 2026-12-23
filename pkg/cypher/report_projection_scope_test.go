package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestWhereCaseAfterNumericArm(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	_, err := e.Execute(t.Context(), "CREATE (:R {a:true,b:false,k:1})", nil)
	require.NoError(t, err)
	for _, prefix := range []string{"MATCH (n:R) WHERE ", "MATCH (n:R) WITH n WHERE "} {
		for _, predicate := range []string{"(CASE WHEN n.a THEN 1 WHEN n.b THEN 2 END) = 1", "CASE n.k WHEN 1 THEN 10 WHEN 2 THEN 20 END = 10"} {
			t.Run(prefix+predicate, func(t *testing.T) {
				got, err := e.Execute(t.Context(), prefix+predicate+" RETURN count(n) AS c", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{int64(1)}}, got.Rows)
			})
		}
	}
	_, err = e.Execute(t.Context(), "MATCH (n:R) WHERE n.k = 1 bogus RETURN n", nil)
	require.Error(t, err)
	_, err = e.Execute(t.Context(), "MATCH (n:R) WHERE n.k = 1 WHEN true RETURN n", nil)
	require.Error(t, err)
}

func TestDeleteAfterMergeAction(t *testing.T) {
	for _, action := range []string{"ON CREATE SET r.ghost = true", "ON MATCH SET r.ghost = true", "ON CREATE SET r.ghost = true ON MATCH SET r.ghost = false"} {
		t.Run(action, func(t *testing.T) {
			e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
			if action != "ON CREATE SET r.ghost = true" {
				_, err := e.Execute(t.Context(), "CREATE (:MergeDeleteRow {id: 1})", nil)
				require.NoError(t, err)
			}
			got, err := e.Execute(t.Context(), "MERGE (r:MergeDeleteRow {id: $key}) "+action+" DELETE r RETURN count(*) AS deleted", map[string]any{"key": int64(1)})
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(1)}}, got.Rows)
			count, err := e.Execute(t.Context(), "MATCH (n:MergeDeleteRow) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(0)}}, count.Rows)
		})
	}
}

func TestGuardedRangeRuntimeScope(t *testing.T) {
	e := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	empty := [][]any{{[]any{}}}
	for _, tc := range []struct {
		q    string
		rows [][]any
	}{
		{"UNWIND [0,0] AS x RETURN coalesce(1,range(1,1/x)) AS v", [][]any{{int64(1)}, {int64(1)}}},
		{"RETURN CASE WHEN false THEN range(0, null) ELSE [] END AS v", empty},
		{"MATCH (f:Missing) RETURN range(0, null) AS v", nil},
		{"MATCH (f:Missing) UNWIND range(0, null) AS v RETURN v", nil},
		{"WITH null AS x RETURN [x IN [1, 2] | range(0, x)] AS v", [][]any{{[]any{[]any{int64(0), int64(1)}, []any{int64(0), int64(1), int64(2)}}}}},
		{"WITH null AS n RETURN CASE WHEN n IS NULL THEN [] ELSE range(0, n) END AS v", empty},
		{"WITH 0 AS s RETURN CASE WHEN s = 0 THEN [] ELSE range(0, 4, s) END AS v", empty},
		{"WITH null AS n UNWIND CASE WHEN n IS NULL THEN [] ELSE range(0, n) END AS v RETURN v", nil},
		{"WITH null AS n RETURN [x IN [] | range(0, n)] AS v", empty},
	} {
		t.Run(tc.q, func(t *testing.T) {
			got, err := e.Execute(t.Context(), tc.q, nil)
			require.NoError(t, err)
			if tc.rows == nil {
				require.Empty(t, got.Rows)
			} else {
				require.Equal(t, tc.rows, got.Rows)
			}
		})
	}
	for _, q := range []string{"RETURN range(0,null)", "RETURN CASE WHEN true THEN range(1,2,0) ELSE [] END", "WITH null AS n RETURN range(0,n)"} {
		_, err := e.Execute(t.Context(), q, nil)
		require.Error(t, err, q)
	}
}
