package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-301: each materialized row belongs to its caller, even when UNWIND
// repeats the same binding or the relationship came from the adjacency cache.
func TestMaterializedPropertyRowsOwnReturnedValues(t *testing.T) {
	for _, decay := range []bool{false, true} {
		for _, tc := range []struct{ kind, pattern, title string }{
			{"node", "(e:Doc {title:'a'})", "a"},
			{"relationship", "(:Doc {title:'a'})-[e:LINK]->()", "link"},
		} {
			t.Run(fmt.Sprintf("decay=%v/%s", decay, tc.kind), func(t *testing.T) {
				exec, be := newPublicConsumerViewExecutor(t, 1)
				be.SetDecayEnabled(decay)
				match := "MATCH " + tc.pattern
				_, err := exec.Execute(t.Context(), match+" SET e.tags=['original']", nil)
				require.NoError(t, err)
				const projection = " RETURN e, e.tags, properties(e)"
				result, err := exec.Execute(t.Context(), match+" UNWIND [1,2,3] AS i"+projection, nil)
				require.NoError(t, err)
				require.Len(t, result.Rows, 3)
				properties := func(row []any) map[string]any {
					if tc.kind == "node" {
						return row[0].(*storage.Node).Properties
					}
					return row[0].(*storage.Edge).Properties
				}
				first := result.Rows[0]
				properties(first)["title"] = "changed"
				properties(first)["tags"].([]string)[0] = "changed"
				first[2].(map[string]any)["title"] = "changed"
				for _, list := range []any{first[1], first[2].(map[string]any)["tags"]} {
					switch tags := list.(type) {
					case []any:
						tags[0] = "changed"
					case []string:
						tags[0] = "changed"
					default:
						t.Fatalf("unexpected list type %T", list)
					}
				}
				again, err := exec.Execute(t.Context(), match+projection, nil)
				require.NoError(t, err)
				require.Len(t, again.Rows, 1)
				for _, row := range [][]any{result.Rows[1], result.Rows[2], again.Rows[0]} {
					for _, props := range []map[string]any{properties(row), row[2].(map[string]any)} {
						require.Equal(t, tc.title, props["title"])
						require.ElementsMatch(t, []string{"original"}, props["tags"])
					}
					require.ElementsMatch(t, []string{"original"}, row[1])
				}
			})
		}
	}
}

func TestMaterializedPropertyRowsOnCacheHit(t *testing.T) {
	exec := nor307PublicExecutor(t)
	const query = "MATCH (n:Nor307Ownership) UNWIND [1,2] AS i RETURN properties(n) AS props, n AS node"
	_, err := exec.Execute(t.Context(), query, nil)
	require.NoError(t, err)
	before, _, _, _, _ := exec.cache.Stats()
	result, err := exec.Execute(t.Context(), query, nil)
	require.NoError(t, err)
	after, _, _, _, _ := exec.cache.Stats()
	require.Greater(t, after, before)
	require.Len(t, result.Rows, 2)
	result.Rows[0][0].(map[string]any)["name"] = "changed"
	result.Rows[0][1].(*storage.Node).Properties["name"] = "changed"
	require.Equal(t, "alpha", result.Rows[1][0].(map[string]any)["name"])
	require.Equal(t, "alpha", result.Rows[1][1].(*storage.Node).Properties["name"])
}
