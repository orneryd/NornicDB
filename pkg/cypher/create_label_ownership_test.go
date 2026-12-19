package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestTemplateLabelSetIsRowLocal(t *testing.T) {
	withParserTypes(t, func(t *testing.T) {
		for _, ending := range []string{"RETURN n.id, labels(n) ORDER BY n.id", "WITH n WHERE n.id > 0 RETURN count(*)", "RETURN count(*)", ""} {
			t.Run(ending, func(t *testing.T) {
				engine, _ := setupDecayEngine(t, false)
				exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "nornic"))
				ctx := t.Context()
				const query = "UNWIND [{id:1,k:'A'},{id:2,k:'B'}] AS row CREATE (n:\x60x:y\x60 {id: row.id}) SET n:$(row.k) WITH n SET n.seen = 1 "
				result, err := exec.Execute(ctx, query+ending, nil)
				require.NoError(t, err)
				check := func(rows [][]any) {
					require.Len(t, rows, 2)
					for i, label := range []string{"A", "B"} {
						require.EqualValues(t, i+1, rows[i][0])
						require.ElementsMatch(t, []string{"x:y", label}, rows[i][1])
					}
				}
				if ending == "RETURN n.id, labels(n) ORDER BY n.id" {
					check(result.Rows)
				}
				stored, err := exec.Execute(ctx, "MATCH (n:\x60x:y\x60) WHERE n.seen = 1 RETURN n.id, labels(n) ORDER BY n.id", nil)
				require.NoError(t, err)
				check(stored.Rows)
			})
		}
	})
}

func TestDecayRowsOwnLabelsAndNestedLists(t *testing.T) {
	engine, _ := setupDecayEngine(t, true)
	exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "nornic"))
	for _, query := range []string{
		"CREATE (n:Independent {l:['a']}) WITH n UNWIND [1,2] AS i RETURN n, i",
		"MATCH (n:Independent) UNWIND [1,2] AS i RETURN n, i, rand()",
	} {
		result, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 2)
		first := result.Rows[0][0].(*storage.Node)
		second := result.Rows[1][0].(*storage.Node)
		first.Labels[0] = "Changed"
		mutateReturnedList(t, first.Properties["l"])
		require.Equal(t, []string{"Independent"}, second.Labels)
		require.ElementsMatch(t, []string{"a"}, second.Properties["l"])
	}
}

func TestDecayRowCannotRewriteCachedTemplate(t *testing.T) {
	const query = "CREATE (n:StableLabel {k: 1}) RETURN n"
	for range 2 {
		engine, _ := setupDecayEngine(t, true)
		exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "nornic"))
		result, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 1)
		n := result.Rows[0][0].(*storage.Node)
		require.Equal(t, []string{"StableLabel"}, n.Labels)
		n.Labels[0] = "Changed"
	}
}

func TestDecayRowsOwnRelationshipProperties(t *testing.T) {
	engine, _ := setupDecayEngine(t, true)
	exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "nornic"))
	_, err := exec.Execute(t.Context(), "CREATE ()-[:R {l:['a']}]->()", nil)
	require.NoError(t, err)
	result, err := exec.Execute(t.Context(), "MATCH ()-[n:R]->() UNWIND [1,2] AS i SET n.s = 1 RETURN n, i", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 2)
	first := result.Rows[0][0].(*storage.Edge)
	second := result.Rows[1][0].(*storage.Edge)
	mutateReturnedList(t, first.Properties["l"])
	require.ElementsMatch(t, []string{"a"}, second.Properties["l"])
}

func mutateReturnedList(t *testing.T, list any) {
	t.Helper()
	switch v := list.(type) {
	case []any:
		v[0] = "changed"
	case []string:
		v[0] = "changed"
	default:
		t.Fatalf("unexpected list type %T", v)
	}
}

func TestTemplateLabelsDoNotShareAppendStorage(t *testing.T) {
	exec := &StorageExecutor{}
	tpl := exec.pipelineCreateTemplateFor(t.Context(), "CREATE (n:\x60x:y\x60 {id: 1})")
	require.True(t, tpl.usable)
	plan := acquireCreatePlan()
	defer plan.release()
	nodes, edges := plan.bindings()
	for range 2 {
		_, planned, err := tpl.plan(t.Context(), exec, pipelineRow{}, nodes, edges, plan)
		require.NoError(t, err)
		require.True(t, planned)
	}
	require.Len(t, plan.nodes, 2)
	first, second := plan.nodes[0], plan.nodes[1]
	done := make(chan struct{})
	go func() {
		defer close(done)
		first.Labels = append(first.Labels, "Draft")
	}()
	second.Labels = append(second.Labels, "Final")
	<-done
	require.Equal(t, []string{"x:y", "Draft"}, first.Labels)
	require.Equal(t, []string{"x:y", "Final"}, second.Labels)
}
