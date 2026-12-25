package cypher

// explain_plan_delivery_test.go — unit coverage for Bolt's plan maps (#744).
// The HTTP transaction endpoint has a separate wrapper and key casing.

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// collectNeo4jPlanOperatorTypes walks a plan map tree and returns every
// operatorType.
func collectNeo4jPlanOperatorTypes(node map[string]any) []string {
	types := []string{node["operatorType"].(string)}
	if children, ok := node["children"].([]map[string]any); ok {
		for _, child := range children {
			types = append(types, collectNeo4jPlanOperatorTypes(child)...)
		}
	}
	return types
}

func TestNeo4jPlanMapExplainAndProfile(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "plan-delivery")
	exec := NewStorageExecutor(store)
	ctx := context.Background()
	_, err := exec.Execute(ctx, "CREATE (:Person {name: 'a'})", nil)
	require.NoError(t, err)

	t.Run("EXPLAIN plan map", func(t *testing.T) {
		result, err := exec.Execute(ctx, "EXPLAIN MATCH (n:Person) RETURN n.name", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"n.name"}, result.Columns)
		require.Empty(t, result.Rows, "EXPLAIN runs nothing")

		rawPlan, ok := result.Metadata["plan"]
		require.True(t, ok, "EXPLAIN attaches the plan metadata")
		plan, ok := rawPlan.(*ExecutionPlan)
		require.True(t, ok)
		require.Equal(t, ModeExplain, plan.Mode)

		planMap := Neo4jPlanMap(plan, false)
		require.Equal(t, "ProduceResults", planMap["operatorType"], "root operator")
		args, ok := planMap["args"].(map[string]interface{})
		require.True(t, ok, "root carries args")
		require.Contains(t, args, "EstimatedRows")
		require.Contains(t, collectNeo4jPlanOperatorTypes(planMap), "NodeByLabelScan", "chain reaches the node scan")
		_, hasRows := planMap["rows"]
		require.False(t, hasRows, "EXPLAIN carries no runtime counters")
		_, hasDBHits := planMap["dbHits"]
		require.False(t, hasDBHits)
	})

	t.Run("PROFILE plan map", func(t *testing.T) {
		result, err := exec.Execute(ctx, "PROFILE MATCH (n:Person) RETURN n.name", nil)
		require.NoError(t, err)
		require.Equal(t, []string{"n.name"}, result.Columns)
		require.NotEmpty(t, result.Rows, "PROFILE executes the query")

		rawPlan, ok := result.Metadata["plan"]
		require.True(t, ok)
		plan, ok := rawPlan.(*ExecutionPlan)
		require.True(t, ok)
		require.Equal(t, ModeProfile, plan.Mode)

		planMap := Neo4jPlanMap(plan, true)
		require.Equal(t, "ProduceResults", planMap["operatorType"])
		_, hasRows := planMap["rows"]
		require.True(t, hasRows, "PROFILE carries rows")
		_, hasDBHits := planMap["dbHits"]
		require.True(t, hasDBHits, "PROFILE carries dbHits")
	})

	t.Run("ordinary queries carry no plan", func(t *testing.T) {
		result, err := exec.Execute(ctx, "MATCH (n:Person) RETURN n.name", nil)
		require.NoError(t, err)
		require.Nil(t, result.Metadata["plan"], "no plan metadata on ordinary queries")
	})
}

func TestNeo4jHTTPPlanMapKeepsBoltShapeSeparate(t *testing.T) {
	plan := &ExecutionPlan{Root: &PlanOperator{
		OperatorType:   "ProduceResults",
		Description:    "n.name",
		EstimatedRows:  2,
		ActualRows:     1,
		RowsObserved:   true,
		DBHitsObserved: true,
		Children: []*PlanOperator{{
			OperatorType:  "NodeByLabelScan",
			Description:   "n:Person",
			EstimatedRows: 10,
		}},
	}, Mode: ModeProfile}

	http := Neo4jHTTPPlanMap(plan, true)
	root := http["root"].(map[string]any)
	require.Equal(t, "ProduceResults@neo4j", root["operatorType"])
	require.Equal(t, 0, root["Id"])
	require.Equal(t, float64(2), root["EstimatedRows"])
	require.Equal(t, int64(1), root["Rows"])
	require.Equal(t, int64(0), root["DbHits"])
	require.NotContains(t, root, "rows")
	require.NotContains(t, root, "args")
	child := root["children"].([]map[string]any)[0]
	require.Equal(t, 1, child["Id"])
	require.Equal(t, "n:Person", child["Details"])
	require.Empty(t, child["children"])

	bolt := Neo4jPlanMap(plan, true)
	require.Equal(t, "ProduceResults", bolt["operatorType"])
	require.Contains(t, bolt, "rows")
	require.NotContains(t, bolt, "root")
}
