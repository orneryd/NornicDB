package cypher

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationSourceSetKeepsKindsAndImmutableInput(t *testing.T) {
	input := []pipelineEntitySource{{id: "same", latest: true}, {id: "same", isEdge: true, latest: true}}
	var set pipelineEntitySourceSet
	set.mergeUnique(input)
	for i := 0; i < 32; i++ {
		set.add(pipelineEntitySource{id: fmt.Sprint(i), latest: true})
	}
	set.add(pipelineEntitySource{id: "same"})
	set.add(pipelineEntitySource{id: "same", latest: true})
	require.Len(t, set.list, 34)
	require.NotNil(t, set.positions)
	require.False(t, set.list[0].latest, "a snapshot observation dominates later observations")
	require.True(t, set.list[1].latest, "a relationship with the same ID is a different source")
	require.True(t, input[0].latest, "merging must not mutate an inherited immutable list")
}

func TestMutationSourceAggregationRespectsTransactionMemoryLimit(t *testing.T) {
	resetTransactionMemory(t)
	executor := newTransactionMemoryExecutor(t)
	ctx := context.Background()
	_, err := executor.Execute(ctx, "UNWIND range(1,128) AS i CREATE (:SourceBudget {x:i})", nil)
	require.NoError(t, err)
	_, err = executor.Execute(ctx, "CREATE (:SourceBudgetTarget {copy:-1})", nil)
	require.NoError(t, err)
	query := "MATCH (n:SourceBudget), (m:SourceBudgetTarget) WITH m, sum(n.x) AS total SET m.copy=total RETURN m.copy"
	result, err := executor.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(8256)}}, result.Rows)
	_, err = executor.Execute(ctx, "MATCH (m:SourceBudgetTarget) SET m.copy=-1", nil)
	require.NoError(t, err)
	ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 4 << 10})
	_, err = executor.Execute(ctx, query, nil)
	requireMemoryError(t, err, transactionMemoryLimitCode, transactionMemoryMaxSetting)
	requirePoolsEmpty(t, "nornic")
	ConfigureTransactionMemory(0, TransactionMemoryLimits{})
	result, err = executor.Execute(ctx, "MATCH (m:SourceBudgetTarget) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(-1)}}, result.Rows, "a refused aggregate must not publish its SET")
}

func TestMutationSourceAggregatePromotionRetainsBothPartitions(t *testing.T) {
	group := &pipelineAggregateGroup{first: pipelineRow{"ordinal": int64(9)}, projections: make([]pipelineAggregateProjection, 1)}
	partial := &pipelineAggregateGroup{first: pipelineRow{"ordinal": int64(0)}, projections: make([]pipelineAggregateProjection, 1)}
	pipelineMergeAggregateSources(group, 0, 1, []pipelineEntitySource{{id: "left"}, {id: "common", latest: true}})
	pipelineMergeAggregateSources(partial, 0, 1, []pipelineEntitySource{{id: "right"}, {id: "common"}})
	right := pipelineAggregateSourceSets(partial)[0].list
	pipelineMergeAggregateProvenance(group, partial, true)
	require.Equal(t, int64(0), group.first["ordinal"])
	sets := pipelineAggregateSourceSets(group)
	require.Len(t, sets, 1)
	require.Len(t, sets[0].list, 3)
	require.Equal(t, "left", sets[0].list[0].id)
	require.Equal(t, "right", sets[0].list[2].id)
	require.False(t, sets[0].list[1].latest)
	require.Len(t, right, 2, "the consumed partition's source list remains immutable")
}

func TestMutationSourceParallelAggregationRetainsEveryObservation(t *testing.T) {
	executor, _ := newTestExecutor(t)
	patterns := []struct {
		variable string
		nodes    []*storage.Node
	}{
		{variable: "n"}, {variable: "m", nodes: []*storage.Node{{ID: "m", Properties: map[string]any{"key": int64(1)}}}},
	}
	for i := 0; i < 32; i++ {
		patterns[0].nodes = append(patterns[0].nodes, &storage.Node{ID: storage.NodeID(fmt.Sprint(i)), Properties: map[string]any{"x": int64(i)}})
	}
	ctx := withPipelineMutationSources(t.Context())
	for _, workers := range []int{1, 2, 4} {
		groups, handled, err := executor.tryCartesianAggregatePartitions(ctx, patterns, returnProjectionPlanFor(ctx, "RETURN m.key AS key, sum(n.x) AS total"), workers)
		require.NoError(t, err)
		require.True(t, handled)
		require.Len(t, groups, 1)
		sets := pipelineAggregateSourceSets(groups[0])
		require.Len(t, sets, 2)
		require.Len(t, sets[0].list, 1)
		require.Len(t, sets[1].list, 32)
	}
}

func TestMutationSourceAggregateAdoptsUnownedBuilder(t *testing.T) {
	for _, earlier := range []bool{false, true} {
		t.Run(fmt.Sprint(earlier), func(t *testing.T) {
			group := &pipelineAggregateGroup{first: pipelineRow{"ordinal": int64(9)}, projections: make([]pipelineAggregateProjection, 1)}
			partial := &pipelineAggregateGroup{first: pipelineRow{"ordinal": int64(0)}, projections: make([]pipelineAggregateProjection, 1)}
			pipelineMergeAggregateSources(partial, 0, 1, []pipelineEntitySource{{id: "source"}})
			prior := &pipelineAggregateSourceSets(partial)[0].list[0]
			require.Zero(t, pipelineMergeAggregateProvenance(group, partial, earlier), "transferring ownership allocates and charges no new source metadata")
			require.Same(t, prior, &pipelineAggregateSourceSets(group)[0].list[0])
		})
	}
}

func TestMutationSourceExpressionIgnoresUnboundNames(t *testing.T) {
	sources := &pipelineRowSources{bindings: map[string][]pipelineEntitySource{
		"retired": {{id: "old-source"}},
	}}
	require.Empty(t, pipelineExpressionEntitySources("retired.x", pipelineRow{}, sources, nil))
}
