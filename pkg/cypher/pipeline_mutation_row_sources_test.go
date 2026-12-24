package cypher

import (
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A MATCH hands on one reused row for all its candidates. Each candidate must
// carry its own sources only: with those of the candidates before it, a write
// over a label takes time and memory that grow with the square of its nodes,
// and depends on nodes its row has nothing to do with (N152-1095).
func TestMatchedRowsCarryTheirOwnSourcesOnly(t *testing.T) {
	executor, _ := newTestExecutor(t)
	const nodes = 40
	_, err := executor.Execute(t.Context(), fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:T {id: i, x: 0}), (:E)", nodes), nil)
	require.NoError(t, err)
	unlimited := pipelineMatchPhysicalHint{limit: -1, earlyLimit: -1}
	streamed, paged := unlimited, unlimited
	streamed.streamScan = true
	paged.lookupPage = &pipelineLookupPage{driveVariable: "n"}
	for _, tc := range []struct {
		name, clause string
		hint         pipelineMatchPhysicalHint
		sources      int
	}{
		{"nodes", "MATCH (n:T)", unlimited, 1},
		{"nodes read as a stream", "MATCH (n:T)", streamed, 1},
		{"nodes read for a page", "MATCH (n:T)", paged, 1},
		{"two nodes", "MATCH (n:T {id: 1}), (e:E)", unlimited, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := withPipelineMutationSources(withExpressionFailureSlot(t.Context()))
			input := pipelineRowsSource([]pipelineRow{{}})
			matched, supported, err := executor.pipelineNodeMatchSourceWithHint(ctx, input, tc.clause, tc.hint)
			require.NoError(t, err)
			require.True(t, supported)
			const predicate = "coalesce(n.x, 0) = 0"
			rows := 0
			require.True(t, executor.pipelineMatchAdmissionSource(ctx, matched, tc.clause)(func(row pipelineRow) bool {
				rows++
				require.True(t, executor.evaluateRowPredicate(ctx, predicate, row))
				pipelineAttachPredicateSources(ctx, row, row, predicate)
				var all, read pipelineEntitySourceSet
				for criterion, gate := range pipelineRowSourcesOf(row).gates {
					all.mergeUnique(gate)
					if criterion == predicate {
						read.mergeUnique(gate)
					}
				}
				require.Len(t, all.list, tc.sources, "row %d", rows)
				require.Len(t, read.list, 1, "row %d", rows)
				require.Equal(t, string(row["n"].(*storage.Node).ID), read.list[0].id)
				return true
			}))
			require.Equal(t, nodes, rows)
			require.NoError(t, getExpressionFailure(ctx))
		})
	}
}

// The same through the public path: the memory a write over a label takes for
// its dependencies grows with its nodes, not with their square.
func TestWriteOverALabelStaysWithinItsMemory(t *testing.T) {
	const nodes = 1500
	for _, write := range []string{
		"MATCH (n:T) SET n.y = 1 RETURN count(n)",
		"MATCH (n:T) WITH count(n) AS c MATCH (m:M) SET m.c = c RETURN m.c",
		"MATCH (n:T) CREATE (:Out {id: n.id}) RETURN count(n)",
		"MATCH (n:T) REMOVE n.x RETURN count(n)",
	} {
		t.Run(write, func(t *testing.T) {
			resetTransactionMemory(t)
			engine := newTransactionMemoryEngine(t)
			executor := NewStorageExecutor(engine)
			for _, setup := range []string{"CREATE (:M)", fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:T {id: i, x: 0})", nodes)} {
				_, err := executor.Execute(t.Context(), setup, nil)
				require.NoError(t, err)
			}
			ConfigureTransactionMemory(0, TransactionMemoryLimits{TransactionMax: 32 << 20})
			result, err := executor.Execute(t.Context(), write, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(nodes)}}, result.Rows)
		})
	}
}

// Rows made from one aggregation share the sources of its value. A clause works
// them off for the first row only, however many rows it writes.
func TestSharedSourcesAreSubmittedOnce(t *testing.T) {
	executor := beginTransactionForStaleWriteTest(t, t.Context(), newTransactionMemoryEngine(t), "writer")
	store := executor.txContext.storageWrapper
	ctx := withPipelineMutationSources(t.Context(), store)
	finish := beginPipelineMutationSourceScope(ctx, store)
	require.NotNil(t, finish)
	shared := make([]pipelineEntitySource, 1000)
	for index := range shared {
		shared[index] = pipelineEntitySource{id: fmt.Sprint(index), required: true}
	}
	recorded := pipelineRecordedSourcesFor(ctx, store)
	for range 3 {
		row := pipelineRow{"c": int64(1000)}
		sources := &pipelineRowSources{bindings: map[string][]pipelineEntitySource{"c": shared}, gates: map[string][]pipelineEntitySource{"MATCH": shared}}
		pipelineAttachRowSources(row, sources)
		require.NoError(t, recordPipelineMutationSources(ctx, store, row, []string{"c + 1"}, writtenTargets{none: writesNewEntitiesOnly}))
		require.Len(t, recorded.keys, len(shared))
		require.Empty(t, recorded.unseenValues(ctx, sources).bindings)
	}
	require.NoError(t, finish())
}

// An aggregation over such rows merges their shared list once.
func TestSharedSourcesAreMergedOnce(t *testing.T) {
	shared := []pipelineEntitySource{{id: "a", required: true}, {id: "b", required: true}}
	group := &pipelineAggregateGroup{first: pipelineRow{}}
	require.NotZero(t, pipelineMergeAggregateGates(group, map[string][]pipelineEntitySource{"MATCH": shared}))
	set := pipelineAggregateGateSets(group)["MATCH"]
	require.True(t, set.repeats(shared))
	require.Zero(t, pipelineMergeAggregateGates(group, map[string][]pipelineEntitySource{"MATCH": shared}))
	require.False(t, set.repeats(shared[:1]), "another list of the same rows is merged")
	require.Len(t, set.list, 2)
}
