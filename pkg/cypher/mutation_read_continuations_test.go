package cypher

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedPredicateKeepsOriginalScalarPhase(t *testing.T) {
	for _, score := range []int64{0, 5, 15} {
		t.Run(fmt.Sprint(score), func(t *testing.T) {
			ctx := t.Context()
			tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 64 << 10})
			ctx = context.WithValue(ctx, memoryScopeKey{}, &tracker.root)
			store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
			_, err := store.CreateNode(ctx, &storage.Node{ID: "source", Labels: []string{"Counted"}, Properties: map[string]any{"score": int64(0), "unrelated": strings.Repeat("x", 512<<10)}})
			require.NoError(t, err)
			writer := NewStorageExecutor(store)
			_, err = writer.Execute(ctx, "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
			wrapper, ok := nativeTransactionView(writer.getStorage(ctx))
			require.True(t, ok)
			clauses, ok := canExecuteAsPipeline(ctx, "MATCH (n:Counted) WITH n.score AS score MERGE (t:Doc {id:'key'}) SET t.taken=1 WITH score WHERE score>10 MATCH (m:Doc {id:'m'}) SET m.copy=score")
			require.True(t, ok)
			ctx = withPipelineMutationSources(ctx, wrapper)
			ctx = withMutationStatement(ctx, clauses)
			ctx, err = writer.bindPipelineProgram(ctx, clauses, nil)
			require.NoError(t, err)
			end := wrapper.BeginMutationReads(nil)
			t.Cleanup(func() { _ = end(context.Background()) })
			run, err := writer.beginMutationDerivedRun(ctx, clauses)
			require.NoError(t, err)
			require.NotNil(t, run)
			defer run.close()
			ctx = context.WithValue(ctx, mutationDerivedRunKey{}, run)
			clauseContext := func(index int) context.Context {
				inner := withClauseReadScope(ctx, clauses[index])
				require.NotNil(t, mutationScopeOf(inner))
				inner, err = run.clauseContext(inner, clauses[index])
				require.NoError(t, err)
				return inner
			}
			matchCtx := clauseContext(0)
			node, err := wrapper.GetNode(matchCtx, "source")
			require.NoError(t, err)
			require.Equal(t, int64(0), node.Properties["score"], "pin the original value before peer publication")
			rows := []pipelineRow{{"n": node}}
			writer.pipelineAdmitMatchedRows(matchCtx, rows, clauses[0], "MATCH")
			require.Len(t, run.bindings, 1)
			projected, handled := writer.pipelineApplyWith(clauseContext(1), rows, clauses[1], nil, true)
			require.True(t, handled)
			require.Equal(t, []pipelineRow{{"score": int64(0)}}, projected)
			require.Len(t, run.scalars, 1, "actual canonical projection installs the producer")
			require.Equal(t, []string{"score"}, run.scalars[0].properties, "comparison point reads carry the exact selected demand")
			require.Less(t, run.memory.held, int64(64<<10), "the unrelated original input payload is not copied into the recipe")

			peer := NewStorageExecutor(store)
			_, err = peer.Execute(t.Context(), "MATCH (n:Counted) SET n.score=$score", map[string]any{"score": score})
			require.NoError(t, err)
			// A later own image must not flatten the earlier scalar's phase.
			require.NoError(t, wrapper.UpdateNode(ctx, storage.NodeUpdateRequest{After: &storage.Node{ID: "source", Labels: []string{"Counted"}, Properties: map[string]any{"score": int64(99)}}}))
			filtered, handled := writer.pipelineApplyWith(clauseContext(4), projected, clauses[4], nil, true)
			require.True(t, handled)
			require.Empty(t, filtered)
			require.Len(t, run.predicates, 1, "rejected rows still have an actual predicate outcome")
			require.False(t, run.predicates[0].accepted)
			err = wrapper.tx.WithMutationReadComparison(ctx, run.memory.grow, run.memory.give, func(comparison *storage.MutationReadComparison) error {
				held := run.memory.held
				require.NoError(t, writer.withMutationReadComparisonPhase(ctx, comparison, run.scalars[0].phase, func(inner context.Context, read *StorageExecutor) error {
					before := run.memory.held
					err := run.withContinuationInputs(inner, read, run.scalars[0].input, run.scalars[0].properties, func(input pipelineRow) error {
						image, ok := input["n"].(*storage.Node)
						require.True(t, ok)
						require.NotContains(t, image.Properties, "unrelated", "the actual canonical read must project, not merely reserve a small estimate")
						require.GreaterOrEqual(t, run.memory.held-before, storage.EstimateNodeReadCacheBytes(image), "decoded image remains charged throughout its consumer")
						return nil
					})
					require.Equal(t, before, run.memory.held, "temporary input and body reservations retire together")
					return err
				}))
				value, err := run.scalars[0].evaluate(ctx, run, comparison)
				require.NoError(t, err)
				require.Equal(t, score, value, "fresh committed source with original OWN phase, not later own 99")
				require.Equal(t, held, run.memory.held, "decoded comparison input charge is retired after evaluation")
				return run.predicates[0].compare(ctx, run, comparison)
			})
			if score > 10 {
				require.ErrorIs(t, err, storage.ErrConflict)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, int64(0), node.Properties["score"], "the original input image was not rewritten")
			require.NoError(t, end(ctx))
			run.close()
			require.Zero(t, tracker.statementResident.Load())
		})
	}
}

func TestMutationDerivedScalarKeepsCallerNodeLiteral(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	_, err := store.CreateNode(ctx, &storage.Node{ID: "source", Labels: []string{"Counted"}, Properties: map[string]any{"score": int64(0)}})
	require.NoError(t, err)
	writer := NewStorageExecutor(store)
	_, err = writer.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	wrapper, ok := nativeTransactionView(writer.getStorage(ctx))
	require.True(t, ok)
	clauses, ok := canExecuteAsPipeline(ctx, "WITH $node AS n WITH n.score AS score MERGE (t:Doc {id:'key'}) SET t.taken=1 WITH score WHERE score>10 MATCH (m:Doc {id:'m'}) SET m.copy=score MATCH (independent:Counted) WITH count(independent) AS total MATCH (out:Doc {id:'m'}) SET out.extra=total")
	require.True(t, ok)
	ctx = withPipelineMutationSources(ctx, wrapper)
	ctx = withMutationStatement(ctx, clauses)
	ctx, err = writer.bindPipelineProgram(ctx, clauses, nil)
	require.NoError(t, err)
	end := wrapper.BeginMutationReads(nil)
	t.Cleanup(func() { _ = end(context.Background()) })
	run, err := writer.beginMutationDerivedRun(ctx, clauses)
	require.NoError(t, err)
	require.NotNil(t, run)
	defer run.close()
	ctx = context.WithValue(ctx, mutationDerivedRunKey{}, run)
	// Deliberately supply even a native hand-out, not merely a Node-shaped
	// copy. The caller boundary still did not make a MATCH declaration.
	node, err := wrapper.GetNode(ctx, "source")
	require.NoError(t, err)
	require.NotNil(t, storage.MutationReadOf(node, nil))
	inner := withClauseReadScope(ctx, clauses[1])
	inner, err = run.clauseContext(inner, clauses[1])
	require.NoError(t, err)
	projected, handled := writer.pipelineApplyWith(inner, []pipelineRow{{"n": node}}, clauses[1], nil, true)
	require.True(t, handled)
	require.Equal(t, []pipelineRow{{"score": int64(0)}}, projected)
	require.Empty(t, run.scalars)
	require.Empty(t, run.bindings)
	inner = withClauseReadScope(ctx, clauses[4])
	inner, err = run.clauseContext(inner, clauses[4])
	require.NoError(t, err)
	filtered, handled := writer.pipelineApplyWith(inner, projected, clauses[4], nil, true)
	require.True(t, handled)
	require.Empty(t, filtered)
	require.Empty(t, run.predicates, "the actual WHERE on a caller-derived literal creates no native recipe")
	require.NoError(t, end(ctx))
}
