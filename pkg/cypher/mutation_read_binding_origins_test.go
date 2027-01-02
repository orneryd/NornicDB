package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedBindingRequiresActualMatchDeclaration(t *testing.T) {
	for _, tc := range []struct {
		name, query string
		match       int
		want        int
	}{
		{"fresh_match", "MATCH (n:Source) WITH count(n) AS total MATCH (m:Doc) SET m.copy=total", 0, 1},
		{"caller_binding_matching_same_native_handout", "WITH $external AS n MATCH (n) WITH count(n) AS total MATCH (m:Doc) SET m.copy=total", 1, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: "source", Labels: []string{"Source"}})
			require.NoError(t, err)
			writer := NewStorageExecutor(store)
			_, err = writer.Execute(t.Context(), "BEGIN", nil)
			require.NoError(t, err)
			t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
			wrapper, ok := nativeTransactionView(writer.storage)
			require.True(t, ok)
			clauses, ok := canExecuteAsPipeline(t.Context(), tc.query)
			require.True(t, ok)
			ctx := withPipelineMutationSources(t.Context(), wrapper)
			ctx = withMutationStatement(ctx, clauses)
			ctx, err = writer.bindPipelineProgram(ctx, clauses, nil)
			require.NoError(t, err)
			ctx = withPipelineMutationSources(ctx, wrapper)
			end := wrapper.BeginMutationReads(nil)
			t.Cleanup(func() { _ = end(context.Background()) })
			run, err := writer.beginMutationDerivedRun(ctx, clauses)
			require.NoError(t, err)
			require.NotNil(t, run)
			defer run.close()
			ctx = context.WithValue(ctx, mutationDerivedRunKey{}, run)
			ctx = withClauseReadScope(ctx, clauses[tc.match])
			require.NotNil(t, mutationScopeOf(ctx), "exercise the real native MATCH admission branch")
			ctx, err = run.clauseContext(ctx, clauses[tc.match])
			require.NoError(t, err)
			node, err := wrapper.GetNode(ctx, "source")
			require.NoError(t, err)
			require.NotNil(t, storage.MutationReadOf(node, nil), "both cases deliberately carry a real native handout")
			rows := []pipelineRow{{"n": node}}
			writer.pipelineAdmitMatchedRows(ctx, rows, clauses[tc.match], "MATCH")
			require.NoError(t, getExpressionFailure(ctx))
			require.Len(t, run.bindings, tc.want, "only the compiled MATCH declaration can establish source origin")
			if tc.want != 0 {
				require.Equal(t, storage.NodeID("source"), run.bindings[0].node)
				require.Same(t, storage.MutationReadOf(entityOf(rows[0]["n"])), run.bindings[0].handed)
				require.NotZero(t, run.bindings[0].binding)
			}
			require.NoError(t, end(ctx))
		})
	}
}

// Bound COUNT inputs may be refreshed only from the actual MATCH occurrence,
// even when an unregistered caller value has the same physical entity ID.
func TestMutationDerivedCountInputUsesRegisteredDelivery(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "source", Labels: []string{"Source"}})
	require.NoError(t, err)
	writer := NewStorageExecutor(store)
	_, err = writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	wrapper, ok := nativeTransactionView(writer.storage)
	require.True(t, ok)
	clauses, ok := canExecuteAsPipeline(t.Context(), "MATCH (n:Source), (m:Doc) SET m.copy=COUNT { (n)-[:C]->() }")
	require.True(t, ok)
	ctx := withPipelineMutationSources(t.Context(), wrapper)
	ctx = withMutationStatement(ctx, clauses)
	ctx, err = writer.bindPipelineProgram(ctx, clauses, nil)
	require.NoError(t, err)
	ctx = withPipelineMutationSources(ctx, wrapper)
	end := wrapper.BeginMutationReads(nil)
	t.Cleanup(func() { _ = end(context.Background()) })
	run, err := writer.beginMutationDerivedRun(ctx, clauses)
	require.NoError(t, err)
	require.NotNil(t, run)
	defer run.close()
	ctx = context.WithValue(ctx, mutationDerivedRunKey{}, run)
	ctx = withClauseReadScope(ctx, clauses[0])
	require.NotNil(t, mutationScopeOf(ctx), "exercise the real native MATCH admission branch")
	ctx, err = run.clauseContext(ctx, clauses[0])
	require.NoError(t, err)
	node, err := wrapper.GetNode(ctx, "source")
	require.NoError(t, err)
	writer.pipelineAdmitMatchedRows(ctx, []pipelineRow{{"n": node}}, clauses[0], "MATCH")
	require.NoError(t, getExpressionFailure(ctx))
	require.Len(t, run.bindings, 1)
	first, last := clauses[1].syntax.Span()
	require.Same(t, run.bindings[0], run.inputOrigin(ctx, "n", node, first, last))
	require.Nil(t, run.inputOrigin(ctx, "n", &storage.Node{ID: node.ID}, first, last), "equal IDs do not establish an observation")
	require.Nil(t, run.inputOrigin(ctx, "m", node, first, last), "a delivery cannot move to a different binding")
	require.Nil(t, run.inputOrigin(ctx, "n", node, first, first), "the actual compiled use must be inside the producer")
	require.NoError(t, end(ctx))
}
