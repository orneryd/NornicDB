package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationDerivedLeaseRetiresAfterActualNativeEnd(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 64 << 10})
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	writer := NewStorageExecutor(store)
	_, err := writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	wrapper, ok := nativeTransactionView(writer.storage)
	require.True(t, ok)
	clauses, ok := canExecuteAsPipeline(t.Context(), "MATCH (n:Counted) WITH count(n) AS total MATCH (m:Doc) SET m.copy=total")
	require.True(t, ok)
	ctx, err := writer.bindPipelineProgram(t.Context(), clauses, nil)
	require.NoError(t, err)
	ctx = context.WithValue(ctx, memoryScopeKey{}, &tracker.root)
	ctx = withPipelineMutationSources(ctx, wrapper)
	end := beginMutationReads(ctx, wrapper)
	t.Cleanup(func() { _ = end(context.Background()) })
	run, err := writer.beginMutationDerivedRun(ctx, clauses)
	require.NoError(t, err)
	require.NotNil(t, run)
	defer run.close()
	require.NoError(t, run.start(ctx, 0, []pipelineRow{{}}, nil, nil))
	require.NotNil(t, run.prefix)
	held := run.memory.held
	require.Positive(t, held)
	require.NoError(t, run.finish(ctx, false), "certification/statement failure does not retire scopes before native End")
	require.NotNil(t, run.uses)
	require.Equal(t, held, run.memory.held)
	require.NoError(t, beginMutationReads(ctx, wrapper)(ctx), "nested native End is not the publication boundary")
	require.True(t, wrapper.tx.MutationReadsTracked())
	require.NotNil(t, run.uses)
	require.Equal(t, held, tracker.statementResident.Load())
	require.NoError(t, end(ctx))
	require.False(t, wrapper.tx.MutationReadsTracked())
	require.Nil(t, run.uses)
	require.Nil(t, run.recorded)
	require.Nil(t, run.prefix)
	require.Nil(t, ctx.Value(pipelineMutationSourcesKey{}).(*pipelineRecordedSources).derived)
	require.Zero(t, tracker.statementResident.Load())
	require.NoError(t, end(ctx))
	run.close()
	require.Zero(t, tracker.statementResident.Load(), "repeated finalization cannot debit another owner")
}
