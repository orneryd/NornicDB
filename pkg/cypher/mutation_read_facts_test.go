package cypher

import (
	"context"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// An unsupported aggregate output must retire the phase while its query lease
// is alive. Native rollback must not later refund an already closed lease.
func TestMutationDerivedUnsupportedOutputClosesPhase(t *testing.T) {
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 64 << 10})
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	writer := NewStorageExecutor(store)
	_, err := writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	wrapper, ok := nativeTransactionView(writer.storage)
	require.True(t, ok)
	_, err = wrapper.CreateNode(t.Context(), &storage.Node{ID: "own", Labels: []string{"Counted"}, Properties: map[string]any{"name": "unsupported", "unused": strings.Repeat("x", 64<<10)}})
	require.NoError(t, err)
	query := "MATCH (n:Counted) WITH max(n.name) AS total MATCH (m:Doc) SET m.copy=total"
	clauses, ok := canExecuteAsPipeline(t.Context(), query)
	require.True(t, ok)
	ctx, err := writer.bindPipelineProgram(t.Context(), clauses, nil)
	require.NoError(t, err)
	ctx = context.WithValue(ctx, memoryScopeKey{}, &tracker.root)
	ctx = withPipelineMutationSources(ctx, wrapper)
	run, err := writer.beginMutationDerivedRun(ctx, clauses)
	require.NoError(t, err)
	require.NotNil(t, run)
	defer run.close()
	require.NoError(t, run.start(ctx, 0, []pipelineRow{{}}, nil, nil), "the unrelated OWN payload is not a selected property")
	require.NotNil(t, run.prefix)
	phase := run.prefix.phase
	require.NoError(t, run.produced(ctx, 1, []pipelineRow{{"total": "unsupported"}}))
	require.Nil(t, run.prefix)
	require.Empty(t, run.facts)
	// Closing the already-retired phase is idempotent, and cannot debit the
	// still-live prefix/owner allocation charge.
	held := run.memory.held
	phase.Close()
	require.Equal(t, held, run.memory.held)
	run.close()
	require.Zero(t, tracker.statementResident.Load())
	_, err = writer.Execute(t.Context(), "ROLLBACK", nil)
	require.NoError(t, err)
	require.Zero(t, tracker.statementResident.Load())
}

func TestMutationDerivedTerminalAggregateDoesNotInstallOwner(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	writer := NewStorageExecutor(store)
	_, err := writer.Execute(t.Context(), "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	wrapper, ok := nativeTransactionView(writer.storage)
	require.True(t, ok)
	clauses, ok := canExecuteAsPipeline(t.Context(), "MATCH (n) SET n.mark=1 RETURN count(n)")
	require.True(t, ok)
	ctx, err := writer.bindPipelineProgram(t.Context(), clauses, nil)
	require.NoError(t, err)
	ctx = withPipelineMutationSources(ctx, wrapper)
	run, err := writer.beginMutationDerivedRun(ctx, clauses)
	require.NoError(t, err)
	require.Nil(t, run)
}
