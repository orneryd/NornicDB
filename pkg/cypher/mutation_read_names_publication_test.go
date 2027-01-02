package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// This is the real native End/query-lease/staged-estimate boundary. It is not
// a claim that a public derived-fact owner has yet installed this opt-in lease.
func TestMutationReadNamesPublicationOutlivesQueryLease(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "tenant")
	_, err := store.CreateNode(ctx, &storage.Node{ID: "source", Properties: map[string]any{"a": int64(1), "b": int64(2)}})
	require.NoError(t, err)
	writer := NewStorageExecutor(store)
	_, err = writer.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	wrapper, ok := nativeTransactionView(writer.storage)
	require.True(t, ok)
	plan := siteTestPlan(t, "MATCH (n) SET n.out=[n.a,n.b]")
	tracker := newRetentionTestTracker(t, 0, TransactionMemoryLimits{TransactionMax: 256 << 10})
	end := wrapper.BeginMutationReads(func(bytes int64) { require.NoError(t, tracker.root.grow(bytes)) })
	owner, err := newNativeMutationSiteOwner(ctx, &tracker.root, plan, wrapper.tx)
	require.NoError(t, err)
	defer owner.close()
	mark := tracker.root.mark()
	sites := siteTestHandles(t, plan)
	require.Len(t, sites, 2)
	selected, residual, err := owner.partition(plan.scope(mutationScopeKey{name: "n"}, nil), sites[:1])
	require.NoError(t, err)
	require.Equal(t, []string{"a"}, selected.Names.Properties)
	require.Equal(t, []string{"b"}, residual.Names.Properties)
	importedA, importedB := selected.Names, residual.Names
	resident := owner.memory.held
	// Ordinary nested work retires while the query/native shared lease is live.
	require.NoError(t, tracker.root.grow(80))
	tracker.root.releaseSince(mark)
	require.Equal(t, resident, tracker.used.Load())
	require.Equal(t, resident, tracker.statementResident.Load())
	for _, scope := range []*storage.MutationReadScope{selected, residual} {
		_, err := wrapper.GetNode(storage.WithMutationReadScope(ctx, scope), "source")
		require.NoError(t, err)
	}
	_, err = wrapper.CreateNode(ctx, &storage.Node{ID: "own"})
	require.NoError(t, err)
	// Nested End is a no-op; only the original owner publishes and retires.
	require.NoError(t, wrapper.BeginMutationReads(nil)(ctx))
	require.True(t, wrapper.tx.MutationReadsTracked())
	require.NoError(t, end(ctx))
	staged := wrapper.tx.StagedMemoryBytes()
	require.Greater(t, staged, int64(0))
	reserved := tracker.reserved.Load()
	owner.close()
	require.Nil(t, owner.native)
	require.Nil(t, owner.context)
	require.Zero(t, tracker.statementResident.Load())
	require.Equal(t, reserved, tracker.reserved.Load(), "closing the query lease does not return pool reservations before native staged handoff")
	require.NoError(t, tracker.settleStaged(staged))
	require.Equal(t, staged, tracker.used.Load())
	require.Equal(t, staged, tracker.reserved.Load())
	require.Equal(t, []string{"a"}, importedA.Properties)
	require.Equal(t, []string{"b"}, importedB.Properties)
	peer := NewStorageExecutor(store)
	_, err = peer.Execute(ctx, "MATCH (n) WHERE n.a IS NOT NULL SET n.a=9", nil)
	require.NoError(t, err)
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, err, storage.ErrConflict, "published native direct demand survives query lease closure and still fails at COMMIT")
	_, err = store.GetNode(ctx, "own")
	require.ErrorIs(t, err, storage.ErrNotFound)
	owner.close()
	tracker.end()
	requirePoolsEmpty(t, "retention-feature")
}
