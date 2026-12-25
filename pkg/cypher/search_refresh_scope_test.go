package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A commit captures one search service for the entire publish. If none was
// available at that point, later resolver changes must not start a partial
// refresh of the committed batch.
func TestCypherRefreshScopeKeepsCapturedNilServiceAfterCommit(t *testing.T) {
	executor := &StorageExecutor{}
	calls := 0
	executor.SetSearchServiceResolver("nornic", func(string) *search.Service {
		calls++
		return &search.Service{}
	})
	scope := cypherRefreshScope{executor: executor}
	svc, deferred, err := scope.PrepareSearchRefresh(context.Background(), search.RefreshRequest{Node: "node", PostCommit: true})
	require.NoError(t, err)
	require.False(t, deferred)
	require.Nil(t, svc)
	require.Zero(t, calls, "a post-commit refresh re-resolved a service after capturing nil")
}

func TestCypherRefreshAfterCommitResolvesServiceOnce(t *testing.T) {
	executor := &StorageExecutor{}
	calls := 0
	executor.SetSearchServiceResolver("nornic", func(string) *search.Service {
		calls++
		return nil
	})
	var tx transactionStorageWrapper
	tx.deferSearchRefresh("node", "edge")
	executor.refreshSearchAfterCommit(t.Context(), &tx)
	require.Equal(t, 1, calls, "the committed batch must use its captured service")
}

func TestCypherRefreshDefersTransactionMutations(t *testing.T) {
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, "test")
	transaction, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = transaction.Rollback() })
	tx := transactionStorageWrapper{tx: transaction, underlying: store, namespace: "test", separator: ":"}
	executor := NewStorageExecutor(&tx)
	executor.SetSearchService(&search.Service{})
	var notifications []string
	executor.onNodeMutated = func(id string) { notifications = append(notifications, id) }
	executor.notifyNodeMutated(t.Context(), "node")
	executor.notifyNodeMutated(t.Context(), "node")
	executor.notifyEdgeMutated(t.Context(), "edge")

	nodes, edges := tx.takeSearchRefreshes()
	require.Equal(t, map[storage.NodeID]struct{}{"node": {}}, nodes)
	require.Equal(t, map[storage.EdgeID]struct{}{"edge": {}}, edges)
	require.Empty(t, notifications)
	require.NoError(t, transaction.Commit())
	require.NoError(t, tx.completeCommitActions(t.Context()))
	require.NoError(t, tx.completeCommitActions(t.Context()))
	require.Equal(t, []string{"node", "node"}, notifications, "each mutation delivered exactly once")
}

func TestCypherTransactionRefreshFollowsCommitOrRollback(t *testing.T) {
	for _, form := range []struct {
		name           string
		commit, scoped bool
	}{{"rollback", false, false}, {"commit", true, false}, {"rollback, fine-grained rights", false, true}, {"commit, fine-grained rights", true, true}} {
		t.Run(form.name, func(t *testing.T) {
			ctx, commit := context.Background(), form.commit
			if form.scoped {
				ctx = rightsContext(t, ctx)
			}
			base := newTestMemoryEngine(t)
			store := storage.NewNamespacedEngine(base, "test")
			_, err := store.CreateNode(t.Context(), &storage.Node{ID: "node", Labels: []string{"Doc"}, Properties: map[string]any{"content": "beforeword"}})
			require.NoError(t, err)
			service := search.NewService(store, 2, nil)
			t.Cleanup(func() { _ = service.Close() })
			require.NoError(t, service.BuildIndexes(ctx))

			transaction, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
			require.NoError(t, err)
			t.Cleanup(func() { _ = transaction.Rollback() })
			wrapped := &transactionStorageWrapper{tx: transaction, underlying: store, namespace: "test", separator: ":"}
			executor := NewStorageExecutor(wrapped)
			executor.SetSearchService(service)
			_, err = executor.Execute(ctx, "MATCH (n:Doc) SET n.content = 'afterword' RETURN n", nil)
			require.NoError(t, err)
			require.Equal(t, 1, consumerHits(t, service, "beforeword"))
			require.Zero(t, consumerHits(t, service, "afterword"), "uncommitted data reached search")

			if !commit {
				require.NoError(t, transaction.Rollback())
				require.Equal(t, 1, consumerHits(t, service, "beforeword"))
				require.Zero(t, consumerHits(t, service, "afterword"))
				return
			}
			require.NoError(t, transaction.Commit())
			executor.refreshSearchAfterCommit(t.Context(), wrapped)
			require.Zero(t, consumerHits(t, service, "beforeword"))
			require.Equal(t, 1, consumerHits(t, service, "afterword"))
		})
	}
}
