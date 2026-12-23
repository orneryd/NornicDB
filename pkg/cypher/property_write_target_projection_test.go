package cypher

import (
	"context"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type writeTargetProjectionSpy struct {
	*storage.NamespacedEngine
	reads *projectedPointReadSpy
}

func (s *writeTargetProjectionSpy) GetNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	return s.reads.GetNode(ctx, id)
}
func (s *writeTargetProjectionSpy) GetNodeProjected(ctx context.Context, id storage.NodeID, props []string) (*storage.Node, error) {
	return s.reads.GetNodeProjected(ctx, id, props)
}

func TestKeyedWriteAfterPeerCommitProjectsCandidateProperties(t *testing.T) {
	ctx := t.Context()
	engine := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	engine.SetEmbeddingTextPolicy(storage.EmbeddingTextPolicy{Include: []string{"body"}})
	ns := storage.NewNamespacedEngine(engine, "projection")
	view := &writeTargetProjectionSpy{NamespacedEngine: ns, reads: &projectedPointReadSpy{QueryNodeReadSpy: storagefault.NewQueryNodeReadSpy(ns)}}
	setup := NewStorageExecutor(view)
	_, err := setup.Execute(ctx, "CREATE CONSTRAINT projected_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", nil)
	require.NoError(t, err)
	vectors := [][]float32{make([]float32, 2048)}
	vectors[0][17] = 1
	id, err := view.CreateNode(ctx, &storage.Node{ID: "target", Labels: []string{"Doc"}, Properties: map[string]any{"id": int64(1), "counter": int64(0), "body": "unchanged source"}, ChunkEmbeddings: vectors})
	require.NoError(t, err)
	writer := NewStorageExecutor(view)
	_, err = writer.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = writer.Execute(context.Background(), "ROLLBACK", nil) })
	_, err = writer.Execute(ctx, "MATCH (n:Doc {id:1}) RETURN n.counter", nil)
	require.NoError(t, err)
	_, err = setup.Execute(ctx, "CREATE (:Other {id:2})", nil)
	require.NoError(t, err)
	view.reads.Full.Store(0)
	view.reads.projections = nil
	result, err := writer.Execute(ctx, "MATCH (n:Doc {id:1}) SET n.counter=n.counter+1 RETURN n.counter", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(1)}}, result.Rows)
	require.Zero(t, view.reads.Full.Load(), "key admission must not materialize unrelated vectors or property payloads")
	require.NotEmpty(t, view.reads.projections, "key admission uses the shared projected reader")
	_, err = writer.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)
	stored, err := view.NamespacedEngine.GetNode(ctx, id)
	require.NoError(t, err)
	require.Equal(t, vectors, stored.ChunkEmbeddings, "projected admission must not erase stored vectors")
}
