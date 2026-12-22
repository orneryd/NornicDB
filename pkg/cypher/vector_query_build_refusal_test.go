package cypher

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type managedVectorScanProbe struct {
	storage.Engine
	scans atomic.Int64
}

func (p *managedVectorScanProbe) StreamNodesWithOptions(ctx context.Context, opts storage.StreamNodesOptions, visit func(*storage.Node) error) error {
	if opts.WithEmbeddings && opts.Projection != nil && len(opts.Projection) == 0 {
		p.scans.Add(1)
	}
	return p.Engine.StreamNodesWithOptions(ctx, opts, visit)
}

func TestVectorQueryNodesRefusesWhileServiceBuilds(t *testing.T) {
	base := newTestMemoryEngine(t)
	ns := storage.NewNamespacedEngine(base, "test")
	blocked := &blockingNodeIteratorEngine{Engine: ns, entered: make(chan struct{}), release: make(chan struct{})}
	exec := NewStorageExecutor(ns)
	ctx := t.Context()
	_, err := exec.Execute(ctx, "CREATE (:Doc {emb:[1.0,0.0,0.0]})", nil)
	require.NoError(t, err)
	_, err = exec.Execute(ctx, "CREATE (:Doc)-[:LINK {emb:[1.0,0.0,0.0]}]->(:Doc)", nil)
	require.NoError(t, err)
	_, err = exec.Execute(ctx, "CREATE VECTOR INDEX docs FOR (n:Doc) ON (n.emb) OPTIONS {indexConfig: {`vector.dimensions`:3}}", nil)
	require.NoError(t, err)
	_, err = exec.Execute(ctx, "CREATE VECTOR INDEX links FOR ()-[r:LINK]-() ON (r.emb) OPTIONS {indexConfig: {`vector.dimensions`:3}}", nil)
	require.NoError(t, err)
	_, err = ns.CreateNode(ctx, &storage.Node{ID: "managed", Labels: []string{"Doc"}, ChunkEmbeddings: [][]float32{{1, 0, 0}}})
	require.NoError(t, err)
	svc := search.NewService(blocked, 3, nil)
	exec.SetSearchService(svc)
	probe := &managedVectorScanProbe{Engine: ns}
	exec.storage = probe
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	buildErr := make(chan error, 1)
	go func() { buildErr <- svc.BuildIndexes(context.Background()) }()
	select {
	case <-blocked.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("search build did not enter node iteration")
	}
	released := false
	defer func() {
		if !released {
			close(blocked.release)
			<-buildErr
		}
	}()
	require.True(t, svc.BuildInProgress())
	query := "CALL db.index.vector.queryNodes('docs', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score"
	_, err = exec.Execute(ctx, query, nil)
	require.ErrorIs(t, err, search.ErrSearchIndexBuilding)
	// The implicit/default managed-vector path has no schema index. It must
	// obey the same build gate instead of scanning every stored vector.
	_, err = exec.Execute(ctx, "CALL db.index.vector.queryNodes('default', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score", nil)
	require.ErrorIs(t, err, search.ErrSearchIndexBuilding)
	require.Zero(t, probe.scans.Load(), "a blocked default query must not scan all stored vectors")
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	txStore := &transactionStorageWrapper{tx: tx, underlying: probe, namespace: "test", separator: ":"}
	txExec := NewStorageExecutor(txStore)
	txExec.SetSearchService(svc)
	_, err = txExec.Execute(ctx, "CALL db.index.vector.queryNodes('default', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score", nil)
	require.ErrorIs(t, err, search.ErrSearchIndexBuilding)
	require.Zero(t, probe.scans.Load(), "a transaction cannot scan vectors during a blocked rebuild")
	relQuery := "CALL db.index.vector.queryRelationships('links', 1, [1.0,0.0,0.0]) YIELD relationship, score RETURN relationship, score"
	_, err = exec.Execute(ctx, relQuery, nil)
	require.ErrorIs(t, err, search.ErrSearchIndexBuilding)
	close(blocked.release)
	released = true
	require.NoError(t, <-buildErr)
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	result, err = exec.Execute(ctx, "CALL db.index.vector.queryNodes('default', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1, "the default query resumes through the built service")
	result, err = txExec.Execute(ctx, "CALL db.index.vector.queryNodes('default', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1, "the transaction resumes its snapshot-local read after the build")
	result, err = exec.Execute(ctx, relQuery, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
}
