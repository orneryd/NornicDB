package cypher

import (
	"context"
	"log/slog"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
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
	// The transaction streams through tx rather than the direct-path probe.
	// Its public call must refuse at the shared build gate before fallback.
	_, err = txExec.Execute(ctx, "CALL db.index.vector.queryNodes('default', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score", nil)
	require.ErrorIs(t, err, search.ErrSearchIndexBuilding)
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

func TestVectorQueryNodesDisabledSkipsManagedPopulationScan(t *testing.T) {
	for _, tc := range []struct {
		name    string
		managed bool
	}{
		{name: "stored managed vector", managed: true},
		{name: "no managed vector"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := newTestMemoryEngine(t)
			ns := storage.NewNamespacedEngine(base, "disabled")
			if tc.managed {
				_, err := ns.CreateNode(t.Context(), &storage.Node{
					ID: "managed", ChunkEmbeddings: [][]float32{{1, 0, 0}},
				})
				require.NoError(t, err)
			}
			svc := search.NewService(ns, 3, nil)
			require.True(t, svc.SetIndexFlags(svc.BM25Enabled(), false))
			t.Cleanup(func() { require.NoError(t, svc.Close()) })
			exec := NewStorageExecutor(ns)
			exec.SetSearchService(svc)
			probe := &managedVectorScanProbe{Engine: ns}
			exec.storage = probe

			result, err := exec.Execute(t.Context(),
				"CALL db.index.vector.queryNodes('default', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score", nil)
			require.NoError(t, err)
			require.Empty(t, result.Rows)
			require.Zero(t, probe.scans.Load(), "a disabled service must not scan stored vectors")
		})
	}
}

// TestVectorQueryNodesRefusesUntilTheBuildIsReady: a build that has built its
// indexes still saves them and installs the writes made meanwhile. Until it
// publishes readiness a vector query is refused at once; it does not fall back
// to reading every stored vector.
func TestVectorQueryNodesRefusesUntilTheBuildIsReady(t *testing.T) {
	ns := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	exec := NewStorageExecutor(ns)
	ctx := t.Context()
	for _, statement := range []string{
		"CREATE (:Doc {emb:[1.0,0.0,0.0]})",
		"CREATE VECTOR INDEX docs FOR (n:Doc) ON (n.emb) OPTIONS {indexConfig: {`vector.dimensions`:3}}",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	dir := t.TempDir()
	svc := search.NewService(ns, 3, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	svc.FixVectorDimensions()
	svc.SetFulltextIndexPath(filepath.Join(dir, "bm25"))
	svc.SetVectorIndexPath(filepath.Join(dir, "vectors"))
	svc.SetHNSWIndexPath(filepath.Join(dir, "hnsw"))
	svc.SetPersistenceEnabled(true)
	exec.SetSearchService(svc)
	const query = "CALL db.index.vector.queryNodes('docs', 1, [1.0,0.0,0.0]) YIELD node, score RETURN node, score"
	saves := 0
	svc.SetLogger(slog.New(fixtureowner.RawLogHandler(func(_ context.Context, r slog.Record) error {
		if !strings.Contains(r.Message, "Persist: syncing") {
			return nil
		}
		saves++
		queryCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := exec.Execute(queryCtx, query, nil)
		require.ErrorIs(t, err, search.ErrSearchIndexBuilding, "save %d of the build", saves)
		progress := svc.GetBuildProgress()
		require.True(t, progress.Building, "save %d of the build: phase %s", saves, progress.Phase)
		require.False(t, progress.Ready)
		return nil
	})))
	require.NoError(t, svc.BuildIndexes(context.Background()))
	require.GreaterOrEqual(t, saves, 2, "the build saves its base indexes and, at the end, all of them")
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
}
