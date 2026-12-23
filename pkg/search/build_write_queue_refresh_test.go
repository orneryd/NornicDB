package search

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestBuildStoredRefreshQueuesWithOpenDimensionOrBudgetDecision: a refresh
// follows committed storage, so a committed write does not wait for the build
// when dimensions or the index memory budget are decided by the build's turn.
// The queued stored image is installed once the build's baseline has settled
// the decision.
func TestBuildStoredRefreshQueuesWithOpenDimensionOrBudgetDecision(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")

	t.Run("unknown dimensions", func(t *testing.T) {
		engine := newNodeSnapshotGateEngine(t)
		svc := NewService(engine, 3, nil)
		t.Cleanup(func() { _ = svc.Close() })
		t.Cleanup(engine.open)
		built := startGatedBuild(t, engine, svc)
		svc.buildWrites.mu.Lock()
		queueHeadroom := svc.buildWrites.headroom
		svc.buildWrites.mu.Unlock()
		require.GreaterOrEqual(t, queueHeadroom, 0, "an unbudgeted build must also bound copied refresh images")
		require.LessOrEqual(t, queueHeadroom, buildWriteQueueMaxBytes)

		node := buildWriteNode("nornic:refresh-dims", "refreshdimsterm", []float32{1, 0})
		_, err := engine.CreateNode(t.Context(), storage.CopyNode(node))
		require.NoError(t, err)
		requireReturnsDuringBuild(t, "a stored refresh with unknown dimensions", func() error {
			return svc.RefreshNode(t.Context(), node.ID)
		})

		engine.open()
		require.NoError(t, <-built)
		require.Equal(t, []string{"nornic:refresh-dims"}, buildWriteSearchIDs(t, svc, "refreshdimsterm"))
		requireBuildWriteVector(t, svc, nodeNamedVectorKey("nornic:refresh-dims", "v"), []float32{1, 0})
	})

	t.Run("index memory budgets", func(t *testing.T) {
		engine := newNodeSnapshotGateEngine(t)
		svc := NewService(engine, 3, &ServiceOptions{
			BM25MemoryMaxBytes:     64 << 10,
			VectorMemoryMaxBytes:   4096,
			MetadataMemoryMaxBytes: 4096,
		})
		t.Cleanup(func() { _ = svc.Close() })
		t.Cleanup(engine.open)
		built := startGatedBuild(t, engine, svc)
		svc.buildWrites.mu.Lock()
		queueHeadroom := svc.buildWrites.headroom
		svc.buildWrites.mu.Unlock()
		require.GreaterOrEqual(t, queueHeadroom, 0, "a configured index budget must bound retained refresh copies even without a Go soft memory limit")
		require.LessOrEqual(t, queueHeadroom, buildWriteQueueMaxBytes)

		node := buildWriteNode("nornic:refresh-budget", "refreshbudgetterm", []float32{1, 0, 0})
		_, err := engine.CreateNode(t.Context(), storage.CopyNode(node))
		require.NoError(t, err)
		requireReturnsDuringBuild(t, "a stored refresh with an index memory budget", func() error {
			return svc.RefreshNode(t.Context(), node.ID)
		})

		engine.open()
		require.NoError(t, <-built)
		require.Equal(t, []string{"nornic:refresh-budget"}, buildWriteSearchIDs(t, svc, "refreshbudgetterm"))
		requireBuildWriteVector(t, svc, nodeNamedVectorKey("nornic:refresh-budget", "v"), []float32{1, 0, 0})
	})
}

// A stored refresh follows a committed row. If the build's earlier snapshot
// chooses incompatible dimensions or its configured capacity refuses the
// vector, the committed text can still be indexed, but no stale or partial
// vector may remain. This is the existing stored-refresh refusal contract
// applied to a decision deferred until the queued write's install turn.
func TestBuildStoredRefreshDeferredRefusalsLeaveNoVector(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	for _, tc := range []struct {
		name    string
		options *ServiceOptions
		seed    *storage.Node
		update  *storage.Node
	}{
		{
			name:   "snapshot fixes incompatible dimensions",
			seed:   buildWriteNode("nornic:changed", "oldterm", []float32{1, 0, 0}),
			update: buildWriteNode("nornic:changed", "changedterm", []float32{1, 0}),
		},
		{
			name: "index budget refuses vector",
			options: &ServiceOptions{
				BM25MemoryMaxBytes:     64 << 10,
				VectorMemoryMaxBytes:   4,
				MetadataMemoryMaxBytes: 64 << 10,
			},
			update: buildWriteNode("nornic:changed", "changedterm", []float32{1, 0, 0}),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newNodeSnapshotGateEngine(t)
			if tc.seed != nil {
				_, err := engine.CreateNode(t.Context(), storage.CopyNode(tc.seed))
				require.NoError(t, err)
			}
			svc := NewService(engine, 3, tc.options)
			t.Cleanup(func() { _ = svc.Close() })
			t.Cleanup(engine.open)
			built := startGatedBuild(t, engine, svc)
			if tc.seed != nil {
				require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: storage.CopyNode(tc.update)}))
			} else {
				_, err := engine.CreateNode(t.Context(), storage.CopyNode(tc.update))
				require.NoError(t, err)
			}
			requireReturnsDuringBuild(t, "stored refresh whose entry may be refused", func() error {
				return svc.RefreshNode(t.Context(), tc.update.ID)
			})
			engine.open()
			require.NoError(t, <-built)
			require.Equal(t, []string{string(tc.update.ID)}, buildWriteSearchIDs(t, svc, "changedterm"))
			if tc.seed != nil {
				require.Empty(t, buildWriteSearchIDs(t, svc, "oldterm"), "the replaced text must not survive")
			}
			_, present := svc.getVectorLookup()(nodeNamedVectorKey(string(tc.update.ID), "v"))
			require.False(t, present, "a refused committed vector must not survive the build")
		})
	}
}

// Stored edge refreshes use the same ordered build queue as node refreshes.
// A build with an unresolved vector dimension or configured capacity must
// allow the already-committed edge write to return before its snapshot opens.
func TestBuildStoredEdgeRefreshQueuesWithOpenDimensionOrBudgetDecision(t *testing.T) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "1000")
	for _, tc := range []struct {
		name    string
		options *ServiceOptions
	}{
		{name: "unknown dimensions"},
		{name: "index memory budgets", options: &ServiceOptions{
			BM25MemoryMaxBytes:     64 << 10,
			VectorMemoryMaxBytes:   4096,
			MetadataMemoryMaxBytes: 4096,
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			engine := newNodeSnapshotGateEngine(t)
			buildWriteEdgeEndpoints(t, engine)
			svc := NewService(engine, 3, tc.options)
			t.Cleanup(func() { _ = svc.Close() })
			t.Cleanup(engine.open)
			built := startGatedBuild(t, engine, svc)
			edge := &storage.Edge{ID: "nornic:queued-edge", StartNode: "nornic:s", EndNode: "nornic:e", Type: "REL", Properties: map[string]any{"v": []float32{1, 0, 0}}}
			require.NoError(t, engine.CreateEdge(t.Context(), storage.CopyEdge(edge)))
			requireReturnsDuringBuild(t, "a stored edge refresh", func() error {
				return svc.RefreshEdge(t.Context(), edge.ID)
			})
			engine.open()
			require.NoError(t, <-built)
			svc.mu.RLock()
			got := append([]float32(nil), svc.edgePropVector[string(edge.ID)]["v"]...)
			svc.mu.RUnlock()
			require.Equal(t, []float32{1, 0, 0}, got)
		})
	}
}
