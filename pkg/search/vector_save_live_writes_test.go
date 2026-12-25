package search

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// savedVectorService is a ready service with saved indexes and one node.
func savedVectorService(t *testing.T) (*installHookEngine, *Service, string) {
	t.Helper()
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	engine := newInstallHookEngine(t)
	engine.commit(t, triageNode("nornic:baseline"))
	svc := newSearchPersistenceTestService(t, engine, t.TempDir(), true)
	require.NoError(t, svc.BuildIndexes(context.Background()))
	return engine, svc, svc.vectorIndexPath
}

// savedVectors opens a copy of the committed files as the next start does. The
// service still appends to its own, and a load cuts off what no save committed.
func savedVectors(t *testing.T, base string) *VectorFileStore {
	t.Helper()
	copied := filepath.Join(t.TempDir(), "vectors")
	for _, suffix := range []string{".vec", ".meta"} {
		data, err := os.ReadFile(base + suffix)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(copied+suffix, data, 0o600))
	}
	store, err := NewVectorFileStore(copied, 3)
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })
	require.NoError(t, store.Load())
	return store
}

// TestVectorSaveDoesNotHoldUpWrites: a COMMIT and a vector search return while a
// save waits for the disk. The save holds what it captured; the later write is
// in the next one.
func TestVectorSaveDoesNotHoldUpWrites(t *testing.T) {
	engine, svc, base := savedVectorService(t)
	engine.store(t, svc, triageNode("nornic:saved"))

	atDisk, disk := make(chan struct{}), make(chan struct{})
	vectorCheckpointHook = func(path, phase string) {
		if path == base && phase == "prepared" {
			close(atDisk)
			<-disk
		}
	}
	saved := make(chan struct{})
	go func() { svc.runPersist(); close(saved) }()
	released := false
	release := func() {
		if !released {
			released = true
			close(disk)
			<-saved
			vectorCheckpointHook = nil
		}
	}
	t.Cleanup(release)
	select {
	case <-atDisk:
	case <-time.After(20 * time.Second):
		t.Fatalf("the save did not reach the disk\n%s", serviceLockStacks())
	}
	requireReturnsDuringBuild(t, "a COMMIT during a save", func() error {
		engine.commit(t, triageNode("nornic:later"))
		return svc.RefreshNode(context.Background(), "nornic:later")
	})
	requireReturnsDuringBuild(t, "a vector search during a save", func() error {
		_, err := svc.VectorSearchCandidates(context.Background(), []float32{1, 0, 0}, DefaultSearchOptions())
		return err
	})
	requireReturnsDuringBuild(t, "a removal during a save", func() error {
		if err := engine.DeleteNode(context.Background(), "nornic:baseline"); err != nil {
			return err
		}
		return svc.RefreshNode(context.Background(), "nornic:baseline")
	})
	release()

	first := savedVectors(t, base)
	require.True(t, first.Has(nodeNamedVectorKey("nornic:saved", "v")))
	require.True(t, first.Has(nodeNamedVectorKey("nornic:baseline", "v")), "the save holds what it captured")
	require.False(t, first.Has(nodeNamedVectorKey("nornic:later", "v")), "the save holds what it captured")

	svc.runPersist()
	second := savedVectors(t, base)
	require.True(t, second.Has(nodeNamedVectorKey("nornic:later", "v")))
	require.False(t, second.Has(nodeNamedVectorKey("nornic:baseline", "v")))
}

// TestSavedVectorsBelongToTheirAssociations: the vectors and the nodes they
// belong to are of one moment, although writes go on while the files are saved.
func TestSavedVectorsBelongToTheirAssociations(t *testing.T) {
	engine, svc, base := savedVectorService(t)
	written := false
	svc.vectorFileStore.syncFile = func(f *os.File) error {
		if !written {
			written = true
			engine.store(t, svc, triageNode("nornic:during"))
			require.NoError(t, engine.DeleteNode(t.Context(), "nornic:baseline"))
			require.NoError(t, svc.RefreshNode(t.Context(), "nornic:baseline"))
		}
		return f.Sync()
	}
	svc.runPersist()
	require.True(t, written)
	store := savedVectors(t, base)
	_, named, _, _, complete := store.NodeQueryMetadata()
	require.True(t, complete)
	for _, id := range []storage.NodeID{"nornic:baseline", "nornic:during"} {
		_, associated := named[string(id)]
		require.Equal(t, associated, store.Has(nodeNamedVectorKey(string(id), "v")), "%s: the saved vectors and their associations are of different moments", id)
	}
}
