package search

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// TestFirstTypedNodeAfterAStartFromSavedIndexes: the saved indexes hold no node
// with a type. One written after the next start, or committed before it, is
// indexed with its type.
func TestFirstTypedNodeAfterAStartFromSavedIndexes(t *testing.T) {
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	for _, committedBefore := range []bool{false, true} {
		t.Run(map[bool]string{false: "written after the start", true: "committed before the start"}[committedBefore], func(t *testing.T) {
			engine := newInstallHookEngine(t)
			engine.commit(t, triageNode("nornic:untyped"))
			dir := t.TempDir()
			first := newSearchPersistenceTestService(t, engine, dir, true)
			require.NoError(t, first.BuildIndexes(t.Context()))
			require.NoError(t, first.Close())

			typed := triageNode("nornic:typed")
			typed.Properties["type"] = "Kind"
			if committedBefore {
				engine.commit(t, typed)
			}
			next := newSearchPersistenceTestService(t, engine, dir, true)
			require.NoError(t, next.BuildIndexes(t.Context()))
			if !committedBefore {
				engine.store(t, next, typed)
			}
			require.Equal(t, map[string]string{"nornic:typed": "kind"}, next.nodeTypes)
			_, found := next.getVectorLookup()(nodeNamedVectorKey("nornic:typed", "v"))
			require.True(t, found)
		})
	}
}
