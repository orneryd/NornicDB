package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestPointSeekRetainsCandidatesAfterIndexDrop(t *testing.T) {
	ctx := t.Context()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "index_ddl")
	executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0})
	for _, query := range []string{
		"CREATE INDEX ddl_item_key FOR (n:Item) ON (n.key)",
		"CREATE (:Item {key: 'wanted'}), (:Item {key: 'other'})",
	} {
		_, err := executor.Execute(ctx, query, nil)
		require.NoError(t, err)
	}
	seek := &nodeIndexSeek{schema: store.GetSchema(), postings: [2]indexSeekPostings{{labels: []string{"Item"}, property: "key", value: "wanted"}}}
	indexed, used, err := executor.resolveNodeIndexSeekCandidates(ctx, seek)
	require.NoError(t, err)
	require.True(t, used)
	require.Len(t, indexed.ids(), 1)
	_, err = executor.Execute(ctx, "DROP INDEX ddl_item_key", nil)
	require.NoError(t, err)

	// This statement chose its seek before the concurrent DROP. The label
	// population still contains the committed node.
	ids, used, err := executor.resolveNodeIndexSeekCandidates(ctx, seek)
	require.NoError(t, err)
	require.True(t, used)
	require.Equal(t, indexed.ids(), ids.ids())
}
