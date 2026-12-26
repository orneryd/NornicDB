package cypher

import (
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Inside a transaction a selection of nodes is what the transaction reads of each:
// its snapshot with its own writes, whatever others commit meanwhile.
func TestTransactionReadsHitsAtItsSnapshot(t *testing.T) {
	fixture := newDemandFixture(t)
	exec := fixture.exec
	run := func(exec *StorageExecutor, statement string) [][]any {
		t.Helper()
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		return result.Rows
	}
	run(exec, "BEGIN")
	run(exec, "MATCH (n) RETURN count(n)") // the snapshot
	run(exec, "MATCH (n {id: 'id02'}) SET n.title = 'mine'")
	run(exec, "MATCH (n {id: 'id04'}) DETACH DELETE n")
	other := NewStorageExecutor(fixture.store.NamespacedEngine)
	run(other, "MATCH (n {id: 'id06'}) SET n.title = 'theirs'")
	run(other, "MATCH (n {id: 'id08'}) DETACH DELETE n")

	wrapper := exec.txContext.storageWrapper
	ids := []storage.NodeID{"n02", "n04", "n06", "n08", "n10", "absent", "n02"}
	titles := map[int]any{}
	require.NoError(t, wrapper.ReadNodeSelection(t.Context(), storage.NodeSelection{IDs: ids, Properties: []string{"title"}}, func(position int, node *storage.Node) error {
		require.Equal(t, ids[position], node.ID)
		require.Len(t, node.Properties, 1)
		titles[position] = node.Properties["title"]
		return nil
	}))
	require.Equal(t, map[int]any{0: "mine", 2: "title 06", 3: "title 08", 4: "title 10", 6: "mine"}, titles)
	present := map[int]bool{}
	require.NoError(t, wrapper.ReadNodeSelection(t.Context(), storage.NodeSelection{IDs: ids, Presence: true}, func(position int, node *storage.Node) error {
		require.Nil(t, node)
		present[position] = true
		return nil
	}))
	require.Equal(t, map[int]bool{0: true, 2: true, 3: true, 4: true, 6: true}, present)
	run(exec, "ROLLBACK")
}
