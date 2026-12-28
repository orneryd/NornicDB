package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// Inside a transaction the vector procedure returns its hits as the transaction reads them: at
// its snapshot and with its own writes, whatever others commit meanwhile.
func TestVectorProcedureReadsItsHitsInTheTransaction(t *testing.T) {
	fixture := newDemandFixture(t)
	run := func(exec *StorageExecutor, statement string) [][]any {
		t.Helper()
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		return result.Rows
	}
	run(fixture.exec, "BEGIN")
	run(fixture.exec, "MATCH (n) RETURN count(n)") // the snapshot
	run(fixture.exec, "MATCH (n {id: 'id02'}) SET n.title = 'mine'")
	run(fixture.exec, "MATCH (n {id: 'id04'}) DETACH DELETE n")
	other := NewStorageExecutor(fixture.store.NamespacedEngine)
	run(other, "MATCH (n {id: 'id06'}) SET n.title = 'theirs'")
	run(other, "MATCH (n {id: 'id08'}) DETACH DELETE n")
	for name, tail := range map[string]string{
		"properties":  "YIELD node RETURN node.id, node.title",
		"whole nodes": "YIELD node WITH node, properties(node) AS all RETURN all.id, all.title",
	} {
		t.Run(name, func(t *testing.T) {
			titles := map[any]any{}
			for _, row := range run(fixture.exec, vectorDemandCall+tail) {
				titles[row[0]] = row[1]
			}
			require.Len(t, titles, 11)
			require.Equal(t, "mine", titles["id02"])
			require.NotContains(t, titles, "id04")
			require.Equal(t, "title 06", titles["id06"])
			require.Equal(t, "title 08", titles["id08"])
		})
	}
	require.Len(t, run(fixture.exec, vectorDemandCall+"YIELD score RETURN score"), 11)
	run(fixture.exec, "ROLLBACK")
}
