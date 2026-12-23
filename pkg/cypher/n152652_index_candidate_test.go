package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A uniqueness constraint's backing RANGE index must be considered when the
// queried node has no label in the pattern and the indexed label covers the
// namespace. Otherwise a keyed traversal starts at its broad opposite end.
func TestN152652LabellessKeyUsesUniqueConstraintIndex(t *testing.T) {
	exec, store, ctx := newIDSeekTestGraph(t, "n152652_unique", []*storage.Node{
		{ID: "a", Labels: []string{"GraphNode", "Document"}, Properties: map[string]interface{}{"id": "a"}},
		{ID: "b", Labels: []string{"GraphNode"}, Properties: map[string]interface{}{"id": "b"}},
	})
	_, err := exec.Execute(ctx, "CREATE CONSTRAINT graphnode_id_unique FOR (n:GraphNode) REQUIRE n.id IS UNIQUE", nil)
	require.NoError(t, err)

	labels, err := exec.indexCandidateLabels(ctx, store.GetSchema(), nil, "id")
	require.NoError(t, err)
	require.Equal(t, []string{"GraphNode"}, labels)

	rows, err := exec.Execute(context.Background(), "MATCH (n {id: 'b'}) RETURN n.id", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"b"}}, rows.Rows)
	require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "mentions", StartNode: "a", EndNode: "b", Type: "MENTIONS"}))
	rows, err = exec.Execute(ctx, "MATCH (d:Document)-[:MENTIONS]->(e {id: 'b'}) RETURN d.id", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}}, rows.Rows)
}

func TestN152927LabellessIndexInTransaction(t *testing.T) {
	const namespace = "n152927_transaction"
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, namespace)
	exec := NewStorageExecutor(store)
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: id, Labels: []string{"L"}, Properties: map[string]interface{}{"p": string(id)}})
		require.NoError(t, err)
	}
	_, err := exec.Execute(t.Context(), "CREATE INDEX l_p FOR (n:L) ON (n.p)", nil)
	require.NoError(t, err)
	require.NoError(t, base.EnsureNamespaceMVCC(namespace))
	tx, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace(namespace))
	wrapper := &transactionStorageWrapper{tx: tx, underlying: store, namespace: namespace, separator: ":", mutatedNodeIDs: make(map[string]struct{})}
	txExec := NewStorageExecutor(wrapper)
	count, err := wrapper.NodeCount(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, count)
	labels, err := txExec.indexCandidateLabels(t.Context(), wrapper.GetSchema(), nil, "p")
	require.NoError(t, err)
	require.Equal(t, []string{"L"}, labels, "a read-only transaction can use its pinned index")
	_, err = wrapper.CreateNode(t.Context(), &storage.Node{ID: "c", Labels: []string{"L"}, Properties: map[string]interface{}{"p": "c"}})
	require.NoError(t, err)
	count, err = wrapper.NodeCount(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 3, count)
	labels, err = txExec.indexCandidateLabels(t.Context(), wrapper.GetSchema(), nil, "p")
	require.NoError(t, err)
	require.Equal(t, []string{"L"}, labels, "a covering write keeps the index union complete")
	_, err = store.CreateNode(t.Context(), &storage.Node{ID: "peer", Labels: []string{"Other"}, Properties: map[string]interface{}{"p": "peer"}})
	require.NoError(t, err)
	count, err = wrapper.NodeCount(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 3, count, "a post-begin peer commit must not change the pinned total")
	labels, err = txExec.indexCandidateLabels(t.Context(), wrapper.GetSchema(), nil, "p")
	require.NoError(t, err)
	require.Equal(t, []string{"L"}, labels, "the pinned rows still have complete L coverage")
	_, err = wrapper.CreateNode(t.Context(), &storage.Node{ID: "outside", Labels: []string{"Other"}, Properties: map[string]interface{}{"p": "outside"}})
	require.NoError(t, err)
	count, err = wrapper.NodeCount(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 4, count)
	labels, err = txExec.indexCandidateLabels(t.Context(), wrapper.GetSchema(), nil, "p")
	require.NoError(t, err)
	require.Empty(t, labels, "an unindexed pending node defeats label coverage")
}

func TestN152928MixedLabelDisjunctionKeepsIndexedCandidates(t *testing.T) {
	exec, _, ctx := newIDSeekTestGraph(t, "n152928_mixed_labels", []*storage.Node{
		{ID: "l-hit", Labels: []string{"L"}, Properties: map[string]interface{}{"id": "l-hit", "p": "hit"}},
		{ID: "l-miss", Labels: []string{"L"}, Properties: map[string]interface{}{"id": "l-miss", "p": "miss"}},
		{ID: "m-hit", Labels: []string{"M"}, Properties: map[string]interface{}{"id": "m-hit", "p": "hit"}},
		{ID: "m-miss", Labels: []string{"M"}, Properties: map[string]interface{}{"id": "m-miss", "p": "miss"}},
		{ID: "both-hit", Labels: []string{"L", "M"}, Properties: map[string]interface{}{"id": "both-hit", "p": "hit"}},
		{ID: "other-hit", Labels: []string{"Other"}, Properties: map[string]interface{}{"id": "other-hit", "p": "hit"}},
	})
	_, err := exec.Execute(ctx, "CREATE INDEX l_p FOR (n:L) ON (n.p)", nil)
	require.NoError(t, err)
	seek, planned, err := exec.planPropertyIndexEquality(ctx, nodePatternInfo{variable: "n"}, "n.p = 'hit'", []string{"L", "M"})
	require.NoError(t, err)
	require.True(t, planned, "the L posting plus M's label scan cover the disjunction")
	ids, used, err := exec.resolveNodeIndexSeekCandidates(ctx, &seek)
	require.NoError(t, err)
	require.True(t, used)
	require.Len(t, ids.ids(), 4, "candidate set includes M misses for residual filtering and deduplicates L+M")
	result, err := exec.Execute(ctx, "MATCH (n) WHERE n.p = 'hit' AND (n:L OR n:M) RETURN n.id ORDER BY n.id", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"both-hit"}, {"l-hit"}, {"m-hit"}}, result.Rows)
	result, err = exec.Execute(ctx, "MATCH (n) WHERE n.p IN $values AND (n:L OR n:M) RETURN n.id ORDER BY n.id", map[string]interface{}{"values": []interface{}{"hit"}})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"both-hit"}, {"l-hit"}, {"m-hit"}}, result.Rows, "unindexed M candidates still need the IN residual filter")
}
