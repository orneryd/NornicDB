package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152733UnwindKeyedTraversalStartsAtIndexedNode(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX document_id FOR (d:Document) ON (d.id)",
		"UNWIND range(0, 511) AS i CREATE (:Document {id:i})-[:MENTIONS]->(:Entity {id:i})",
	)
	keys := []interface{}{int64(3), int64(17), int64(61), int64(211)}
	want := []string{"17", "211", "3", "61"}
	for _, tc := range []struct {
		name, query string
		keys        []interface{}
		want        []string
	}{
		{"where", "UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE d.id = x RETURN d.id", keys, want},
		{"inline", "UNWIND $ids AS x MATCH (d:Document {id:x})-[:MENTIONS]->(e) RETURN d.id", keys, want},
		{"reversed", "UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE x = d.id RETURN d.id", keys, want},
		{"null_and_absent", "UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE d.id = x RETURN d.id", []interface{}{nil, int64(17), int64(900)}, []string{"17"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := fixture.exec.Execute(t.Context(), "PROFILE "+tc.query, map[string]interface{}{"ids": tc.keys})
			require.NoError(t, err)
			require.Equal(t, tc.want, seedRowKeys(result.Rows))
			plan, ok := result.Metadata["plan"].(*ExecutionPlan)
			require.True(t, ok)
			require.True(t, plan.TotalDBHitsObserved)
			t.Logf("%s: %d db hits over %d documents", tc.name, plan.TotalDBHits, 512)
			require.Less(t, plan.TotalDBHits, int64(100), "%s must seek the indexed start for each key", tc.name)
		})
	}
}

func TestN152733ReportedTwentyKeyTraversal(t *testing.T) {
	fixture := newSeedFixture(t,
		"CREATE INDEX document_id FOR (d:Document) ON (d.id)",
		"UNWIND range(0, 999) AS i CREATE (:Document {id:i})-[:MENTIONS]->(:Entity {id:i})",
	)
	keys := make([]interface{}, 20)
	for i := range keys {
		keys[i] = int64(i * 7)
	}
	result, err := fixture.exec.Execute(t.Context(),
		"PROFILE UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE d.id = x RETURN d.id",
		map[string]interface{}{"ids": keys},
	)
	require.NoError(t, err)
	require.Len(t, result.Rows, len(keys))
	plan, ok := result.Metadata["plan"].(*ExecutionPlan)
	require.True(t, ok)
	require.True(t, plan.TotalDBHitsObserved)
	t.Logf("reported 20-key/1,000-document form: %d db hits", plan.TotalDBHits)
	require.Less(t, plan.TotalDBHits, int64(300))
}

func TestN152733UnwindKeyedTraversalWithoutIndexKeepsRows(t *testing.T) {
	fixture := newSeedFixture(t,
		"UNWIND range(0, 31) AS i CREATE (:Document {id:i})-[:MENTIONS]->(:Entity {id:i})",
	)
	rows, _ := fixture.query(t,
		"UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE d.id = x RETURN d.id",
		map[string]interface{}{"ids": []interface{}{int64(3), int64(17), int64(99)}},
	)
	require.Equal(t, []string{"17", "3"}, rows)
}

func TestN152733UnwindKeyedTraversalInExplicitTransaction(t *testing.T) {
	const namespace = "n152733_tx"
	base := newTestMemoryEngine(t)
	store := storage.NewNamespacedEngine(base, namespace)
	exec := NewStorageExecutor(store)
	for _, statement := range []string{
		"CREATE INDEX document_id FOR (d:Document) ON (d.id)",
		"UNWIND range(0, 31) AS i CREATE (:Document {id:i})-[:MENTIONS]->(:Entity {id:i})",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	require.NoError(t, base.EnsureNamespaceMVCC(namespace))
	tx, err := base.BeginTransaction(t.Context(), storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace(namespace))
	wrapper := &transactionStorageWrapper{tx: tx, underlying: store, namespace: namespace, separator: ":", mutatedNodeIDs: make(map[string]struct{})}
	txExec := NewStorageExecutor(wrapper)
	result, err := txExec.Execute(t.Context(),
		"UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE d.id = x RETURN d.id",
		map[string]interface{}{"ids": []interface{}{int64(3), int64(17)}},
	)
	require.NoError(t, err)
	require.Equal(t, []string{"17", "3"}, seedRowKeys(result.Rows))
}

func BenchmarkN152733UnwindKeyedTraversal(b *testing.B) {
	fixture := newSeedFixture(b,
		"CREATE INDEX document_id FOR (d:Document) ON (d.id)",
		"UNWIND range(0, 511) AS i CREATE (:Document {id:i})-[:MENTIONS]->(:Entity {id:i})",
	)
	query := "UNWIND $ids AS x MATCH (d:Document)-[:MENTIONS]->(e) WHERE d.id = x RETURN d.id"
	params := map[string]interface{}{"ids": []interface{}{int64(3), int64(17), int64(61), int64(211)}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := fixture.exec.Execute(context.Background(), query, params)
		if err != nil {
			b.Fatal(err)
		}
		if len(result.Rows) != 4 {
			b.Fatalf("want four rows, got %d", len(result.Rows))
		}
	}
}
