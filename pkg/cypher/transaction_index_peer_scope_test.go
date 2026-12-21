package cypher

import (
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestExplicitNodeEqualitySeekAfterPeerNodeCommit(t *testing.T) {
	ctx := t.Context()
	base := newTestMemoryEngine(t).BadgerEngine
	ns := storage.NewNamespacedEngine(base, "pd")
	schema := base.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	for i := 0; i < 128; i++ {
		id := fmt.Sprintf("node-%d", i)
		_, err := ns.CreateNode(ctx, &storage.Node{ID: storage.NodeID(id), Labels: []string{"Person"}, Properties: map[string]interface{}{"id": id}})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	w := &transactionStorageWrapper{tx: tx, underlying: ns, namespace: "pd", separator: ":", owner: &TransactionContext{}}
	exec := NewStorageExecutor(w)
	query := func(value string) (int, int64) {
		t.Helper()
		result, err := exec.Execute(ctx, "PROFILE MATCH (n:Person {id:$id}) RETURN n.id AS id", map[string]interface{}{"id": value})
		require.NoError(t, err)
		plan, ok := result.Metadata["plan"].(*ExecutionPlan)
		require.True(t, ok)
		return len(result.Rows), plan.TotalDBHits
	}
	rows, hits := query("node-127")
	require.Equal(t, 1, rows)
	require.Less(t, hits, int64(40), "control: the index serves the equality seek")
	_, err = ns.CreateNode(ctx, &storage.Node{ID: "later", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "later"}})
	require.NoError(t, err)
	rows, hits = query("node-127")
	require.Equal(t, 1, rows)
	require.Less(t, hits, int64(40), "a peer's different key keeps the equality seek")
	rows, hits = query("later")
	require.Zero(t, rows, "the new node is outside this snapshot")
	require.Less(t, hits, int64(40))
	before, err := ns.GetNode(ctx, "node-127")
	require.NoError(t, err)
	after := storage.CopyNode(before)
	after.Properties["id"] = "moved"
	require.NoError(t, ns.UpdateNode(ctx, storage.NodeUpdateRequest{Before: before, After: after}))
	rows, hits = query("node-127")
	require.Equal(t, 1, rows, "retired posting still names the historical node")
	require.Less(t, hits, int64(40))
	rows, hits = query("moved")
	require.Zero(t, rows, "replacement is absent from the old snapshot")
	require.Less(t, hits, int64(40))
	labelless, err := exec.Execute(ctx, "PROFILE MATCH (n {id:'node-127'}) RETURN n.id AS id", nil)
	require.NoError(t, err)
	require.Len(t, labelless.Rows, 1, "the cross-label union must restore the old posting")
	labellessPlan, ok := labelless.Metadata["plan"].(*ExecutionPlan)
	require.True(t, ok)
	require.Less(t, labellessPlan.TotalDBHits, int64(40))
}

func TestExplicitRelationshipEqualitySeekAfterPeerCommit(t *testing.T) {
	ctx := t.Context()
	base := newTestMemoryEngine(t).BadgerEngine
	ns := storage.NewNamespacedEngine(base, "pd")
	for _, id := range []storage.NodeID{"a", "b"} {
		_, err := ns.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"Endpoint"}})
		require.NoError(t, err)
	}
	require.NoError(t, ns.CreateEdge(ctx, &storage.Edge{ID: "target", StartNode: "a", EndNode: "b", Type: "SEEK_REL", Properties: map[string]interface{}{"id": "target"}}))
	for i := 0; i < 128; i++ {
		id := fmt.Sprintf("other-%d", i)
		require.NoError(t, ns.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(id), StartNode: "a", EndNode: "b", Type: "SEEK_REL", Properties: map[string]interface{}{"id": id}}))
	}
	schema := base.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddConstraint(storage.Constraint{Name: "seek_rel_id", Type: storage.ConstraintUnique, EntityType: storage.ConstraintEntityRelationship, Label: "SEEK_REL", Properties: []string{"id"}}, false))
	require.NoError(t, base.BuildRelationshipPropertyEqualityIndex(ctx, "pd", "SEEK_REL", []string{"id"}))
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	w := &transactionStorageWrapper{tx: tx, underlying: ns, namespace: "pd", separator: ":", owner: &TransactionContext{}}
	exec := NewStorageExecutor(w)
	query := func(value string) (int, int64) {
		t.Helper()
		result, err := exec.Execute(ctx, "PROFILE MATCH ()-[r:SEEK_REL {id:$id}]->() RETURN r.id AS id", map[string]interface{}{"id": value})
		require.NoError(t, err)
		plan, ok := result.Metadata["plan"].(*ExecutionPlan)
		require.True(t, ok)
		return len(result.Rows), plan.TotalDBHits
	}
	rows, hits := query("target")
	require.Equal(t, 1, rows)
	require.Less(t, hits, int64(40))
	require.NoError(t, ns.CreateEdge(ctx, &storage.Edge{ID: "other", StartNode: "a", EndNode: "b", Type: "OTHER_REL", Properties: map[string]interface{}{"id": "other"}}))
	rows, hits = query("target")
	require.Equal(t, 1, rows)
	require.Less(t, hits, int64(40), "a different type keeps the relationship seek")
	require.NoError(t, ns.CreateEdge(ctx, &storage.Edge{ID: "different-value", StartNode: "a", EndNode: "b", Type: "SEEK_REL", Properties: map[string]interface{}{"id": "different"}}))
	rows, hits = query("target")
	require.Equal(t, 1, rows)
	require.Less(t, hits, int64(40), "a different value keeps the relationship seek")
	before, err := ns.GetEdge(ctx, "target")
	require.NoError(t, err)
	after := storage.CopyEdge(before)
	after.Properties["id"] = "moved"
	require.NoError(t, ns.UpdateEdge(ctx, storage.EdgeUpdateRequest{Before: before, After: after}))
	rows, hits = query("target")
	require.Equal(t, 1, rows)
	require.Less(t, hits, int64(40), "retired posting comes from the pinned cut")
	rows, hits = query("moved")
	require.Zero(t, rows)
	require.Less(t, hits, int64(40))
}

func TestExplicitNodeEqualitySeekAfterManyPeerCommits(t *testing.T) {
	ctx := t.Context()
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{InMemory: true}))
	require.NoError(t, err)
	ns := storage.NewNamespacedEngine(base, "pd")
	schema := base.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	for i := 0; i < 128; i++ {
		id := fmt.Sprintf("node-%d", i)
		_, err := ns.CreateNode(ctx, &storage.Node{ID: storage.NodeID(id), Labels: []string{"Person"}, Properties: map[string]interface{}{"id": id, "flag": int64(0)}})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	w := &transactionStorageWrapper{tx: tx, underlying: ns, namespace: "pd", separator: ":", owner: &TransactionContext{}}
	exec := NewStorageExecutor(w, QueryCachePolicy{MaxEntries: 0})
	for i := 0; i < 300; i++ {
		id := storage.NodeID(fmt.Sprintf("node-%d", i%128))
		before, err := ns.GetNode(ctx, id)
		require.NoError(t, err)
		after := storage.CopyNode(before)
		after.Properties["flag"] = int64(i + 1)
		require.NoError(t, ns.UpdateNode(ctx, storage.NodeUpdateRequest{Before: before, After: after}))
	}
	query := "PROFILE MATCH (n:Person {id:$id}) RETURN n.id AS id"
	params := map[string]interface{}{"id": "node-127"}
	result, err := exec.Execute(ctx, query, params)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	plan, ok := result.Metadata["plan"].(*ExecutionPlan)
	require.True(t, ok)
	require.Less(t, plan.TotalDBHits, int64(40), "the public query must keep its index plan")
	allocs := testing.AllocsPerRun(12, func() {
		result, err := exec.Execute(ctx, query, params)
		if err != nil || len(result.Rows) != 1 {
			t.Fatalf("indexed query: rows=%d err=%v", len(result.Rows), err)
		}
	})
	require.Less(t, allocs, 1200.0, "peer writes must not rematerialize historical nodes for every public query")
}

func TestExplicitRelationshipSeekBesideCoarsenedNodeWriters(t *testing.T) {
	ctx := t.Context()
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{
		InMemory: true, NodeCacheMaxEntries: 4, EdgeTypeCacheMaxTypes: 4, LabelFirstNodeCacheMaxEntries: 4,
	}))
	require.NoError(t, err)
	ns := storage.NewNamespacedEngine(base, "pd")
	for _, id := range []storage.NodeID{"a", "b", "writer-0", "writer-1", "writer-2", "writer-3", "writer-4", "writer-5", "writer-6", "writer-7"} {
		_, err := ns.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"Endpoint"}, Properties: map[string]interface{}{"flag": int64(0)}})
		require.NoError(t, err)
	}
	for i := 0; i < 128; i++ {
		id := fmt.Sprintf("edge-%d", i)
		require.NoError(t, ns.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(id), StartNode: "a", EndNode: "b", Type: "SEEK_REL", Properties: map[string]interface{}{"id": id}}))
	}
	schema := base.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddConstraint(storage.Constraint{Name: "seek_rel_id", Type: storage.ConstraintUnique, EntityType: storage.ConstraintEntityRelationship, Label: "SEEK_REL", Properties: []string{"id"}}, false))
	require.NoError(t, base.BuildRelationshipPropertyEqualityIndex(ctx, "pd", "SEEK_REL", []string{"id"}))
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	w := &transactionStorageWrapper{tx: tx, underlying: ns, namespace: "pd", separator: ":", owner: &TransactionContext{}}
	exec := NewStorageExecutor(w, QueryCachePolicy{MaxEntries: 0})
	for i := 0; i < 8; i++ {
		id := storage.NodeID(fmt.Sprintf("writer-%d", i))
		before, err := ns.GetNode(ctx, id)
		require.NoError(t, err)
		after := storage.CopyNode(before)
		after.Properties["flag"] = int64(i + 1)
		require.NoError(t, ns.UpdateNode(ctx, storage.NodeUpdateRequest{Before: before, After: after}))
	}
	result, err := exec.Execute(ctx, "PROFILE MATCH ()-[r:SEEK_REL {id:'edge-127'}]->() RETURN r.id AS id", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 1)
	plan, ok := result.Metadata["plan"].(*ExecutionPlan)
	require.True(t, ok)
	require.Less(t, plan.TotalDBHits, int64(40), "node-only writes must not force a full relationship type scan")
}

func BenchmarkExplicitNodeEqualityAfterPeerCommit(b *testing.B) {
	ctx := b.Context()
	base, err := fixtureowner.OwnResult[*storage.BadgerEngine](b, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	if err != nil {
		b.Fatal(err)
	}
	ns := storage.NewNamespacedEngine(base, "pd")
	schema := base.GetSchemaForNamespace("pd")
	if err := schema.AddPropertyIndex("person_id", "Person", []string{"id"}); err != nil {
		b.Fatal(err)
	}
	nodes := make([]*storage.Node, 8_000)
	for i := range nodes {
		id := fmt.Sprintf("node-%d", i)
		nodes[i] = &storage.Node{ID: storage.NodeID(id), Labels: []string{"Person"}, Properties: map[string]interface{}{"id": id}}
	}
	if err := ns.BulkCreateNodes(ctx, nodes); err != nil {
		b.Fatal(err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := base.BeginTransaction(ctx, storage.OrdinaryBegin)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = tx.Rollback() })
	if err := tx.SetNamespace("pd"); err != nil {
		b.Fatal(err)
	}
	w := &transactionStorageWrapper{tx: tx, underlying: ns, namespace: "pd", separator: ":", owner: &TransactionContext{}}
	exec := NewStorageExecutor(w, QueryCachePolicy{MaxEntries: 0})
	if _, err := ns.CreateNode(ctx, &storage.Node{ID: "later", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "later"}}); err != nil {
		b.Fatal(err)
	}
	query := "MATCH (n:Person {id:$id}) RETURN n.id AS id"
	params := map[string]interface{}{"id": "node-7999"}
	result, err := exec.Execute(ctx, query, params)
	if err != nil || len(result.Rows) != 1 {
		b.Fatalf("control: rows=%v err=%v", result.Rows, err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		result, err := exec.Execute(ctx, query, params)
		if err != nil || len(result.Rows) != 1 {
			b.Fatalf("iteration %d: rows=%v err=%v", i, result.Rows, err)
		}
	}
}
