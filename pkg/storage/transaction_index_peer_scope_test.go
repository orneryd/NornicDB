package storage

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// An unrelated relationship publication must not permanently disable node
// and relationship property seeks in an already pinned transaction.
func TestTransactionIndexesStayUsableAfterUnrelatedRelationshipCommit(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	for _, id := range []NodeID{"pd:start", "pd:end"} {
		_, err := engine.CreateNode(ctx, &Node{
			ID: id, Labels: []string{"Person"},
			Properties: map[string]interface{}{"id": string(id)},
		})
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(ctx, &Edge{
		ID: "pd:target", StartNode: "pd:start", EndNode: "pd:end", Type: "SEEK_REL",
		Properties: map[string]interface{}{"id": "target"},
	}))
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "pd", "SEEK_REL", []string{"id"}))
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	_, err = tx.GetNode(ctx, "pd:start")
	require.NoError(t, err)
	current, err := tx.CurrentNodeIndexMatchesSnapshot(ctx)
	require.NoError(t, err)
	require.True(t, current, "control: the index should match the initial cut")
	lookup := func() ([]*Edge, bool, error) {
		return tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"target"})
	}
	edges, handled, err := lookup()
	require.NoError(t, err)
	require.True(t, handled, "control: the relationship index should initially answer")
	require.Len(t, edges, 1)

	require.NoError(t, engine.CreateEdge(ctx, &Edge{
		ID: "pd:unrelated", StartNode: "pd:start", EndNode: "pd:end", Type: "OTHER_REL",
		Properties: map[string]interface{}{"id": "other"},
	}))
	current, err = tx.CurrentNodeIndexMatchesSnapshot(ctx)
	require.NoError(t, err)
	assert.True(t, current, "a relationship-only commit did not change node postings")
	edges, handled, err = lookup()
	require.NoError(t, err)
	if assert.True(t, handled, "another relationship type did not change this index") {
		require.Len(t, edges, 1)
		require.Equal(t, EdgeID("pd:target"), edges[0].ID)
	}
	// A different value under the same type also leaves this posting intact.
	// A type-wide freshness check is too coarse for the indexed publication
	// workload where clients keep adding other unique keys.
	require.NoError(t, engine.CreateEdge(ctx, &Edge{
		ID: "pd:other-value", StartNode: "pd:start", EndNode: "pd:end", Type: "SEEK_REL",
		Properties: map[string]interface{}{"id": "other"},
	}))
	edges, handled, err = lookup()
	require.NoError(t, err)
	if assert.True(t, handled, "another value did not change the target posting") {
		require.Len(t, edges, 1)
		require.Equal(t, EdgeID("pd:target"), edges[0].ID)
	}
	// Retiring the exact posting must retain the old answer at this cut.
	before, err := engine.GetEdge(ctx, "pd:target")
	require.NoError(t, err)
	after := copyEdge(before)
	after.Properties["id"] = "moved"
	require.NoError(t, engine.UpdateEdge(ctx, EdgeUpdateRequest{Before: before, After: after}))
	edges, handled, err = lookup()
	require.NoError(t, err)
	if assert.True(t, handled, "the old posting is recovered from changed IDs") {
		require.Len(t, edges, 1)
		require.Equal(t, EdgeID("pd:target"), edges[0].ID)
		require.Equal(t, "target", edges[0].Properties["id"])
	}
	moved, handled, err := tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"moved"})
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, moved, "the peer's new value is not visible at the pinned cut")
	require.NoError(t, engine.DeleteEdge(ctx, "pd:target"))
	edges, handled, err = lookup()
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, edges, 1, "deletion also preserves the historical target")
}

func TestTransactionNodeIndexCutDuringPublication(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("during_publication", "Person", []string{"id"}))
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)

	publishing := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	restore := setCommitTailHook(func() {
		first := false
		once.Do(func() { first = true })
		if first {
			close(publishing)
			<-resume
		}
	})
	defer restore()
	defer func() {
		once.Do(func() {})
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	peer, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, peer.SetNamespace("pd"))
	after := copyNode(before)
	after.Properties["id"] = "new"
	require.NoError(t, peer.UpdateGraphNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	committed := make(chan error, 1)
	go func() { committed <- peer.Commit() }()
	<-publishing
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	require.NotNil(t, tx.inflightAtBegin)
	snapshot, err := tx.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	close(resume)
	require.NoError(t, <-committed)
	value := snapshot.Properties["id"]
	ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Person", "id", value)
	require.NoError(t, err)
	require.True(t, available)
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Person", []string{"id"}, []interface{}{value})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{"pd:target"}, ids, "the lookup must agree with its own point read")
}

func TestTransactionNodeEqualityIndexReconcilesPeerValues(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	for _, id := range []NodeID{"pd:target", "pd:other"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": string(id)}})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	_, err = tx.GetNode(ctx, "pd:target")
	require.NoError(t, err)

	lookup := func(value string) []NodeID {
		t.Helper()
		ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Person", "id", value)
		require.NoError(t, err)
		require.True(t, available)
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Person", []string{"id"}, []interface{}{value})
		require.NoError(t, err)
		require.True(t, complete)
		return ids
	}
	require.Equal(t, []NodeID{"pd:target"}, lookup("pd:target"))
	_, err = engine.CreateNode(ctx, &Node{ID: "pd:later", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "later"}})
	require.NoError(t, err)
	require.Empty(t, lookup("later"), "a post-BEGIN creation cannot appear")
	require.Equal(t, []NodeID{"pd:target"}, lookup("pd:target"))
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "moved"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	require.Equal(t, []NodeID{"pd:target"}, lookup("pd:target"), "retired historical posting is recovered")
	require.Empty(t, lookup("moved"), "new peer value is absent from the old cut")
	require.NoError(t, engine.DeleteNode(ctx, "pd:target"))
	require.Equal(t, []NodeID{"pd:target"}, lookup("pd:target"), "peer deletion leaves the old answer")
}
