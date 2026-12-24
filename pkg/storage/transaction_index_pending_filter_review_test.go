package storage

import (
	"context"
	"fmt"
	"testing"
	"unsafe"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

type unchangedLabelFilterFixture struct {
	ctx    context.Context
	engine *BadgerEngine
	schema *SchemaManager
	tx     *BadgerTransaction
}

// newUnchangedLabelFilterFixture pins a transaction whose committed label
// state is unchanged after BEGIN, with an optional large shared posting.
func newUnchangedLabelFilterFixture(t testing.TB, posting int) *unchangedLabelFilterFixture {
	t.Helper()
	ctx := t.Context()
	engine, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{
		InMemory: true,
		EngineOptions: EngineOptions{
			RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: 100},
		},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	_, err = engine.CreateNode(ctx, &Node{
		ID: "pd:seed", Labels: []string{"Person"},
		Properties: map[string]interface{}{"id": "seed"},
	})
	require.NoError(t, err)
	for i := 0; i < posting; i++ {
		_, err := engine.CreateNode(ctx, &Node{
			ID: NodeID(fmt.Sprintf("pd:shared-%05d", i)), Labels: []string{"Person"},
			Properties: map[string]interface{}{"id": "shared"},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	return &unchangedLabelFilterFixture{ctx: ctx, engine: engine, schema: schema, tx: tx}
}

func TestIndexRepairUnchangedLabelInputBorrowsUnrelatedPendingPosting(t *testing.T) {
	f := newUnchangedLabelFilterFixture(t, 2048)
	_, err := f.tx.CreateNode(f.ctx, &Node{
		ID: "pd:own-pending", Labels: []string{"Other"},
		Properties: map[string]interface{}{"id": "own"},
	})
	require.NoError(t, err)
	incoming, available, err := f.schema.PropertyIndexLookupAvailable(f.ctx, "Person", "id", "shared")
	require.NoError(t, err)
	require.True(t, available)
	require.Len(t, incoming, 2048)
	repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
		f.ctx, incoming, "Person", []string{"id"}, []interface{}{"shared"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, incoming, repaired)
	require.True(t, unsafe.SliceData(incoming) == unsafe.SliceData(repaired),
		"an unrelated own pending identity must borrow the unchanged posting backing array")
}

func TestIndexRepairUnchangedLabelInputOwnCandidates(t *testing.T) {
	t.Run("pending_match_deduplicates", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 0)
		id := NodeID("pd:own-pending")
		_, err := f.tx.CreateNode(f.ctx, &Node{
			ID: id, Labels: []string{"Person"},
			Properties: map[string]interface{}{"id": "own"},
		})
		require.NoError(t, err)
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, []NodeID{id, id}, "Person", []string{"id"}, []interface{}{"own"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{id}, repaired)
	})

	t.Run("pending_nonmatch_without_committed_image", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 0)
		id := NodeID("pd:own-pending")
		_, err := f.tx.CreateNode(f.ctx, &Node{
			ID: id, Labels: []string{"Person"},
			Properties: map[string]interface{}{"id": "pending-new"},
		})
		require.NoError(t, err)
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, []NodeID{id}, "Person", []string{"id"}, []interface{}{"old"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Empty(t, repaired)
	})

	t.Run("pending_nonmatch_keeps_pinned_match", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 0)
		before, err := f.engine.GetNode(f.ctx, "pd:seed")
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["id"] = "pending-new"
		require.NoError(t, f.tx.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, []NodeID{"pd:seed"}, "Person", []string{"id"}, []interface{}{"seed"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:seed"}, repaired)
	})

	t.Run("created_then_deleted_is_deleted_only", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 0)
		id := NodeID("pd:own-retired")
		_, err := f.tx.CreateNode(f.ctx, &Node{
			ID: id, Labels: []string{"Person"},
			Properties: map[string]interface{}{"id": "own-retired"},
		})
		require.NoError(t, err)
		require.NoError(t, f.tx.DeleteGraphNode(f.ctx, id, CascadeEdges))
		require.NotContains(t, f.tx.pendingNodes, id)
		require.Contains(t, f.tx.deletedNodes, id)
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, []NodeID{id}, "Person", []string{"id"}, []interface{}{"own-retired"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Empty(t, repaired)
	})

	t.Run("committed_deleted_keeps_pinned_match", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 0)
		require.NoError(t, f.tx.DeleteGraphNode(f.ctx, "pd:seed", CascadeEdges))
		require.NotContains(t, f.tx.pendingNodes, NodeID("pd:seed"))
		require.Contains(t, f.tx.deletedNodes, NodeID("pd:seed"))
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, []NodeID{"pd:seed"}, "Person", []string{"id"}, []interface{}{"seed"})
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, []NodeID{"pd:seed"}, repaired)
	})
}

func TestIndexRepairUnchangedLabelInputCancellationAndFallbackErrors(t *testing.T) {
	t.Run("cancelled_no_overlap_does_not_borrow", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 64)
		_, err := f.tx.CreateNode(f.ctx, &Node{
			ID: "pd:own-pending", Labels: []string{"Other"},
			Properties: map[string]interface{}{"id": "own"},
		})
		require.NoError(t, err)
		incoming, available, err := f.schema.PropertyIndexLookupAvailable(f.ctx, "Person", "id", "shared")
		require.NoError(t, err)
		require.True(t, available)
		cancelled, cancel := context.WithCancel(f.ctx)
		cancel()
		f.tx.mu.Lock()
		repaired, filterErr := f.tx.filterIndexRepairUnchangedLabelInputLocked(
			cancelled, incoming, "Person", []string{"id"}, []interface{}{"shared"})
		f.tx.mu.Unlock()
		require.ErrorIs(t, filterErr, context.Canceled)
		require.Nil(t, repaired)
	})

	t.Run("fallback_read_error_propagates", func(t *testing.T) {
		f := newUnchangedLabelFilterFixture(t, 0)
		before, err := f.engine.GetNode(f.ctx, "pd:seed")
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["id"] = "pending-new"
		require.NoError(t, f.tx.UpdateGraphNode(f.ctx, NodeUpdateRequest{Before: before, After: after}))
		ctx, cancel := context.WithCancel(f.ctx)
		restore := setIndexRepairProjectedReadHook(func(id NodeID) {
			if id == "pd:seed" {
				cancel()
			}
		})
		defer restore()
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			ctx, []NodeID{"pd:seed"}, "Person", []string{"id"}, []interface{}{"seed"})
		restore()
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, complete)
		require.Nil(t, repaired)
	})
}

func BenchmarkIndexRepairUnchangedLabelNoOverlapPosting(b *testing.B) {
	f := newUnchangedLabelFilterFixture(b, 4096)
	_, err := f.tx.CreateNode(f.ctx, &Node{
		ID: "pd:own-pending", Labels: []string{"Other"},
		Properties: map[string]interface{}{"id": "own"},
	})
	if err != nil {
		b.Fatal(err)
	}
	incoming, available, err := f.schema.PropertyIndexLookupAvailable(f.ctx, "Person", "id", "shared")
	if err != nil || !available || len(incoming) != 4096 {
		b.Fatalf("posting: len=%d available=%v err=%v", len(incoming), available, err)
	}
	values := []interface{}{"shared"}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; b.Loop(); i++ {
		repaired, complete, err := f.tx.ReconcileNodeIndexCandidates(
			f.ctx, incoming, "Person", []string{"id"}, values)
		if err != nil || !complete || len(repaired) != len(incoming) {
			b.Fatalf("reconcile: len=%d complete=%v err=%v", len(repaired), complete, err)
		}
	}
}
