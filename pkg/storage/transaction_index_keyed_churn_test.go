package storage

import (
	"context"
	"fmt"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

// keyedReadChurnFixture pins one reader before an unrelated peer churn burst.
// The Person label carries the keyed reads; Load and Other carry churn only.
type keyedReadChurnFixture struct {
	ctx         context.Context
	engine      *BadgerEngine
	schema      *SchemaManager
	tx          *BadgerTransaction
	personCount int
}

func newKeyedReadChurnFixture(t testing.TB, loadCreates, otherUpdates int) *keyedReadChurnFixture {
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
	f := &keyedReadChurnFixture{ctx: ctx, engine: engine, personCount: 300}
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	for i := 0; i < f.personCount; i++ {
		id := NodeID(fmt.Sprintf("pd:person-%03d", i))
		_, err := engine.CreateNode(ctx, &Node{
			ID: id, Labels: []string{"Person"},
			Properties: map[string]interface{}{"id": fmt.Sprintf("key-%03d", i), "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	for i := 0; i < otherUpdates; i++ {
		id := NodeID(fmt.Sprintf("pd:other-%05d", i))
		_, err := engine.CreateNode(ctx, &Node{
			ID: id, Labels: []string{"Other"},
			Properties: map[string]interface{}{"id": string(id), "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	f.schema = schema
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	f.tx = tx
	for i := 0; i < loadCreates; i++ {
		id := NodeID(fmt.Sprintf("pd:load-%05d", i))
		_, err := engine.CreateNode(ctx, &Node{
			ID: id, Labels: []string{"Load"},
			Properties: map[string]interface{}{"id": string(id), "flag": int64(0)},
		})
		require.NoError(t, err)
	}
	for i := 0; i < otherUpdates; i++ {
		id := NodeID(fmt.Sprintf("pd:other-%05d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	return f
}

func (f *keyedReadChurnFixture) lookupPersonKey(t testing.TB, i int) []NodeID {
	t.Helper()
	value := fmt.Sprintf("key-%03d", i%f.personCount)
	ids, available, err := f.schema.PropertyIndexLookupAvailable(f.ctx, "Person", "id", value)
	require.NoError(t, err)
	require.True(t, available)
	ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, ids, "Person", []string{"id"}, []interface{}{value})
	require.NoError(t, err)
	require.True(t, complete)
	return ids
}

// TestKeyedReadChurnReconcileBoundsWork proves unrelated committed churn does
// not become the candidate population for repeated keyed reads.
func TestKeyedReadChurnReconcileBoundsWork(t *testing.T) {
	f := newKeyedReadChurnFixture(t, 800, 400)
	counted := &pollCountingContext{Context: f.ctx}
	f.ctx = counted
	for i := 0; i < 300; i++ {
		ids := f.lookupPersonKey(t, i)
		require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:person-%03d", i))}, ids)
	}
	require.Less(t, counted.polls.Load()/300, int64(30), "a lookup may look only at the nodes of its own key")
}

// TestKeyedReadChurnCurrentNodeChangesBoundsWork proves a coarsened writer
// admission scope uses the smaller live label population instead of every
// unrelated changed identity.
func TestKeyedReadChurnCurrentNodeChangesBoundsWork(t *testing.T) {
	f := newKeyedReadChurnFixture(t, 800, 400)
	state := &f.engine.durableCaches
	state.mu.Lock()
	state.advanceFloorLocked()
	// Ordinary cache-floor coarsening preserves namespaced label knowledge;
	// model a genuine loss of that knowledge (the capacity unknown floor)
	// so the writer candidate fallback still uses the smaller live label
	// population instead of every unrelated changed identity.
	state.indexLabelUnknownThrough = state.latest
	state.mu.Unlock()
	ids, complete, err := f.tx.CurrentNodeWriteCandidatesSinceSnapshot(f.ctx, "Person")
	require.NoError(t, err)
	require.True(t, complete)
	require.Len(t, ids, f.personCount, "writer admission must stay bounded by the target label")
	require.Contains(t, ids, NodeID("pd:person-000"))
}

// TestKeyedReadChurnReconcilePrefersSmallerLoadPopulation proves a lookup in a
// label that grew after the cut does not look at the peer creations.
func TestKeyedReadChurnReconcilePrefersSmallerLoadPopulation(t *testing.T) {
	ctx := context.Background()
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
	require.NoError(t, schema.AddPropertyIndex("load_id", "Load", []string{"id"}))
	_, err = engine.CreateNode(ctx, &Node{ID: "pd:load-pre", Labels: []string{"Load"}, Properties: map[string]interface{}{"id": "pre"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 800; i++ {
		id := NodeID(fmt.Sprintf("pd:load-%03d", i))
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Load"}, Properties: map[string]interface{}{"id": string(id)}})
		require.NoError(t, err)
	}
	counted := &pollCountingContext{Context: ctx}
	lookup := func(value string) []NodeID {
		ctx := counted
		ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Load", "id", value)
		require.NoError(t, err)
		require.True(t, available)
		reconciled, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Load", []string{"id"}, []interface{}{value})
		require.NoError(t, err)
		require.True(t, complete)
		return reconciled
	}
	require.Equal(t, []NodeID{"pd:load-pre"}, lookup("pre"))
	require.Empty(t, lookup("pd:load-000"))
	require.Less(t, counted.polls.Load(), int64(60), "two lookups may not look at 800 peer creations")
}

func BenchmarkKeyedReadChurnReconcile(b *testing.B) {
	cases := []struct {
		name  string
		load  int
		other int
	}{
		{"load=0/other=0", 0, 0},
		{"load=8000/other=0", 8000, 0},
		{"load=8000/other=2000", 8000, 2000},
		{"load=8000/other=10000", 8000, 10000},
		{"load=8000/other=40000", 8000, 40000},
	}
	for _, tc := range cases {
		b.Run(tc.name, func(b *testing.B) {
			f := newKeyedReadChurnFixture(b, tc.load, tc.other)
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; b.Loop(); i++ {
				value := fmt.Sprintf("key-%03d", i%f.personCount)
				ids, available, err := f.schema.PropertyIndexLookupAvailable(f.ctx, "Person", "id", value)
				if err != nil || !available {
					b.Fatalf("lookup: available=%v err=%v", available, err)
				}
				ids, complete, err := f.tx.ReconcileNodeIndexCandidates(f.ctx, ids, "Person", []string{"id"}, []interface{}{value})
				if err != nil || !complete || len(ids) != 1 {
					b.Fatalf("reconcile: ids=%v complete=%v err=%v", ids, complete, err)
				}
			}
			b.StopTimer()
		})
	}
}
