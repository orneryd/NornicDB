package storage

import (
	"context"
	"fmt"
	"sync/atomic"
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
	for i := 0; i < 300; i++ {
		ids := f.lookupPersonKey(t, i)
		require.Equal(t, []NodeID{NodeID(fmt.Sprintf("pd:person-%03d", i))}, ids)
	}
	require.LessOrEqual(t, len(f.tx.indexRepairNodes), f.personCount,
		"only the queried label's changed identities may enter the repair cache")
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

// TestKeyedReadChurnReconcilePrefersSmallerLoadPopulation proves a label
// created after the cut uses its empty/small pinned population instead of all
// peer creations.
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
	lookup := func(value string) []NodeID {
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
	require.Len(t, tx.indexRepairNodes, 1, "the one-node snapshot population replaces 800 peer creations")
}

// TestKeyedReadChurnPinnedReservationNegativeProofCachesAndInvalidates proves
// a repeated negative pinned-head proof succeeds without rescanning the same
// immutable heads, while a late publication adding a matching candidate
// invalidates that proof.
func TestKeyedReadChurnPinnedReservationNegativeProofCachesAndInvalidates(t *testing.T) {
	ctx := context.Background()
	engine := createMVCCBadgerEngine(t)
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	targetHead, err := engine.GetNodeCurrentHead(ctx, "pd:target")
	require.NoError(t, err)
	// Advance the published boundary so BEGIN's cut is newer than both
	// pre-BEGIN creations and pruning releases their changed identities.
	_, err = engine.CreateNode(ctx, &Node{ID: "pd:dummy", Labels: []string{"Person"}})
	require.NoError(t, err)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	_, err = tx.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	engine.pruneIndexScopeFromOracle(tx.badgerDB)
	state := &engine.durableCaches
	state.mu.Lock()
	require.NotContains(t, state.indexNodes, NodeID("pd:target"))
	state.mu.Unlock()

	ts := tx.badgerReadTs
	oracle := tx.badgerDB.oracle
	otherIDs := make([]NodeID, 0, 400)
	facts := make(publicationKeys, 0, 400)
	for i := 0; i < 400; i++ {
		id := NodeID(fmt.Sprintf("pd:late-%03d", i))
		otherIDs = append(otherIDs, id)
		facts = append(facts, id)
	}
	engine.issueDurableCacheScope(ts, cacheWriteScope{known: true, facts: facts}, oracle)
	tx.inflightAtBegin = &mvccCut{entries: []mvccReservation{{namespace: "pd", sequence: targetHead.Version.CommitSequence}}}

	var heads atomic.Int64
	restore := setPinnedIndexReservationHeadHook(func(NodeID) { heads.Add(1) })
	defer restore()
	for i := 0; i < 300; i++ {
		current, err := tx.CurrentNodeIndexMatchesSnapshot(ctx)
		require.NoError(t, err)
		require.False(t, current)
		_, complete, err := tx.CurrentNodeChangesSinceSnapshot(ctx, "")
		require.NoError(t, err)
		require.True(t, complete)
		require.Equal(t, uint8(indexChangeNodes|indexChangeEdges), tx.indexDeltaKind,
			"a node-only consumer must reuse rather than evict the complete pinned scope")
	}
	require.EqualValues(t, len(otherIDs), heads.Load(), "repeated negative proofs reuse immutable pinned-head evidence")

	// A late lower-timestamp publication of the pinned target adds its ID to
	// the complete candidate scope; the proof must re-inspect and now succeed.
	engine.issueDurableCacheScope(ts, cacheWriteScope{known: true, facts: publicationKeys{NodeID("pd:target")}}, oracle)
	current, err := tx.CurrentNodeIndexMatchesSnapshot(ctx)
	require.NoError(t, err)
	require.True(t, current)
	require.EqualValues(t, 2*len(otherIDs)+1, heads.Load(), "only the invalidated proof rescans the changed scope")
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
			b.ReportMetric(float64(f.tx.indexRepairBytes), "repair-cache-B")
			b.ReportMetric(float64(len(f.tx.indexRepairNodes)), "repair-cache-nodes")
		})
	}
}
