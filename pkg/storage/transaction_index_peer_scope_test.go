package storage

import (
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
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

// Repeated seeks in one pinned cut must not decode the same changed bodies
// hundreds of times merely because their searched value changes.
func TestTransactionNodeIndexRepairReusesPinnedProjection(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	for i := 0; i < 1024; i++ {
		id := NodeID(fmt.Sprintf("pd:later-%04d", i))
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": string(id), "flag": int64(0)}})
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 1024; i++ {
		id := NodeID(fmt.Sprintf("pd:later-%04d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		err = engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after})
		require.NoError(t, err)
	}
	lookup := func() {
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Person", []string{"id"}, []interface{}{"missing"})
		if err != nil || !complete || len(ids) != 0 {
			t.Fatalf("pinned index repair: ids=%d complete=%v err=%v", len(ids), complete, err)
		}
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	lookup()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(tx)
	require.Equal(t, 1024, len(tx.indexRepairNodes), "all small historical projections must fit the byte budget")
	require.LessOrEqual(t, tx.indexRepairBytes, int64(maxIndexRepairCachedBytes))
	t.Logf("retained repair cache: charged=%d bytes, process heap delta=%d bytes", tx.indexRepairBytes, int64(after.HeapAlloc)-int64(before.HeapAlloc))
	allocs := testing.AllocsPerRun(5, lookup)
	require.Less(t, allocs, float64(1000), "repeated seeks must reuse the pinned projected bodies")
	require.NoError(t, tx.Rollback())
	runtime.GC()
	var closed runtime.MemStats
	runtime.ReadMemStats(&closed)
	t.Logf("heap after transaction close versus before cache fill: %d bytes", int64(closed.HeapAlloc)-int64(before.HeapAlloc))
}

func TestTransactionNodeIndexRepairBoundsWideProjectionRetention(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	payload := strings.Repeat("v", 768<<10)
	for i := 0; i < 24; i++ {
		id := NodeID(fmt.Sprintf("pd:wide-%02d", i))
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Wide"}, Properties: map[string]interface{}{"payload": payload, "flag": int64(0)}})
		require.NoError(t, err)
	}
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	for i := 0; i < 24; i++ {
		id := NodeID(fmt.Sprintf("pd:wide-%02d", i))
		before, err := engine.GetNode(ctx, id)
		require.NoError(t, err)
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	}
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Wide", []string{"payload"}, []interface{}{"missing"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Empty(t, ids)
	require.NotEmpty(t, tx.indexRepairNodes)
	require.Less(t, len(tx.indexRepairNodes), 24, "wide projected values must stop at the byte budget")
	require.LessOrEqual(t, tx.indexRepairBytes, int64(maxIndexRepairCachedBytes))
}

func TestTransactionNodeIndexRepairRespectsPromotedWriteLock(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "old"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "new"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	lookup := func(value string) []NodeID {
		t.Helper()
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Person", []string{"id"}, []interface{}{value})
		require.NoError(t, err)
		require.True(t, complete)
		return ids
	}
	require.Equal(t, []NodeID{"pd:target"}, lookup("old"), "first seek caches the pinned image")
	latest, err := tx.LockNodeForWrite(ctx, "pd:target")
	require.NoError(t, err)
	require.NotNil(t, latest)
	require.Equal(t, "new", latest.Properties["id"])
	require.Empty(t, lookup("old"), "write lock promotes this node to its latest committed image")
	require.Equal(t, []NodeID{"pd:target"}, lookup("new"))
}

func TestRelationshipIndexSurvivesCoarsenedNodeOnlyScope(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	for _, id := range []NodeID{"pd:start", "pd:end"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}})
		require.NoError(t, err)
	}
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "pd:target", StartNode: "pd:start", EndNode: "pd:end", Type: "SEEK_REL", Properties: map[string]interface{}{"id": "target"}}))
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "pd", "SEEK_REL", []string{"id"}))
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	// Force the ordinary bounded cache scope to forget per-node IDs. No
	// relationship was changed, so its independent publication floor remains
	// at the transaction's cut.
	engine.nodeCacheMaxEntries = 1
	engine.edgeCacheMaxItems = 1
	engine.adjCacheMaxNodes = 1
	engine.edgeTypeCacheMaxTypes = 1
	engine.labelFirstCacheMax = 1
	for i := 0; i < 3; i++ {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:later-%d", i)), Labels: []string{"Person"}})
		require.NoError(t, err)
	}
	engine.durableCaches.mu.Lock()
	coarse := engine.durableCaches.all > tx.badgerReadTs
	engine.durableCaches.mu.Unlock()
	require.True(t, coarse, "test must exercise coarsened per-entity scope")
	edges, handled, err := tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"target"})
	require.NoError(t, err)
	require.True(t, handled, "node-only churn cannot invalidate unchanged relationship postings")
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("pd:target"), edges[0].ID)
	// Known relationship publications retain their repair identities even
	// after cache coarsening. The old transaction still sees only its cut.
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "pd:later-edge", StartNode: "pd:start", EndNode: "pd:end", Type: "SEEK_REL", Properties: map[string]interface{}{"id": "other"}}))
	edges, handled, err = tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"target"})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("pd:target"), edges[0].ID)
	edges, handled, err = tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"other"})
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, edges, "a peer relationship created after BEGIN is invisible")
	// An actually missing mutation scope still requires the complete fallback.
	engine.durableCaches.mu.Lock()
	engine.durableCaches.indexUncertainThrough = tx.badgerReadTs + 1
	engine.durableCaches.mu.Unlock()
	_, handled, err = tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"target"})
	require.NoError(t, err)
	require.False(t, handled, "unclassified relationship churn needs the complete fallback")
}

func TestIndexScopeProvesPinnedHeadAfterOverlappingPublication(t *testing.T) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	for _, node := range []*Node{
		{ID: "pd:target", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "old"}},
		{ID: "pd:end", Labels: []string{"Person"}},
	} {
		_, err := engine.CreateNode(ctx, node)
		require.NoError(t, err)
	}
	schema.MarkPropertyIndexesFilled()
	require.NoError(t, engine.CreateEdge(ctx, &Edge{ID: "pd:edge", StartNode: "pd:target", EndNode: "pd:end", Type: "SEEK_REL", Properties: map[string]interface{}{"id": "edge"}}))
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "pd", "SEEK_REL", []string{"id"}))
	// An older coarsening is safe only if the in-flight reservation's scope
	// survived it. Later node writes must stay below the normal cache cap.
	oldNodeLimit, oldEdgeLimit := engine.nodeCacheMaxEntries, engine.edgeCacheMaxItems
	oldAdjLimit, oldTypeLimit, oldLabelLimit := engine.adjCacheMaxNodes, engine.edgeTypeCacheMaxTypes, engine.labelFirstCacheMax
	engine.nodeCacheMaxEntries = 1
	engine.edgeCacheMaxItems = 1
	engine.adjCacheMaxNodes = 1
	engine.edgeTypeCacheMaxTypes = 1
	engine.labelFirstCacheMax = 1
	for i := 0; i < 3; i++ {
		_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:coarse-%d", i)), Labels: []string{"Other"}})
		require.NoError(t, err)
	}
	engine.nodeCacheMaxEntries, engine.edgeCacheMaxItems = oldNodeLimit, oldEdgeLimit
	engine.adjCacheMaxNodes, engine.edgeTypeCacheMaxTypes, engine.labelFirstCacheMax = oldAdjLimit, oldTypeLimit, oldLabelLimit
	engine.durableCaches.mu.Lock()
	coarsened := engine.durableCaches.all > 0
	engine.durableCaches.mu.Unlock()
	require.True(t, coarsened)
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	middle := copyNode(before)
	middle.Properties["id"] = "middle"
	paused := make(chan struct{})
	resume := make(chan struct{})
	var once sync.Once
	restore := setCommitTailHook(func() {
		once.Do(func() { close(paused); <-resume })
	})
	defer restore()
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	committed := make(chan error, 1)
	go func() { committed <- engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: middle}) }()
	<-paused
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	require.NotNil(t, tx.inflightAtBegin)
	pinned, err := tx.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	require.Equal(t, "middle", pinned.Properties["id"])
	close(resume)
	require.NoError(t, <-committed)
	indexCurrent, err := tx.CurrentNodeIndexMatchesSnapshot(ctx)
	require.NoError(t, err)
	require.True(t, indexCurrent, "the now-published index describes the pinned physical cut")
	current, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	newer := copyNode(current)
	newer.Properties["id"] = "new"
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: current, After: newer}))
	indexCurrent, err = tx.CurrentNodeIndexMatchesSnapshot(ctx)
	require.NoError(t, err)
	require.False(t, indexCurrent, "a later indexed node write invalidates the whole-index proof")
	// The current head no longer carries the reserved middle version. The
	// pinned physical head does, and the retained scope names its node ID.
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Person", []string{"id"}, []interface{}{"middle"})
	require.NoError(t, err)
	require.True(t, complete)
	require.Equal(t, []NodeID{"pd:target"}, ids)
	edges, handled, err := tx.LookupEdgesByPropertyEquality(ctx, "SEEK_REL", []string{"id"}, []interface{}{"edge"})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("pd:edge"), edges[0].ID)
}

func TestIndexScopeDoesNotCertifyLogicallyExcludedPinnedHead(t *testing.T) {
	for _, relabel := range []bool{false, true} {
		t.Run(fmt.Sprintf("relabel=%v", relabel), func(t *testing.T) { testIndexScopeLogicallyExcludedPinnedHead(t, relabel) })
	}
}

func testIndexScopeLogicallyExcludedPinnedHead(t *testing.T, relabel bool) {
	ctx := t.Context()
	engine := createMVCCBadgerEngine(t)
	schema := engine.GetSchemaForNamespace("pd")
	require.NoError(t, schema.AddPropertyIndex("person_id", "Person", []string{"id"}))
	_, err := engine.CreateNode(ctx, &Node{ID: "pd:target", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "alpha"}})
	require.NoError(t, err)
	_, err = engine.CreateNode(ctx, &Node{ID: "pd:other", Labels: []string{"Person"}, Properties: map[string]interface{}{"id": "middle"}})
	require.NoError(t, err)
	schema.MarkPropertyIndexesFilled()
	boundaryHead, err := engine.GetNodeCurrentHead(ctx, "pd:other")
	require.NoError(t, err)
	before, err := engine.GetNode(ctx, "pd:target")
	require.NoError(t, err)
	after := copyNode(before)
	after.Properties["id"] = "zeta"
	if relabel {
		after.Labels = []string{"Other"}
	}
	require.NoError(t, engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}))
	newHead, err := engine.GetNodeCurrentHead(ctx, "pd:target")
	require.NoError(t, err)
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("pd"))
	// Model a cut that physically holds the reserved head but whose logical
	// boundary excludes it. This isolates the two halves of BEGIN admission
	// without timing the ledger and Badger commit goroutines in this test.
	require.Nil(t, tx.inflightAtBegin)
	tx.readTS = boundaryHead.Version
	if tx.beginSnapshot == nil {
		tx.beginSnapshot = make(map[string]MVCCVersion)
	}
	tx.beginSnapshot["pd"] = boundaryHead.Version
	tx.inflightAtBegin = &mvccCut{entries: []mvccReservation{{namespace: "pd", sequence: newHead.Version.CommitSequence}}}
	if relabel {
		// Make the complete physical label population cheaper than repair, so the
		// test exercises the label shortcut rather than its changed-ID alternative.
		for i := 0; i < 2; i++ {
			_, err := engine.CreateNode(ctx, &Node{ID: NodeID(fmt.Sprintf("pd:label-scope-%d", i)), Labels: []string{"Other"}})
			require.NoError(t, err)
		}
	}
	pinned, err := engine.GetNodeVisibleAt(ctx, "pd:target", boundaryHead.Version)
	require.NoError(t, err)
	require.Equal(t, "alpha", pinned.Properties["id"])
	current, err := tx.CurrentNodeIndexMatchesSnapshot(ctx)
	require.NoError(t, err)
	require.False(t, current, "the current ordered posting would rank zeta after middle")
	currentTop, err := schema.PropertyIndexTopK(ctx, "Person", "id", 1, false)
	require.NoError(t, err)
	require.Equal(t, []NodeID{"pd:other"}, currentTop)
	snapshotRows, err := engine.GetNodesByLabelVisibleAtInScope(ctx, "pd", "Person", boundaryHead.Version)
	require.NoError(t, err)
	var first *Node
	for _, row := range snapshotRows {
		if first == nil || row.Properties["id"].(string) < first.Properties["id"].(string) {
			first = row
		}
	}
	require.NotNil(t, first)
	require.Equal(t, NodeID("pd:target"), first.ID, "the complete snapshot order differs from the current index")
	for _, value := range []string{"alpha", "zeta"} {
		ids, available, err := schema.PropertyIndexLookupAvailable(ctx, "Person", "id", value)
		require.NoError(t, err)
		require.True(t, available)
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, ids, "Person", []string{"id"}, []interface{}{value})
		require.NoError(t, err)
		require.True(t, complete)
		if value == "alpha" {
			require.Equal(t, []NodeID{"pd:target"}, ids)
		} else {
			require.Empty(t, ids)
		}
	}
	if relabel {
		require.NotNil(t, tx.indexRepairLabelHistory)
	}
	require.NoError(t, tx.Rollback())
	require.Nil(t, tx.indexRepairLabelHistory, "a closed reader releases historical label identities")
}

func BenchmarkTransactionNodeIndexRepairAfter300PeerCommits(b *testing.B) {
	benchmarkTransactionNodeIndexRepairAfterPeerCommits(b, 300)
}

func BenchmarkTransactionNodeIndexRepairAfter8192PeerCommits(b *testing.B) {
	benchmarkTransactionNodeIndexRepairAfterPeerCommits(b, 8192)
}

func benchmarkTransactionNodeIndexRepairAfterPeerCommits(b *testing.B, peerCommits int) {
	ctx := b.Context()
	engine, err := fixtureowner.OwnResult[*BadgerEngine](b, ErrStorageClosed)(NewBadgerEngineWithOptions(BadgerOptions{InMemory: true, EngineOptions: EngineOptions{RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: 100}}}))
	if err != nil {
		b.Fatal(err)
	}
	schema := engine.GetSchemaForNamespace("pd")
	if err := schema.AddPropertyIndex("person_id", "Person", []string{"id"}); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < peerCommits; i++ {
		id := NodeID(fmt.Sprintf("pd:later-%03d", i))
		if _, err := engine.CreateNode(ctx, &Node{ID: id, Labels: []string{"Person"}, Properties: map[string]interface{}{"id": string(id), "flag": int64(0)}}); err != nil {
			b.Fatal(err)
		}
	}
	schema.MarkPropertyIndexesFilled()
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = tx.Rollback() })
	if err := tx.SetNamespace("pd"); err != nil {
		b.Fatal(err)
	}
	for i := 0; i < peerCommits; i++ {
		id := NodeID(fmt.Sprintf("pd:later-%03d", i))
		before, err := engine.GetNode(ctx, id)
		if err != nil {
			b.Fatal(err)
		}
		after := copyNode(before)
		after.Properties["flag"] = int64(1)
		if err := engine.UpdateNode(ctx, NodeUpdateRequest{Before: before, After: after}); err != nil {
			b.Fatal(err)
		}
	}
	runtime.GC()
	var beforeHeap, afterHeap runtime.MemStats
	runtime.ReadMemStats(&beforeHeap)
	ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Person", []string{"id"}, []interface{}{"missing"})
	if err != nil || !complete || len(ids) != 0 {
		b.Fatalf("warm indexed lookup: ids=%d complete=%v err=%v", len(ids), complete, err)
	}
	runtime.GC()
	runtime.ReadMemStats(&afterHeap)
	runtime.KeepAlive(tx)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		ids, complete, err := tx.ReconcileNodeIndexCandidates(ctx, nil, "Person", []string{"id"}, []interface{}{"missing"})
		if err != nil || !complete || len(ids) != 0 {
			b.Fatalf("indexed lookup: ids=%d complete=%v err=%v", len(ids), complete, err)
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(int64(afterHeap.HeapAlloc)-int64(beforeHeap.HeapAlloc)), "warm-heap-delta-B")
	b.ReportMetric(float64(tx.indexRepairBytes), "repair-cache-charge-B")
}
