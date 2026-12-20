package storage

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/stretchr/testify/require"
)

func relationshipUniqueRetentionEngine(t *testing.T) *BadgerEngine {
	t.Helper()
	engine, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close()) })
	for _, id := range []NodeID{"test:a", "test:b", "test:c", "test:d"} {
		_, err := engine.CreateNode(context.Background(), &Node{ID: id})
		require.NoError(t, err)
	}
	return engine
}

func relationshipUniqueRetentionConstraint(relationshipType string, properties ...string) Constraint {
	return Constraint{
		Name:       "unique_" + relationshipType,
		Type:       ConstraintUnique,
		EntityType: ConstraintEntityRelationship,
		Label:      relationshipType,
		Properties: properties,
	}
}

// relationshipUniqueRetentionCommitEdge commits one relationship without using
// testing.T, so the blocking-build tests can call it from a goroutine.
func relationshipUniqueRetentionCommitEdge(ctx context.Context, engine *BadgerEngine, edge *Edge) error {
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := tx.SetValidationSetting(DeferredConstraintValidation, true); err != nil {
		return err
	}
	if err := tx.SetNamespace("test"); err != nil {
		return err
	}
	if err := tx.CreateEdge(ctx, edge); err != nil {
		return err
	}
	return tx.Commit()
}

func relationshipUniqueRetentionMustCommitEdge(t *testing.T, engine *BadgerEngine, edge *Edge) {
	t.Helper()
	require.NoError(t, relationshipUniqueRetentionCommitEdge(context.Background(), engine, edge))
}

// N152-839: the cold build of one relationship type's uniqueness index must not
// hold the index set lock while reading stored relationships. A commit of an
// unrelated relationship type must not wait for that build.
func TestRelationshipUniqueColdBuildDoesNotBlockOtherRelationshipWrites(t *testing.T) {
	engine := relationshipUniqueRetentionEngine(t)
	ctx := context.Background()
	sm := engine.GetSchemaForNamespace("test")
	require.NoError(t, sm.AddConstraint(relationshipUniqueRetentionConstraint("COLD", "id"), false))

	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	releaseBuild := func() { releaseOnce.Do(func() { close(release) }) }
	restore := setUniqueConstraintScanHook(func() {
		enteredOnce.Do(func() { close(entered) })
		<-release
	})
	t.Cleanup(restore)

	var coldErr error
	var coldWG sync.WaitGroup
	coldWG.Add(1)
	go func() {
		defer coldWG.Done()
		coldErr = relationshipUniqueRetentionCommitEdge(ctx, engine, &Edge{
			ID: "test:cold", StartNode: "test:a", EndNode: "test:b", Type: "COLD", Properties: map[string]any{"id": int64(1)},
		})
	}()
	t.Cleanup(coldWG.Wait)

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first COLD write never reached the cold index scan")
	}

	otherDone := make(chan struct{})
	var otherErr error
	var otherWG sync.WaitGroup
	otherWG.Add(1)
	go func() {
		defer otherWG.Done()
		defer close(otherDone)
		otherErr = relationshipUniqueRetentionCommitEdge(ctx, engine, &Edge{
			ID: "test:other", StartNode: "test:c", EndNode: "test:d", Type: "OTHER", Properties: map[string]any{"id": int64(2)},
		})
	}()
	t.Cleanup(otherWG.Wait)
	t.Cleanup(releaseBuild) // cleanup order: release, wait for OTHER, wait for COLD

	select {
	case <-otherDone:
		require.NoError(t, otherErr)
	case <-time.After(750 * time.Millisecond):
		t.Fatal("an unrelated relationship write waited for another type's cold index build")
	}

	releaseBuild()
	coldWG.Wait()
	require.NoError(t, coldErr)
}

// N152-839: while a cold build is scanning one type, a lookup through another
// type's already-retained equality index must not wait for that scan.
func TestRelationshipUniqueColdBuildDoesNotBlockOtherTypeLookup(t *testing.T) {
	engine := relationshipUniqueRetentionEngine(t)
	ctx := context.Background()
	sm := engine.GetSchemaForNamespace("test")
	require.NoError(t, sm.AddConstraint(relationshipUniqueRetentionConstraint("LOOKUP", "id"), false))
	require.NoError(t, sm.AddConstraint(relationshipUniqueRetentionConstraint("COLD", "id"), false))
	// Seed one LOOKUP relationship, then retain its index at the post-seed
	// population through the declaration preparation path.
	relationshipUniqueRetentionMustCommitEdge(t, engine, &Edge{
		ID: "test:lookup", StartNode: "test:c", EndNode: "test:d", Type: "LOOKUP", Properties: map[string]any{"id": int64(7)},
	})
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "LOOKUP", []string{"id"}))
	store := NewNamespacedEngine(engine, "test")
	edges, handled, err := store.LookupEdgesByPropertyEquality(ctx, "LOOKUP", []string{"id"}, []interface{}{int64(7)})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, edges, 1)

	entered := make(chan struct{})
	release := make(chan struct{})
	var enteredOnce sync.Once
	var releaseOnce sync.Once
	releaseBuild := func() { releaseOnce.Do(func() { close(release) }) }
	restore := setUniqueConstraintScanHook(func() {
		enteredOnce.Do(func() { close(entered) })
		<-release
	})
	t.Cleanup(restore)

	var coldErr error
	var coldWG sync.WaitGroup
	coldWG.Add(1)
	go func() {
		defer coldWG.Done()
		coldErr = relationshipUniqueRetentionCommitEdge(ctx, engine, &Edge{
			ID: "test:cold", StartNode: "test:a", EndNode: "test:b", Type: "COLD", Properties: map[string]any{"id": int64(1)},
		})
	}()
	t.Cleanup(coldWG.Wait)
	t.Cleanup(releaseBuild)

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first COLD write never reached the cold index scan")
	}

	lookupDone := make(chan struct{})
	var lookupHandled bool
	var lookupErr error
	var lookupEdges int
	go func() {
		defer close(lookupDone)
		found, ok, err := store.LookupEdgesByPropertyEquality(ctx, "LOOKUP", []string{"id"}, []interface{}{int64(7)})
		lookupErr, lookupHandled, lookupEdges = err, ok, len(found)
	}()
	select {
	case <-lookupDone:
		require.NoError(t, lookupErr)
		require.True(t, lookupHandled)
		require.Equal(t, 1, lookupEdges)
	case <-time.After(750 * time.Millisecond):
		t.Fatal("a retained type lookup waited for another type's cold index build")
	}

	releaseBuild()
	coldWG.Wait()
	require.NoError(t, coldErr)
}

// N152-911: with write-behind enabled, repeated writes and lookups of a
// uniquely constrained relationship property must use one cold build and the
// maintained index rather than rescanning the type for every statement. The
// index must also see acknowledged buffered writes (duplicates are rejected).
func TestRelationshipUniqueWriteBehindKeepsIndexAcrossRepeatedWrites(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour)
	ctx := context.Background()
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := engine.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	sm := engine.GetSchemaForNamespace("test")
	require.NoError(t, sm.AddConstraint(relationshipUniqueRetentionConstraint("WB", "id"), false))

	var scans atomic.Int64
	restore := setUniqueConstraintScanHook(func() { scans.Add(1) })
	t.Cleanup(restore)

	for i := 0; i < 8; i++ {
		id := i
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			return tx.CreateEdge(ctx, &Edge{
				ID:         EdgeID(fmt.Sprintf("test:wb-%d", id)),
				StartNode:  "test:a",
				EndNode:    "test:b",
				Type:       "WB",
				Properties: map[string]any{"id": int64(id)},
			})
		})
	}
	require.LessOrEqual(t, scans.Load(), int64(1), "one cold build serves every buffered write; repeated writes must not rescan the type")

	// An acknowledged buffered relationship still occupies its unique value.
	duplicate, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, duplicate.SetImplicit(true))
	require.NoError(t, duplicate.SetNamespace("test"))
	require.NoError(t, duplicate.CreateEdge(ctx, &Edge{
		ID: "test:wb-duplicate", StartNode: "test:a", EndNode: "test:b", Type: "WB", Properties: map[string]any{"id": int64(0)},
	}))
	var violation *ConstraintViolationError
	require.ErrorAs(t, duplicate.Commit(), &violation)
	_, err = engine.GetStoredEdge(ctx, "test:wb-duplicate")
	require.ErrorIs(t, err, ErrNotFound)

	store := NewNamespacedEngine(engine, "test")
	edges, handled, err := store.LookupEdgesByPropertyEquality(ctx, "WB", []string{"id"}, []interface{}{int64(3)})
	require.NoError(t, err)
	require.True(t, handled, "write-behind lookups use the retained relationship equality index")
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("wb-3"), edges[0].ID)

	require.NoError(t, engine.FlushWriteBehind(ctx))
	before := scans.Load()
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{
			ID: "test:wb-after-flush", StartNode: "test:a", EndNode: "test:b", Type: "WB", Properties: map[string]any{"id": int64(100)},
		})
	})
	require.Equal(t, before, scans.Load(), "a flush does not make the retained index miss later buffered writes")
}

// A drained generation can finish after a newer buffered update is already
// acknowledged. Its physical replay must not restore the old posting over the
// newer logical value.
func TestRelationshipUniqueReplayPreservesNewerBufferedMembership(t *testing.T) {
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	ctx := context.Background()
	for _, id := range []NodeID{"test:a", "test:b"} {
		bufferedCreate(t, engine, &Node{ID: id})
	}
	require.NoError(t, engine.FlushWriteBehind(ctx))
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{ID: "test:replay", StartNode: "test:a", EndNode: "test:b", Type: "REPLAY", Properties: map[string]any{"id": int64(1)}})
	})
	require.NoError(t, engine.FlushWriteBehind(ctx))
	require.NoError(t, engine.GetSchemaForNamespace("test").AddConstraint(relationshipUniqueRetentionConstraint("REPLAY", "id"), false))
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "REPLAY", []string{"id"}))

	update := func(id int64) {
		t.Helper()
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			return tx.UpdateEdge(ctx, EdgeUpdateRequest{After: &Edge{ID: "test:replay", StartNode: "test:a", EndNode: "test:b", Type: "REPLAY", Properties: map[string]any{"id": id}}})
		})
	}
	lookup := func(id int64) []*Edge {
		t.Helper()
		found, handled, err := NewNamespacedEngine(engine, "test").LookupEdgesByPropertyEquality(ctx, "REPLAY", []string{"id"}, []interface{}{id})
		require.NoError(t, err)
		require.True(t, handled)
		return found
	}

	update(2)
	_, err := engine.writeBehind.rotate(ctx)
	require.NoError(t, err)
	entered := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	t.Cleanup(unblock)
	apply := engine.writeBehind.apply
	var once sync.Once
	engine.writeBehind.apply = func(buf *CommitBuffer) error {
		once.Do(func() { close(entered) })
		<-release
		return apply(buf)
	}
	flushed := make(chan error, 1)
	go func() { flushed <- engine.FlushWriteBehind(ctx) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		unblock()
		t.Fatal("older generation did not begin draining")
	}

	update(3)
	require.Len(t, lookup(3), 1, "newer buffered value is indexed at acknowledgement")
	unblock()
	select {
	case err := <-flushed:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("older generation did not finish draining")
	}
	require.Len(t, lookup(3), 1, "older physical replay must not replace a newer acknowledged posting")
	require.Empty(t, lookup(2), "the older value is no longer visible")
}

// A recovered WAL frame has no acknowledgement-time publication in the new
// process. It must still populate an index retained before replay begins.
func TestRelationshipUniqueRecoveredReplayPublishesMembership(t *testing.T) {
	dir := t.TempDir()
	engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, wal: true, manualDrain: true})
	ctx := context.Background()
	for _, id := range []NodeID{"test:a", "test:b"} {
		bufferedCreate(t, engine, &Node{ID: id})
	}
	require.NoError(t, engine.FlushWriteBehind(ctx))
	bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
		return tx.CreateEdge(ctx, &Edge{ID: "test:recovered", StartNode: "test:a", EndNode: "test:b", Type: "RECOVERED", Properties: map[string]any{"id": int64(42)}})
	})
	crashClose(t, engine, engine.bufferedCommitWAL)

	recovered := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{dataDir: dir, wal: true, manualDrain: true})
	require.NoError(t, recovered.BuildRelationshipPropertyEqualityIndex(ctx, "test", "RECOVERED", []string{"id"}))
	n, err := RecoverBufferedCommits(recovered, recovered.bufferedCommitWAL)
	require.NoError(t, err)
	require.Equal(t, 1, n)
	found, handled, err := NewNamespacedEngine(recovered, "test").LookupEdgesByPropertyEquality(ctx, "RECOVERED", []string{"id"}, []interface{}{int64(42)})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, found, 1)
	require.Equal(t, EdgeID("recovered"), found[0].ID)
}

// Transaction reads keep their own pinned cut when the engine's retained
// postings follow a newer write-behind or decay visibility lifetime. They
// decline index handling so the caller scans through the transaction view.
func TestRelationshipUniqueTransactionFallsBackForWriteBehindAndDecay(t *testing.T) {
	t.Run("write-behind", func(t *testing.T) {
		engine := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
		// The manual worker has no request lifetime to finish an accepted
		// replay; the fixture flush owns completion after this request.
		ctx := context.Background()
		for _, id := range []NodeID{"test:a", "test:b"} {
			bufferedCreate(t, engine, &Node{ID: id})
		}
		require.NoError(t, engine.FlushWriteBehind(ctx))
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			return tx.CreateEdge(ctx, &Edge{ID: "test:visible", StartNode: "test:a", EndNode: "test:b", Type: "PINNED", Properties: map[string]any{"id": int64(1)}})
		})
		require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "PINNED", []string{"id"}))
		indexed, handled, err := NewNamespacedEngine(engine, "test").LookupEdgesByPropertyEquality(ctx, "PINNED", []string{"id"}, []interface{}{int64(1)})
		require.NoError(t, err)
		require.True(t, handled)
		require.Len(t, indexed, 1)
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, tx.SetNamespace("test"))
		_, handled, err = tx.LookupEdgesByPropertyEquality(ctx, "PINNED", []string{"id"}, []interface{}{int64(1)})
		require.NoError(t, err)
		require.False(t, handled)
		edges, err := tx.GetEdgesByType(ctx, "PINNED")
		require.NoError(t, err)
		require.Len(t, edges, 1)
		require.Equal(t, EdgeID("test:visible"), edges[0].ID)
	})

	t.Run("decay", func(t *testing.T) {
		engine := relationshipUniqueRetentionEngine(t)
		engine.SetDecayEnabled(true)
		ctx := t.Context()
		for _, edge := range []*Edge{
			{ID: "test:visible", StartNode: "test:a", EndNode: "test:b", Type: "PINNED", Properties: map[string]any{"id": int64(1)}},
			{ID: "test:hidden", StartNode: "test:a", EndNode: "test:b", Type: "PINNED", Properties: map[string]any{"id": int64(2)}, VisibilitySuppressed: true},
		} {
			relationshipUniqueRetentionMustCommitEdge(t, engine, edge)
		}
		require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", "PINNED", []string{"id"}))
		indexed, handled, err := NewNamespacedEngine(engine, "test").LookupEdgesByPropertyEquality(ctx, "PINNED", []string{"id"}, []interface{}{int64(1)})
		require.NoError(t, err)
		require.True(t, handled)
		require.Len(t, indexed, 1)
		tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
		require.NoError(t, err)
		t.Cleanup(func() { _ = tx.Rollback() })
		require.NoError(t, tx.SetNamespace("test"))
		_, handled, err = tx.LookupEdgesByPropertyEquality(ctx, "PINNED", []string{"id"}, []interface{}{int64(1)})
		require.NoError(t, err)
		require.False(t, handled)
		edges, err := tx.GetEdgesByType(ctx, "PINNED")
		require.NoError(t, err)
		require.Len(t, edges, 1)
		require.Equal(t, EdgeID("test:visible"), edges[0].ID)
	})
}

// A persisted declaration has already paid for its index population before
// the store begins serving queries after restart. The first lookup should not
// shift that population scan onto a request.
func TestRelationshipUniqueRestartPreparesDeclaredIndexBeforeFirstLookup(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	first, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	t.Cleanup(func() { _ = first.Close() })
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := first.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	for i := range 8 {
		err := first.CreateEdge(ctx, &Edge{
			ID: EdgeID(fmt.Sprintf("test:reopen-%d", i)), StartNode: "test:a", EndNode: "test:b", Type: "REOPEN", Properties: map[string]any{"id": int64(i)},
		})
		require.NoError(t, err)
	}
	require.NoError(t, first.CreateEdge(ctx, &Edge{
		ID: "test:range-reopen", StartNode: "test:a", EndNode: "test:b", Type: "RANGE_EDGE", Properties: map[string]any{"id": int64(9)},
	}))
	require.NoError(t, first.GetSchemaForNamespace("test").AddConstraint(relationshipUniqueRetentionConstraint("REOPEN", "id"), false))
	require.NoError(t, first.GetSchemaForNamespace("test").AddRangeIndexForEntity("range_edge_id", "RANGE_EDGE", []string{"id"}, ConstraintEntityRelationship))
	require.NoError(t, first.BuildRelationshipPropertyEqualityIndex(ctx, "test", "REOPEN", []string{"id"}))
	require.NoError(t, first.BuildRelationshipPropertyEqualityIndex(ctx, "test", "RANGE_EDGE", []string{"id"}))
	require.NoError(t, first.Close())

	reopened, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(dir))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, reopened.Close()) })
	var requestScans atomic.Int64
	restore := setUniqueConstraintScanHook(func() { requestScans.Add(1) })
	t.Cleanup(restore)
	found, handled, err := NewNamespacedEngine(reopened, "test").LookupEdgesByPropertyEquality(ctx, "REOPEN", []string{"id"}, []interface{}{int64(7)})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, found, 1)
	require.Equal(t, EdgeID("reopen-7"), found[0].ID)
	found, handled, err = NewNamespacedEngine(reopened, "test").LookupEdgesByPropertyEquality(ctx, "RANGE_EDGE", []string{"id"}, []interface{}{int64(9)})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, found, 1)
	require.Equal(t, EdgeID("range-reopen"), found[0].ID)
	require.Zero(t, requestScans.Load(), "the first lookup must not scan the populated relationship type")
}

// Native restore holds ordinary reads until its derived state is ready. The
// relationship rebuild must use the loader's held view, or restoring a backup
// with a declared index waits on its own read hold.
func TestRelationshipUniqueNativeRestoreRebuildsWhileReadsHeld(t *testing.T) {
	ctx := context.Background()
	source, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, source.Close()) })
	for _, id := range []NodeID{"test:a", "test:b"} {
		_, err := source.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	require.NoError(t, source.CreateEdge(ctx, &Edge{
		ID: "test:restored", StartNode: "test:a", EndNode: "test:b", Type: "RESTORED", Properties: map[string]any{"id": int64(7)},
	}))
	require.NoError(t, source.GetSchemaForNamespace("test").AddConstraint(relationshipUniqueRetentionConstraint("RESTORED", "id"), false))
	var backup bytes.Buffer
	require.NoError(t, source.BackupTo(ctx, &backup))

	target, err := runtimeFixtureOwner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, target.Close()) })
	require.NoError(t, target.RestoreFrom(ctx, bytes.NewReader(backup.Bytes())))
	var requestScans atomic.Int64
	restore := setUniqueConstraintScanHook(func() { requestScans.Add(1) })
	t.Cleanup(restore)
	found, handled, err := NewNamespacedEngine(target, "test").LookupEdgesByPropertyEquality(ctx, "RESTORED", []string{"id"}, []interface{}{int64(7)})
	require.NoError(t, err)
	require.True(t, handled)
	require.Len(t, found, 1)
	require.Equal(t, EdgeID("restored"), found[0].ID)
	require.Zero(t, requestScans.Load())
}

// N152-911: with memory decay enabled, repeated constrained writes must not
// rescan the stored type. Hidden relationships still occupy their unique value,
// while a visible equality lookup still hides them.
func TestRelationshipUniqueDecayKeepsIndexAcrossRepeatedWrites(t *testing.T) {
	engine := relationshipUniqueRetentionEngine(t)
	engine.SetDecayEnabled(true)
	ctx := context.Background()
	sm := engine.GetSchemaForNamespace("test")
	// Seed a hidden relationship before the constraint exists. It is stored,
	// so it must still occupy its unique value, but visible lookups hide it.
	tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.CreateEdge(ctx, &Edge{
		ID: "test:dec-hidden", StartNode: "test:a", EndNode: "test:b", Type: "DEC", Properties: map[string]any{"id": int64(100)},
		VisibilitySuppressed: true,
	}))
	require.NoError(t, tx.Commit())
	require.NoError(t, sm.AddConstraint(relationshipUniqueRetentionConstraint("DEC", "id"), false))

	var scans atomic.Int64
	restore := setUniqueConstraintScanHook(func() { scans.Add(1) })
	t.Cleanup(restore)

	for i := 0; i < 8; i++ {
		relationshipUniqueRetentionMustCommitEdge(t, engine, &Edge{
			ID:         EdgeID(fmt.Sprintf("test:dec-%d", i)),
			StartNode:  "test:a",
			EndNode:    "test:b",
			Type:       "DEC",
			Properties: map[string]any{"id": int64(i)},
		})
	}
	require.LessOrEqual(t, scans.Load(), int64(1), "one cold build serves every decay-enabled write; repeated writes must not rescan the type")

	var violation *ConstraintViolationError
	err = relationshipUniqueRetentionCommitEdge(ctx, engine, &Edge{
		ID: "test:dec-duplicate-hidden", StartNode: "test:a", EndNode: "test:b", Type: "DEC", Properties: map[string]any{"id": int64(100)},
	})
	require.ErrorAs(t, err, &violation, "a hidden stored relationship still occupies its unique value")

	store := NewNamespacedEngine(engine, "test")
	visible, handled, err := store.LookupEdgesByPropertyEquality(ctx, "DEC", []string{"id"}, []interface{}{int64(0)})
	require.NoError(t, err)
	require.True(t, handled, "decay-enabled lookups use the retained relationship equality index")
	require.Len(t, visible, 1)
	require.Equal(t, EdgeID("dec-0"), visible[0].ID)

	hidden, handled, err := store.LookupEdgesByPropertyEquality(ctx, "DEC", []string{"id"}, []interface{}{int64(100)})
	require.NoError(t, err)
	require.True(t, handled)
	require.Empty(t, hidden, "a hidden relationship is not returned to a visible lookup")
}

// N152-840: reaching the 16-entry bound must not evict an existing retained
// index to admit another definition. The first definitions keep answering from
// their postings; a definition beyond the bound falls back without disturbing
// them.
func TestRelationshipUniqueIndexBoundDoesNotEvictActiveIndexes(t *testing.T) {
	engine := relationshipUniqueRetentionEngine(t)
	ctx := context.Background()
	sm := engine.GetSchemaForNamespace("test")
	const definitions = relationshipUniqueIndexLimit + 1
	types := make([]string, definitions)
	for i := range types {
		types[i] = fmt.Sprintf("BOUND_%02d", i)
	}

	for i, relationshipType := range types {
		for j := 0; j < 4; j++ {
			relationshipUniqueRetentionMustCommitEdge(t, engine, &Edge{
				ID:         EdgeID(fmt.Sprintf("test:seed-%02d-%d", i, j)),
				StartNode:  "test:a",
				EndNode:    "test:b",
				Type:       relationshipType,
				Properties: map[string]any{"id": int64(j)},
			})
		}
	}
	for _, relationshipType := range types {
		require.NoError(t, sm.AddConstraint(relationshipUniqueRetentionConstraint(relationshipType, "id"), false))
	}
	for _, relationshipType := range types {
		require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", relationshipType, []string{"id"}))
	}

	set := &engine.relationshipUniqueIndexes
	require.Len(t, set.entries, relationshipUniqueIndexLimit, "the retained set stays bounded")
	for _, relationshipType := range types[:relationshipUniqueIndexLimit] {
		key := relationshipUniqueIndexKey{"test", relationshipType, relationshipPropertyKey([]string{"id"})}
		require.NotNil(t, set.entries[key], "an existing definition keeps its retained index")
	}
	unretainedKey := relationshipUniqueIndexKey{"test", types[relationshipUniqueIndexLimit], relationshipPropertyKey([]string{"id"})}
	require.Nil(t, set.entries[unretainedKey], "a declaration beyond the bound is not retained by eviction")

	baselineKeys := make(map[relationshipUniqueIndexKey]struct{}, len(set.entries))
	for key := range set.entries {
		baselineKeys[key] = struct{}{}
	}

	var scans atomic.Int64
	restore := setUniqueConstraintScanHook(func() { scans.Add(1) })
	t.Cleanup(restore)

	// A write of the unretained type may scan its own type, but must not drop
	// or rebuild any retained definition.
	relationshipUniqueRetentionMustCommitEdge(t, engine, &Edge{
		ID: "test:unretained-write", StartNode: "test:a", EndNode: "test:b", Type: types[relationshipUniqueIndexLimit], Properties: map[string]any{"id": int64(99)},
	})
	var unretainedViolation *ConstraintViolationError
	err := relationshipUniqueRetentionCommitEdge(ctx, engine, &Edge{
		ID: "test:unretained-duplicate", StartNode: "test:a", EndNode: "test:b", Type: types[relationshipUniqueIndexLimit], Properties: map[string]any{"id": int64(99)},
	})
	require.ErrorAs(t, err, &unretainedViolation, "a definition beyond the bound keeps its complete-scan uniqueness validation")
	_, handled, err := NewNamespacedEngine(engine, "test").LookupEdgesByPropertyEquality(ctx, types[relationshipUniqueIndexLimit], []string{"id"}, []interface{}{int64(99)})
	require.NoError(t, err)
	require.False(t, handled, "a definition beyond the bound leaves lookups to the complete scan")
	require.Len(t, set.entries, relationshipUniqueIndexLimit)
	for key := range baselineKeys {
		require.NotNil(t, set.entries[key], "an unretained definition's write must not evict a retained index")
	}

	scans.Store(0)
	for _, relationshipType := range types[:relationshipUniqueIndexLimit] {
		relationshipUniqueRetentionMustCommitEdge(t, engine, &Edge{
			ID:         EdgeID("test:write-" + relationshipType),
			StartNode:  "test:a",
			EndNode:    "test:b",
			Type:       relationshipType,
			Properties: map[string]any{"id": int64(100)},
		})
	}
	require.Zero(t, scans.Load(), "writes of retained types do not rebuild after another definition reaches the bound")
	require.Len(t, set.entries, relationshipUniqueIndexLimit)
	for key := range baselineKeys {
		require.NotNil(t, set.entries[key])
	}

	store := NewNamespacedEngine(engine, "test")
	edges, indexed, err :=
		store.LookupEdgesByPropertyEquality(ctx, types[0], []string{"id"}, []interface{}{int64(0)})
	require.NoError(t, err)
	require.True(t, indexed)
	require.Len(t, edges, 1)
	require.Equal(t, EdgeID("seed-00-0"), edges[0].ID)

	// A dropped definition must free its retained slot. Otherwise the bound
	// becomes historical rather than a limit on active schema declarations.
	require.NoError(t, sm.DropConstraint("unique_"+types[0]))
	require.Nil(t, set.entries[relationshipUniqueIndexKey{"test", types[0], relationshipPropertyKey([]string{"id"})}])
	require.NoError(t, engine.BuildRelationshipPropertyEqualityIndex(ctx, "test", types[relationshipUniqueIndexLimit], []string{"id"}))
	require.Len(t, set.entries, relationshipUniqueIndexLimit)
	require.NotNil(t, set.entries[unretainedKey], "a newly available slot admits the active declaration")
	for _, relationshipType := range types[1:relationshipUniqueIndexLimit] {
		key := relationshipUniqueIndexKey{"test", relationshipType, relationshipPropertyKey([]string{"id"})}
		require.NotNil(t, set.entries[key], "surviving declarations keep their retained postings")
	}
}
