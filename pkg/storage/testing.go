package storage

// Helpers in this file are exported for use by external test packages
// (pkg/cypher/..., integration tests). They are compiled into the
// production binary but intentionally limited to construction helpers
// that would otherwise be pasted across _test.go files, and hooks that let
// those tests order concurrent work deterministically.

import (
	"fmt"
	"sync"
	"sync/atomic"
)

// NewMemoryEngineWithMVCCHistory creates an in-memory engine that retains
// historical MVCC versions. Use this for tests and callers that exercise
// the multi-version surface (temporal.asOf, time-travel reads, prior-version
// snapshots). The default NewMemoryEngine runs head-only, matching the
// production default.
func NewMemoryEngineWithMVCCHistory() *MemoryEngine {
	engine, err := NewBadgerEngineWithOptions(BadgerOptions{
		InMemory: true,
		EngineOptions: EngineOptions{
			RetentionPolicy: RetentionPolicy{MaxVersionsPerKey: 100},
		},
	})
	if err != nil {
		panic(fmt.Sprintf("failed to create in-memory BadgerEngine: %v", err))
	}
	return &MemoryEngine{BadgerEngine: engine}
}

// uniqueKeyLockWaitHook, when set, runs each time a transaction starts
// waiting for a UNIQUE / NODE KEY lock another transaction holds, after the
// wait is registered and before it blocks.
var uniqueKeyLockWaitHook atomic.Pointer[func()]

// SetUniqueKeyLockWaitHookForTesting makes hook run whenever a transaction
// starts waiting for a constraint key lock another transaction holds (a
// MERGE of a key a concurrent MERGE holds), so tests outside this package
// can order concurrent statements by the wait itself instead of by timing.
// The returned function restores the previous hook.
func SetUniqueKeyLockWaitHookForTesting(hook func()) (restore func()) {
	previous := uniqueKeyLockWaitHook.Swap(&hook)
	return func() { uniqueKeyLockWaitHook.Store(previous) }
}

// mutationSourceHook, when set, runs each time a statement records what its
// write depends on, before the transaction looks at that entity.
var mutationSourceHook atomic.Pointer[func()]

// SetMutationSourceHookForTesting makes hook run whenever a statement records a
// node or relationship its write depends on, so tests outside this package can
// place a peer's commit between a read and its record. The returned function
// restores the previous hook.
func SetMutationSourceHookForTesting(hook func()) (restore func()) {
	previous := mutationSourceHook.Swap(&hook)
	return func() { mutationSourceHook.Store(previous) }
}

// schemaIndexFillHook, when set, runs at the entry of every composite index
// fill (SchemaManager.BackfillCompositeIndex), after that fill has resolved the
// index it fills and before any of its values are written. It is given the
// index's name and label, so an observer can select one declaration instead of
// every fill.
var schemaIndexFillHook atomic.Pointer[func(indexName, label string) error]

// SetSchemaIndexFillHookForTesting makes hook run at the entry of every
// composite index fill, so tests outside this package can observe a schema
// declaration whose fill is in progress (or make that fill fail) instead of
// ordering concurrent work by timing. hook returning an error fails that fill;
// the statement that declared the index then publishes no schema change. The
// hook is called once per fill with the filled index's name and label, so a
// test can arm itself for one declaration and let other fills through. The
// returned function restores the previous hook.
func SetSchemaIndexFillHookForTesting(hook func(indexName, label string) error) (restore func()) {
	previous := schemaIndexFillHook.Swap(&hook)
	return func() { schemaIndexFillHook.Store(previous) }
}

// HoldPublicationForTesting stands for a commit that has its version and is still being
// written: until release is called no later commit is published, and those commits
// wait for it. Holds may overlap.
func HoldPublicationForTesting(engine Engine) (release func(), err error) {
	view, proven := resolveEventView(engine)
	if !proven {
		return nil, ErrReadSnapshotUnsupported
	}
	db, err := view.publisher.beginHelperTxn()
	if err != nil {
		return nil, err
	}
	view.publisher.work.Leave()
	version, err := db.oracle.assign()
	if err != nil {
		return nil, err
	}
	return sync.OnceFunc(func() { db.oracle.finish(version) }), nil
}

// PublishedChangesHeldForTesting is how many readers of changes a store has
// (NewPublishedEntityChanges), and how many bytes are held for them.
func PublishedChangesHeldForTesting(engine Engine) (readers, bytes int) {
	view, proven := resolveEventView(engine)
	if !proven {
		return 0, 0
	}
	registry := &view.publisher.nodePresences
	registry.mu.Lock()
	defer registry.mu.Unlock()
	bytes = registry.unpublished.bytes
	for _, ref := range registry.published {
		if log := ref.Value(); log != nil {
			readers, bytes = readers+len(log.readers), bytes+log.bytes
		}
	}
	return readers, bytes
}

// LosePublishedChangesForTesting publishes a commit that does not say what it changed,
// like one that is too large for every record of changes. It has no storage event.
func LosePublishedChangesForTesting(engine Engine) error {
	view, proven := resolveEventView(engine)
	if !proven {
		return ErrReadSnapshotUnsupported
	}
	db, err := view.publisher.beginHelperTxn()
	if err != nil {
		return err
	}
	defer view.publisher.work.Leave()
	version, err := db.oracle.assign()
	if err != nil {
		return err
	}
	view.publisher.nodePresences.report(db.oracle, version, cacheWriteScope{})
	db.oracle.finish(version)
	return nil
}
