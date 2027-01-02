package storage

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCascadeDeleteOrdersNewIndexRegistrationWithPublication(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"later": int64(11)}}))
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	entered, release, waiting := make(chan struct{}), make(chan struct{}), make(chan struct{}, 1)
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock)
	t.Cleanup(setPublicationStageHook(func(uint64) { once.Do(func() { close(entered); <-release }) }))
	t.Cleanup(setAdmissionWaitObserver(func(owner any, _ context.Context) {
		if owner == &b.relationshipUniqueIndexes.registration {
			select {
			case waiting <- struct{}{}:
			default:
			}
		}
	}))
	committed := make(chan error, 1)
	var tasks sync.WaitGroup
	t.Cleanup(func() { unblock(); tasks.Wait() })
	tasks.Add(1)
	go func() { defer tasks.Done(); committed <- tx.Commit() }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("delete did not reach publication")
	}
	built := make(chan error, 1)
	tasks.Add(1)
	go func() {
		defer tasks.Done()
		built <- b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"later"})
	}()
	select {
	case <-waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("new index did not wait for the projected publication")
	}
	unblock()
	require.NoError(t, <-committed)
	require.NoError(t, <-built)
	key := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"later"})}
	index := b.relationshipUniqueIndexes.entries[key]
	require.NotNil(t, index)
	ids, err := index.index.LookupFull(ctx, int64(11))
	require.NoError(t, err)
	require.Empty(t, ids)
}

func TestCascadeDeletePreservesFullRelationshipHistory(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	payload := strings.Repeat("history", 1024)
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "payload": payload}}))
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"}))
	reader, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer reader.Rollback()
	_, err = reader.GetNode(ctx, "test:a")
	require.NoError(t, err)
	writer, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer writer.Rollback()
	require.NoError(t, writer.SetNamespace("test"))
	require.NoError(t, writer.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	require.NoError(t, writer.Commit())
	historical, err := reader.GetEdge(ctx, "test:e")
	require.NoError(t, err)
	require.Equal(t, payload, historical.Properties["payload"])
	require.EqualValues(t, 7, historical.Properties["k"])
	require.Equal(t, NodeID("test:a"), historical.StartNode)
	require.Equal(t, NodeID("test:b"), historical.EndNode)
}

func TestCascadeDeleteUpdatesInFlightIndexBuild(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	require.NoError(t, b.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": int64(7), "payload": strings.Repeat("unused", 1024)}}))
	entered, release := make(chan struct{}), make(chan struct{})
	var once, releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(setUniqueConstraintScanHook(func() { once.Do(func() { close(entered) }); <-release }))
	built := make(chan error, 1)
	var tasks sync.WaitGroup
	t.Cleanup(func() { unblock(); tasks.Wait() })
	tasks.Add(1)
	go func() {
		defer tasks.Done()
		built <- b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k"})
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("index build did not register")
	}
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	require.NoError(t, tx.CreateEdge(ctx, &Edge{ID: "test:e", StartNode: "test:c", EndNode: "test:d", Type: "T", Properties: map[string]any{"k": int64(11)}}))
	require.NoError(t, tx.Commit())
	key := relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k"})}
	b.relationshipUniqueIndexes.mu.RLock()
	change := b.relationshipUniqueIndexes.builds[key].pending["test:e"]
	b.relationshipUniqueIndexes.mu.RUnlock()
	require.NotNil(t, change.firstBefore, "the registered build must receive the deleted predecessor")
	require.Equal(t, map[string]any{"k": int64(7)}, change.firstBefore.Properties)
	require.EqualValues(t, 11, change.after.Properties["k"])
	unblock()
	require.NoError(t, <-built)
	index := b.relationshipUniqueIndexes.entries[key]
	require.NotNil(t, index)
	old, err := index.index.LookupFull(ctx, int64(7))
	require.NoError(t, err)
	require.Empty(t, old)
	current, err := index.index.LookupFull(ctx, int64(11))
	require.NoError(t, err)
	require.Equal(t, []NodeID{"test:e"}, current)
}
