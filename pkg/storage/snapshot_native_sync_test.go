package storage

import (
	"context"
	"errors"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestSnapshotSyncsNativeStateBeforePublication(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	synced := false
	engine.nativeSyncHook = func() { synced = true }
	defer func() { engine.nativeSyncHook = nil }()
	err := owner.createSnapshotAndCompact(t.Context(), func(ctx context.Context, snapshot compactionSnapshot, path string) error {
		require.True(t, synced, "the served store must be durable before replacing journal coverage")
		return saveCompactionSnapshot(ctx, snapshot, path)
	})
	require.NoError(t, err)
}

type failNativeSnapshotSync struct {
	Engine
	err error
}

func (s failNativeSnapshotSync) Sync() error { return s.err }

func TestSnapshotNativeSyncFailure(t *testing.T) {
	owner, engine := newSchemaSnapshotOwner(t)
	require.NoError(t, engine.FlushWriteBehind(t.Context()))
	want := errors.New("sync refused")
	owner.engine = failNativeSnapshotSync{engine, want}
	defer func() { owner.engine = engine }()
	before := owner.compactedSequence.Load()
	err := owner.createSnapshotAndCompact(t.Context(), func(context.Context, compactionSnapshot, string) error {
		t.Fatal("published snapshot after a sync error")
		return nil
	})
	require.ErrorIs(t, err, want)
	require.Equal(t, before, owner.compactedSequence.Load())
	owner.engine = engine
	require.NoError(t, owner.createSnapshotAndCompact(t.Context(), saveCompactionSnapshot))
	require.Greater(t, owner.compactedSequence.Load(), before)
}
