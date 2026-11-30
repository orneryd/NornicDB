package storage

import (
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestBufferedWALReplayWaitsForClaimedWriteBehindGeneration(t *testing.T) {
	ctx := t.Context()
	source := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{wal: true, manualDrain: true})
	_, err := source.CreateNode(ctx, &Node{ID: "test:node", Labels: []string{"Before"}})
	require.NoError(t, err)
	relabel := func(engine *BadgerEngine, label string) {
		t.Helper()
		bufferedWrite(t, engine, func(tx *BadgerTransaction) error {
			node, err := tx.GetNode(ctx, "test:node")
			if err != nil {
				return err
			}
			node.Labels = []string{label}
			return tx.UpdateGraphNode(ctx, NodeUpdateRequest{After: node, Policy: ClientNodeEdits})
		})
	}
	relabel(source, "Replay")
	entries, err := ReadWALEntriesFromDir(ctx, source.bufferedCommitWAL.Config().Dir)
	require.NoError(t, err)
	require.NotEmpty(t, entries)
	entry := entries[len(entries)-1]
	require.Equal(t, OpBufferedCommit, entry.Operation)

	dest := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{manualDrain: true})
	_, err = dest.CreateNode(ctx, &Node{ID: "test:node", Labels: []string{"Before"}})
	require.NoError(t, err)
	relabel(dest, "Preceding")
	_, err = dest.writeBehind.rotate(ctx)
	require.NoError(t, err)

	apply := dest.writeBehind.apply
	started, release, backgroundDone := make(chan struct{}), make(chan struct{}), make(chan struct{})
	dest.writeBehind.apply = func(buffer *CommitBuffer) error {
		close(started)
		<-release
		return apply(buffer)
	}
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	go func() {
		defer close(backgroundDone)
		dest.writeBehind.drainOne(true, nil)
	}()
	defer func() {
		unblock()
		<-backgroundDone
	}()
	select {
	case <-started:
	case <-time.After(10 * time.Second):
		t.Fatal("write-behind apply did not start")
	}

	result := make(chan error, 1)
	go func() { result <- ReplayWALEntry(ctx, dest, entry) }()
	select {
	case err := <-result:
		t.Fatalf("WAL replay completed before the preceding write: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	unblock()
	select {
	case err := <-result:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("WAL replay did not complete after the preceding write")
	}
	got, err := dest.GetNode(ctx, "test:node")
	require.NoError(t, err)
	require.Equal(t, []string{"Replay"}, got.Labels)
	count, err := dest.NodeCountByLabelInNamespace(ctx, "test", "Replay")
	require.NoError(t, err)
	require.Equal(t, int64(1), count)
}
