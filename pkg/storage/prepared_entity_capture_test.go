package storage

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/stretchr/testify/require"
)

func TestPreparedWALCommitReusesCapturedStoredVectors(t *testing.T) {
	t.Cleanup(config.WithWALEnabled())
	b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
	dir := t.TempDir()
	wal, err := NewWAL(dir, &WALConfig{Dir: dir, SyncMode: "immediate"})
	require.NoError(t, err)
	owner := NewWALEngine(b, wal)
	t.Cleanup(func() { _ = owner.Close() })

	before := &Node{ID: "test:chunked", Labels: []string{"Doc"}, Properties: map[string]any{"text": "same", "status": "old"}, ChunkEmbeddings: chunkVectors(4, 4096, 1), EmbedMeta: map[string]any{"chunk_count": 4}}
	_, err = b.CreateNode(t.Context(), before)
	require.NoError(t, err)
	var reads atomic.Int64
	var published StoredEntityPublication
	require.NoError(t, b.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) {
		return func(event StoredEntityPublication) (func(), error) {
			published = event
			return func() {}, nil
		}, nil
	}, storedReadTestBoundary{read: func(kind StoredEntityReadKind, _ string, read func() error) error {
		if kind == StoredEntityNodePriorRead {
			reads.Add(1)
		}
		return read()
	}}))

	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	after := &Node{ID: before.ID, Labels: before.Labels, Properties: map[string]any{"text": "same", "status": "new"}}
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: after, Policy: ClientNodeEdits}))
	tx.mu.Lock()
	pinned := tx.readsPinnedSnapshotBodyLocked()
	tx.mu.Unlock()
	require.True(t, pinned, "fixture must exercise pinned predecessor reuse")
	prepared, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "reuse-vector-capture"})
	require.NoError(t, err)
	defer prepared.Abort()
	require.Empty(t, tx.chunkDecodes.byKeyHash, "a final staged image owns its chunks")
	require.EqualValues(t, 1, reads.Load(), "preparation reads the prior image once")
	require.Equal(t, before.ChunkEmbeddings, prepared.changes[0].BeforeNode.ChunkEmbeddings)
	priorValue := tx.operations[0].OldNode.ChunkEmbeddings[0][0]
	prepared.changes[0].BeforeNode.ChunkEmbeddings[0][0] = -1
	require.Equal(t, priorValue, tx.operations[0].OldNode.ChunkEmbeddings[0][0], "publication image must not mutate the staged predecessor")
	prepared.changes[0].BeforeNode.ChunkEmbeddings[0][0] = priorValue
	receipt, err := owner.SubmitEntityCommit(t.Context(), prepared, nil)
	require.NoError(t, err)
	require.NoError(t, receipt.WaitOutcome(t.Context()).Err)
	require.EqualValues(t, 1, reads.Load(), "publishing an accepted commit must reuse its prepared images")
	require.Len(t, published.Changes, 1)
	require.Equal(t, "old", published.Changes[0].BeforeNode.Properties["status"])
	require.Equal(t, "new", published.Changes[0].AfterNode.Properties["status"])
	require.Equal(t, before.ChunkEmbeddings, published.Changes[0].AfterNode.ChunkEmbeddings)
	// The caller and observer hold different images from the committed cache.
	after.ChunkEmbeddings[0][0] = -2
	published.Changes[0].AfterNode.ChunkEmbeddings[0][0] = -3
	read, err := b.GetNode(t.Context(), before.ID)
	require.NoError(t, err)
	require.Equal(t, before.ChunkEmbeddings, read.ChunkEmbeddings)
	read.ChunkEmbeddings[0][0] = -4
	readAgain, err := b.GetNode(t.Context(), before.ID)
	require.NoError(t, err)
	require.Equal(t, before.ChunkEmbeddings, readAgain.ChunkEmbeddings)
}

func TestPreparedBufferedCommitCapturesStoredImagesOnce(t *testing.T) {
	b := newWriteBehindTestEngine(t, time.Hour, writeBehindTestOptions{wal: true, manualDrain: true})
	_, err := b.CreateNode(t.Context(), &Node{ID: "test:a", Properties: map[string]any{"v": int64(1)}})
	require.NoError(t, err)
	var reads atomic.Int64
	var observed []StoredEntityChange
	require.NoError(t, b.InitializeStoredEntityObserver("test", func(StoredEntitySnapshot) (StoredEntityObserver, error) {
		return func(event StoredEntityPublication) (func(), error) {
			observed = event.Changes
			return func() {}, nil
		}, nil
	}, storedReadTestBoundary{read: func(kind StoredEntityReadKind, id string, read func() error) error {
		if kind == StoredEntityNodePriorRead {
			reads.Add(1)
		}
		return read()
	}}))
	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.SetImplicit(true))
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: "test:a", Properties: map[string]any{"v": int64(2)}}, Policy: ClientNodeEdits}))
	p, err := tx.PrepareEntityCommit(context.Background(), EntityCommitRequest{LogicalID: "capture-once"})
	require.NoError(t, err)
	defer p.Abort()
	require.Equal(t, int64(1), reads.Load())
	public := p.Changes()
	require.Len(t, public, 1)
	public[0].AfterNode.Properties["v"] = int64(99)
	require.NoError(t, p.Commit(nil))
	require.Nil(t, tx.preparedEntityCommit, "closed transactions must release prepared image retention")
	require.Equal(t, int64(1), reads.Load(), "native continuation must reuse its immutable prepared image pairs")
	require.Len(t, observed, 1)
	require.Equal(t, int64(1), observed[0].BeforeNode.Properties["v"])
	require.Equal(t, int64(2), observed[0].AfterNode.Properties["v"])
	actual, err := b.GetNode(t.Context(), "test:a")
	require.NoError(t, err)
	require.Equal(t, int64(2), actual.Properties["v"])
}

func TestPreparedCountObserverRetainsPrivatePredecessor(t *testing.T) {
	for _, mode := range []string{"counts", "promoted", "read-error"} {
		t.Run(mode, func(t *testing.T) {
			b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = b.Close() })
			b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
			node := &Node{ID: "test:private", Properties: map[string]any{"text": "same", "history": []int64{42, 7}}, ChunkEmbeddings: chunkVectors(2, 64, 1), EmbedMeta: map[string]any{"chunk_count": 2}}
			_, err = b.CreateNode(t.Context(), node)
			require.NoError(t, err)
			var counts, reads atomic.Int64
			rejected := errors.New("prior boundary rejected")
			require.NoError(t, b.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
				return s.ObserveCounts(func(id string, n, e int64) (func(), error) {
					if id != "project-counts" || n != 0 || e != 0 {
						return nil, ErrInvalidData
					}
					return func() { counts.Add(1) }, nil
				}), nil
			}, storedReadTestBoundary{read: func(kind StoredEntityReadKind, id string, read func() error) error {
				if kind == StoredEntityNodePriorRead && id == string(node.ID) {
					reads.Add(1)
					if mode == "read-error" {
						return rejected
					}
				}
				return read()
			}}))
			tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
			require.NoError(t, err)
			defer tx.Rollback()
			require.NoError(t, tx.SetNamespace("test"))
			require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: node.ID, Properties: map[string]any{"text": "same", "history": []int64{42, 7}, "updated": true}}, Policy: ClientNodeEdits}))
			p, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "project-counts"})
			require.EqualValues(t, 1, reads.Load())
			if mode == "read-error" {
				require.ErrorIs(t, err, rejected)
				require.Nil(t, p)
				require.Zero(t, counts.Load())
				return
			}
			require.NoError(t, err)
			defer p.Abort()
			require.Same(t, &tx.operations[0].OldNode.ChunkEmbeddings[0][0], &p.changes[0].BeforeNode.ChunkEmbeddings[0][0], "count-only preparation should retain the private predecessor chunks")
			require.Same(t, tx.operations[0].OldNode, p.changes[0].BeforeNode, "count-only preparation makes no image of its own")
			require.Same(t, tx.operations[0].OldNode, p.operations[0].OldNode)
			require.Same(t, tx.operations[0].Node, p.changes[0].AfterNode)
			p.Operations()[0].OldNode.Properties["history"].([]int64)[0] = 111
			p.Changes()[0].BeforeNode.Properties["history"].([]int64)[0] = 222
			require.Equal(t, []int64{42, 7}, p.Operations()[0].OldNode.Properties["history"])
			require.Equal(t, []int64{42, 7}, p.Changes()[0].BeforeNode.Properties["history"])
			initial := p.Changes()
			initial[0].BeforeNode.ChunkEmbeddings[0][0] = -99
			require.Equal(t, node.ChunkEmbeddings, p.Changes()[0].BeforeNode.ChunkEmbeddings)
			var delivered StoredEntityPublication
			if mode == "promoted" {
				// Switch the publication registry after prepare without attempting the
				// installation barrier while this test itself holds a parked frame.
				b.updateStoredEntityOwners(func(next storedEntityObserverRegistry) {
					entry := next["test"]
					entry.countsOnly = false
					entry.observer = func(event StoredEntityPublication) (func(), error) { return func() { delivered = event }, nil }
					next["test"] = entry
				})
			}
			require.NoError(t, p.Commit(nil))
			if mode == "promoted" {
				require.Zero(t, counts.Load())
				require.Len(t, delivered.Changes, 1)
				delivered.Changes[0].BeforeNode.Properties["history"].([]int64)[1] = 333
				require.Equal(t, []int64{42, 7}, p.Operations()[0].OldNode.Properties["history"])
				require.Equal(t, node.ChunkEmbeddings, delivered.Changes[0].BeforeNode.ChunkEmbeddings)
				delivered.Changes[0].BeforeNode.ChunkEmbeddings[0][0] = -100
				require.Equal(t, node.ChunkEmbeddings, p.Operations()[0].OldNode.ChunkEmbeddings)
				delivered.Changes[0].AfterNode.ChunkEmbeddings[0][0] = -101
				require.Equal(t, node.ChunkEmbeddings[0][0], p.changes[0].BeforeNode.ChunkEmbeddings[0][0])
				require.Equal(t, node.ChunkEmbeddings[0][0], p.changes[0].AfterNode.ChunkEmbeddings[0][0])
			} else {
				require.EqualValues(t, 1, counts.Load())
			}
			require.Equal(t, node.ChunkEmbeddings, p.Changes()[0].BeforeNode.ChunkEmbeddings)
		})
	}
}

func TestPreparedCountObserverSharesOnlyPrivateVerifiedChunks(t *testing.T) {
	b, err := fixtureowner.TrackResult[*BadgerEngine](t, ErrStorageClosed)(NewBadgerEngine(t.TempDir()))
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close() })
	b.SetEmbeddingTextPolicy(EmbeddingTextPolicy{Include: []string{"text"}})
	node := &Node{ID: "test:count-chunks", Properties: map[string]any{"text": "same"}, ChunkEmbeddings: chunkVectors(60, 1024, 1), EmbedMeta: map[string]any{"chunk_count": 60}}
	_, err = b.CreateNode(t.Context(), node)
	require.NoError(t, err)
	require.NoError(t, b.InitializeStoredEntityObserver("test", func(s StoredEntitySnapshot) (StoredEntityObserver, error) {
		return s.ObserveCounts(func(_ string, _, _ int64) (func(), error) { return func() {}, nil }), nil
	}, nil))
	tx, err := b.BeginTransaction(t.Context(), OrdinaryBegin)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })
	require.NoError(t, tx.SetNamespace("test"))
	require.NoError(t, tx.UpdateGraphNode(t.Context(), NodeUpdateRequest{After: &Node{ID: node.ID, Properties: map[string]any{"text": "same", "flag": true}}, Policy: ClientNodeEdits}))
	p, err := tx.PrepareEntityCommit(t.Context(), EntityCommitRequest{LogicalID: "count-chunks"})
	require.NoError(t, err)
	defer p.Abort()
	require.True(t, p.countsOnly)
	require.Len(t, p.changes, 1)
	before := p.changes[0].BeforeNode.ChunkEmbeddings
	after := p.changes[0].AfterNode.ChunkEmbeddings
	require.Len(t, before, 60)
	require.Len(t, after, 60)
	require.Same(t, &before[0][0], &after[0][0], "only the private count capture shares verified vectors")
	want := node.ChunkEmbeddings[0][0]
	public := p.Changes()
	public[0].AfterNode.ChunkEmbeddings[0][0] = -1
	require.Equal(t, want, p.Changes()[0].AfterNode.ChunkEmbeddings[0][0])
	require.Equal(t, want, p.changes[0].BeforeNode.ChunkEmbeddings[0][0])
	require.Equal(t, want, p.changes[0].AfterNode.ChunkEmbeddings[0][0])
	require.Equal(t, want, tx.operations[0].OldNode.ChunkEmbeddings[0][0])
}
