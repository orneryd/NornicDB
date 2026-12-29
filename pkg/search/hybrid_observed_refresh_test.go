package search

import (
	"context"
	"github.com/orneryd/nornicdb/pkg/embeddingutil"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type observedRefreshEngine struct {
	*snapshotReadSpy
	observed  int
	afterRead func()
}

func (e *observedRefreshEngine) SearchNodeProjectionOwner() (storage.Engine, bool) { return e, true }

func (e *observedRefreshEngine) SearchNodeReadOwner() storage.Engine { return e }
func (e *observedRefreshEngine) ReadSearchNode(ctx context.Context, id storage.NodeID) (*storage.Node, storage.ChunkVectorObservation, error) {
	e.observed++
	n, c, err := storage.ReadSearchNodeThrough(ctx, e.Engine, id)
	if e.afterRead != nil {
		e.afterRead()
	}
	return n, c, err
}

func TestHybridObservedRefresh(t *testing.T) {
	mem := testfixture.Own(t, testfixture.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	base := storage.NewNamespacedEngine(mem, "test")
	engine := &observedRefreshEngine{snapshotReadSpy: newSnapshotReadSpy(base)}
	s := NewService(engine, 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.FixVectorDimensions()
	n := &storage.Node{ID: "doc", ChunkEmbeddings: [][]float32{{2, 0}, {0, 3}}, Properties: map[string]any{"title": "old"}}
	id, err := engine.CreateNode(t.Context(), n)
	require.NoError(t, err)
	require.NoError(t, s.RefreshNode(t.Context(), id))
	n.Properties["title"] = "new"
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
	require.NoError(t, s.RefreshNode(t.Context(), id))
	doc, ok := indexedWords(s.fulltext(), string(id))
	require.True(t, ok)
	require.Contains(t, doc, "new")
	n.ChunkEmbeddings[0] = []float32{3, 0}
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
	require.NoError(t, s.RefreshNode(t.Context(), id))
	got, ok := s.getVectorForCypher(nodeMainVectorKey(string(id)))
	require.True(t, ok)
	require.Equal(t, []float32{3, 0}, got, "equal cosine directions must preserve distinct raw magnitudes")
	n.ChunkEmbeddings[0][1] = math.Float32frombits(0x80000000)
	require.NoError(t, engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
	require.NoError(t, s.RefreshNode(t.Context(), id))
	got, ok = s.getVectorForCypher(nodeMainVectorKey(string(id)))
	require.True(t, ok)
	require.Equal(t, uint32(0x80000000), math.Float32bits(got[1]), "raw coordinates preserve the sign of zero")
	require.Equal(t, 4, engine.observed)
	require.Zero(t, engine.Full.Load())
}

func TestObservedChunksDoNotMaskOtherVectorChanges(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	s := NewService(store, 2, nil)
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.FixVectorDimensions()
	n := &storage.Node{ID: "doc", ChunkEmbeddings: [][]float32{{2, 0}}, NamedEmbeddings: map[string][]float32{"old": {0, 3}}, Properties: map[string]any{"coordinates": []float64{2, 3}}}
	id, err := store.CreateNode(t.Context(), n)
	require.NoError(t, err)
	require.NoError(t, s.RefreshNode(t.Context(), id))
	n.NamedEmbeddings = map[string][]float32{"new": {4, 5}}
	delete(n.Properties, "coordinates")
	require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
	require.NoError(t, s.RefreshNode(t.Context(), id))
	_, found := s.getVectorForCypher(nodeNamedVectorKey(string(id), "old"))
	require.False(t, found)
	_, found = s.getVectorForCypher(nodePropertyVectorKey(string(id), "coordinates"))
	require.False(t, found)
	got, found := s.getVectorForCypher(nodeNamedVectorKey(string(id), "new"))
	require.True(t, found)
	require.Equal(t, []float32{4, 5}, got)
	got, found = s.getVectorForCypher(nodeMainVectorKey(string(id)))
	require.True(t, found)
	require.Equal(t, []float32{2, 0}, got)
}

// A custom temporal gate may inspect the complete image. Embedding an
// observation-aware engine does not opt its decorator in to partial reads.
type fullTemporalRefreshEngine struct {
	*observedRefreshEngine
}

func (e *fullTemporalRefreshEngine) IsCurrentTemporalNode(ctx context.Context, n *storage.Node, asOf time.Time) (bool, error) {
	return len(n.ChunkEmbeddings) > 0, nil
}

func TestCustomTemporalRefreshKeepsWholeImage(t *testing.T) {
	for _, vectorOn := range []bool{true, false} {
		mem := testfixture.Own(t, testfixture.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
		spy := &observedRefreshEngine{snapshotReadSpy: newSnapshotReadSpy(storage.NewNamespacedEngine(mem, "test"))}
		e := &fullTemporalRefreshEngine{spy}
		s := NewService(e, 2, nil)
		t.Cleanup(func() { require.NoError(t, s.Close()) })
		s.SetIndexFlags(true, vectorOn)
		s.FixVectorDimensions()
		id, err := e.CreateNode(t.Context(), &storage.Node{ID: "doc", Properties: map[string]any{"title": "visible"}, ChunkEmbeddings: [][]float32{{1, 0}}})
		require.NoError(t, err)
		require.NoError(t, s.RefreshNode(t.Context(), id))
		doc, ok := indexedWords(s.fulltext(), string(id))
		require.True(t, ok)
		require.Contains(t, doc, "visible")
		require.Equal(t, 1, int(spy.Full.Load()))
		require.Zero(t, spy.observed)
	}
}

func TestHybridRefreshRereadsLatestVectorsWhenBuildStartsDuringRead(t *testing.T) {
	gate := newNodeSnapshotGateEngine(t)
	engine := &observedRefreshEngine{snapshotReadSpy: newSnapshotReadSpy(gate)}
	s := buildWriteService(t, engine, "", "v2", nil)
	t.Cleanup(func() { gate.open(); require.NoError(t, s.Close()) })
	n := &storage.Node{ID: "test:source", Properties: map[string]any{"text": "remember"}, ChunkEmbeddings: [][]float32{{2, 0, 0}}}
	id, err := engine.CreateNode(t.Context(), n)
	require.NoError(t, err)
	done := make(chan error, 1)
	engine.afterRead = func() {
		// Advance only storage. The build snapshot observes the intermediate value,
		// while the initial refresh read still owns the preceding pinned image.
		// An ID-based queued refresh rereads the authoritative value at drain.
		n.ChunkEmbeddings = [][]float32{{0, 3, 0}}
		require.NoError(t, engine.Engine.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
		go func() { done <- s.BuildIndexes(t.Context()) }()
		select {
		case <-gate.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("build failed to enter snapshot")
		}
	}
	require.NoError(t, s.RefreshNode(t.Context(), id))
	require.Equal(t, 1, engine.observed)
	require.Zero(t, engine.Full.Load())
	gate.open()
	require.NoError(t, <-done)
	got, found := s.getVectorForCypher(nodeMainVectorKey(string(id)))
	require.True(t, found)
	require.Equal(t, []float32{0, 3, 0}, got, "the queued identity follows current storage, never the outdated pinned image")
	stored, err := engine.Engine.GetNode(t.Context(), id)
	require.NoError(t, err)
	require.Equal(t, stored.ChunkEmbeddings[0], got)
}

// A label-only update can exceed metadata capacity while every coordinate
// still matches. Withdrawal must remove the old membership; the next admitted
// refresh can reinstall it from the same storage values.
func TestObservedRefreshRechecksBudgetAndCarriesChunkSpans(t *testing.T) {
	store := newNamespacedMemoryEngine(t)
	s := NewService(store, 2, &ServiceOptions{MetadataMemoryMaxBytes: 100})
	t.Cleanup(func() { require.NoError(t, s.Close()) })
	s.SetIndexFlags(false, true)
	n := &storage.Node{ID: "a", Labels: []string{"D"}, ChunkEmbeddings: [][]float32{{2, 0}}, EmbedMeta: map[string]any{"chunk_count": 1, "chunk_spans": []any{[]any{0, "body", 0, 4}}}, Properties: map[string]any{"body": "text"}}
	id, err := store.CreateNode(t.Context(), n)
	require.NoError(t, err)
	require.NoError(t, s.RefreshNode(t.Context(), id))
	require.NoError(t, s.RefreshNode(t.Context(), id))
	require.Equal(t, []embeddingutil.ChunkSpan{{Chunk: 0, Property: "body", Start: 0, End: 4}}, s.nodeChunkSpans[string(id)])
	n.Labels = []string{strings.Repeat("L", 100)}
	require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
	require.ErrorIs(t, s.RefreshNode(t.Context(), id), ErrIndexMemoryBudgetExceeded)
	_, ok := s.getVectorForCypher(nodeMainVectorKey(string(id)))
	require.False(t, ok)
	n.Labels = []string{"D"}
	require.NoError(t, store.UpdateNode(t.Context(), storage.NodeUpdateRequest{After: n}))
	require.NoError(t, s.RefreshNode(t.Context(), id))
	v, ok := s.getVectorForCypher(nodeMainVectorKey(string(id)))
	require.True(t, ok)
	require.Equal(t, []float32{2, 0}, v)
}
