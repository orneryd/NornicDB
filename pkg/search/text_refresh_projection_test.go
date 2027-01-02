package search

import (
	"context"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/internal/testfixture/storagefault"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// snapshotReadSpy counts full reads and preserves the wrapped store's snapshot capability.
type snapshotReadSpy struct {
	*storagefault.NodeReadSpy
	storage.ReadSnapshotter
}

type snapshotTestEngine interface {
	storage.Engine
	storage.ReadSnapshotter
}

func newSnapshotReadSpy(engine snapshotTestEngine) *snapshotReadSpy {
	return &snapshotReadSpy{NodeReadSpy: &storagefault.NodeReadSpy{Engine: engine}, ReadSnapshotter: engine}
}

// Implement the storage refresh contracts directly so a full node read cannot
// silently pass as an embedding-free query on a wrapped engine.
type textRefreshProjectionEngine struct {
	*snapshotReadSpy
	queryReads  int
	beforeQuery func()
}

func (e *textRefreshProjectionEngine) SearchNodeProjectionOwner() (storage.Engine, bool) {
	return e, true
}

func (e *textRefreshProjectionEngine) GetQueryNode(ctx context.Context, id storage.NodeID) (*storage.Node, error) {
	e.queryReads++
	n, err := e.Engine.(storage.QueryNodeReader).GetQueryNode(ctx, id)
	if n != nil {
		n.ChunkEmbeddings = nil
	}
	if e.beforeQuery != nil {
		e.beforeQuery()
	}
	return n, err
}

func TestTextRefreshQueuesAFullImageWhenBuildStartsDuringRead(t *testing.T) {
	gate := newNodeSnapshotGateEngine(t)
	engine := &textRefreshProjectionEngine{snapshotReadSpy: newSnapshotReadSpy(gate)}
	s := buildWriteService(t, engine, "", "v2", nil)
	t.Cleanup(func() { gate.open(); require.NoError(t, s.Close()) })
	s.SetIndexFlags(true, false)
	id, err := engine.CreateNode(t.Context(), &storage.Node{ID: "test:source", Properties: map[string]any{"title": "remember"}, ChunkEmbeddings: [][]float32{{0, 1, 0}}})
	require.NoError(t, err)
	done := make(chan error, 1)
	engine.beforeQuery = func() {
		go func() { done <- s.BuildIndexes(t.Context()) }()
		select {
		case <-gate.entered:
		case <-time.After(10 * time.Second):
			t.Fatal("build failed to enter snapshot")
		}
	}
	require.NoError(t, s.RefreshNode(t.Context(), id))
	require.Equal(t, 1, engine.queryReads)
	require.Equal(t, 1, int(engine.Full.Load()), "the build queue must receive complete inputs")
	gate.open()
	require.NoError(t, <-done)
	text, found := indexedWords(s.fulltext(), string(id))
	require.True(t, found)
	require.Contains(t, text, "remember")
}

type textRefreshAnalyzer struct {
	Analyzer
	beforeAnalyze func()
}

func (a textRefreshAnalyzer) Analyze(text string) []string {
	a.beforeAnalyze()
	return a.Analyzer.Analyze(text)
}

func TestRefreshReadsOnlyTheEnabledIndexInputs(t *testing.T) {
	for _, tc := range []struct {
		name                                string
		autoDimensions                      bool
		enableDuringRead                    bool
		enableDuringAnalysis                bool
		wantQueries, wantWhole, wantVectors int
	}{
		{name: "text only", wantQueries: 1},
		{name: "auto dimensions need authoritative vectors", autoDimensions: true, wantWhole: 1},
		{name: "vectors enabled during read", enableDuringRead: true, wantQueries: 1, wantWhole: 1, wantVectors: 1},
		{name: "vectors enabled during analysis", enableDuringAnalysis: true, wantQueries: 1, wantWhole: 1, wantVectors: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base := testfixture.Own(t, testfixture.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
			engine := &textRefreshProjectionEngine{snapshotReadSpy: newSnapshotReadSpy(storage.NewNamespacedEngine(base, "test"))}
			s := NewService(engine, 2, nil)
			t.Cleanup(func() { require.NoError(t, s.Close()) })
			if !tc.autoDimensions {
				s.FixVectorDimensions()
			}
			s.SetIndexFlags(true, false)
			id, err := engine.CreateNode(t.Context(), &storage.Node{ID: "source", Properties: map[string]any{"content": "source content"}, ChunkEmbeddings: [][]float32{{0, 1}}})
			require.NoError(t, err)
			enableVectors := func() { s.SetIndexFlags(true, true) }
			if tc.enableDuringRead {
				engine.beforeQuery = enableVectors
			}
			if tc.enableDuringAnalysis {
				s.fulltext().(*FulltextIndexV2).analyzer = textRefreshAnalyzer{Analyzer: normalizeAnalyzer(s.bm25Analyzer), beforeAnalyze: enableVectors}
			}
			require.NoError(t, s.RefreshNode(t.Context(), id))
			require.Equal(t, tc.wantQueries, engine.queryReads)
			require.Equal(t, tc.wantWhole, int(engine.Full.Load()))
			text, found := indexedWords(s.fulltext(), string(id))
			require.True(t, found)
			require.Contains(t, text, "content source")
			require.Equal(t, tc.wantVectors, s.EmbeddingCount())
		})
	}
}

// BenchmarkTextOnlyRefresh measures a warm full-text refresh of a node
// carrying 1 MiB of unchanged chunks. Each iteration issues the public
// refresh, including the storage read and index mutation.
func BenchmarkTextOnlyRefresh(b *testing.B) { benchmarkRefreshChunks(b, false, true) }

// BenchmarkHybridRefresh compares the public refresh on a complete stored
// image with the same refresh using a pinned observation on warm reads.
func BenchmarkHybridRefresh(b *testing.B) {
	b.Run("full", func(b *testing.B) { benchmarkRefreshChunks(b, true, false) })
	b.Run("observed", func(b *testing.B) { benchmarkRefreshChunks(b, true, true) })
}

func benchmarkRefreshChunks(b *testing.B, hybrid, observed bool) {
	engine := testfixture.Own(b, testfixture.Track(b, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	store := storage.NewNamespacedEngine(engine, "bench")
	var reader storage.Engine = store
	if !observed {
		reader = &struct{ *storage.NamespacedEngine }{store}
	}
	s := NewService(reader, 2048, nil)
	b.Cleanup(func() { require.NoError(b, s.Close()) })
	s.FixVectorDimensions()
	s.SetIndexFlags(true, hybrid)
	chunks := make([][]float32, 128)
	for i := range chunks {
		chunks[i] = make([]float32, 2048)
		chunks[i][i] = 1
	}
	id, err := store.CreateNode(b.Context(), &storage.Node{
		ID: "source", Labels: []string{"Doc"}, Properties: map[string]any{"content": "searchable source"},
		ChunkEmbeddings: chunks,
	})
	require.NoError(b, err)
	_, err = store.GetNode(b.Context(), id)
	require.NoError(b, err)
	require.NoError(b, s.RefreshNode(b.Context(), id))
	b.ReportAllocs()
	for b.Loop() {
		if err := s.RefreshNode(b.Context(), id); err != nil {
			b.Fatal(err)
		}
	}
}
