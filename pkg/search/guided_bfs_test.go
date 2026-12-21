package search

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type countingWalk struct {
	storage.Engine
	expansions int
}

func (w *countingWalk) ReadAdjacentEdges(ctx context.Context, r storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	w.expansions++
	return w.Engine.ReadAdjacentEdges(ctx, r)
}

func guidedFork(t testing.TB, fanout, dimensions int) *countingWalk {
	t.Helper()
	base := storage.NewMemoryEngine()
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	db := storage.NewNamespacedEngine(base, "test")
	node := func(id storage.NodeID, v []float32) {
		v = append(v, make([]float32, dimensions-len(v))...)
		_, err := db.CreateNode(t.Context(), &storage.Node{ID: id, ChunkEmbeddings: [][]float32{v}, Properties: map[string]any{"content": string(id)}})
		require.NoError(t, err)
	}
	link := func(id storage.EdgeID, from, to storage.NodeID) {
		require.NoError(t, db.CreateEdge(t.Context(), &storage.Edge{ID: id, StartNode: from, EndNode: to, Type: "NEXT", Properties: map[string]any{"validFrom": "2026-01-01", "validTo": "2026-02-01"}}))
	}
	node("root", []float32{0, 1})
	node("target", []float32{1, 0})
	for i := 0; i < fanout; i++ {
		id := storage.NodeID(fmt.Sprintf("branch%02d", i))
		v := []float32{0, 1}
		if i == fanout-1 {
			v = []float32{1, 0}
		}
		node(id, v)
		link(storage.EdgeID(id), "root", id)
		if i == fanout-1 {
			link("finish", id, "target")
		} else {
			link(storage.EdgeID("cycle"+id), id, "root")
		}
	}
	return &countingWalk{Engine: db}
}

func TestGuidedBreadthFirst(t *testing.T) {
	t.Setenv(guidedEnv, "1")
	db := guidedFork(t, 5, 2)
	g, err := ParseGuidedTraversal(map[string]any{"type": "NEXT", "startId": "4:test:root", "width": 1, "maxDepth": 3}, 2)
	require.NoError(t, err)
	hits := []SearchResult{{ID: "target"}, {ID: "branch01"}, {ID: "root"}}
	q := []float32{1, 0}
	got, err := g.selectPath(t.Context(), db, hits, q, 60)
	require.NoError(t, err)
	require.Equal(t, []SearchResult{hits[1], hits[0]}, got)
	require.Equal(t, 2, db.expansions)
	got, err = g.selectPath(t.Context(), db, hits, nil, 60)
	require.NoError(t, err)
	require.Equal(t, []SearchResult{hits[1]}, got)
	g.direction = storage.AdjacentIncoming
	g.start = "target"
	got, err = g.selectPath(t.Context(), db, hits, q, 60)
	require.NoError(t, err)
	require.Equal(t, []SearchResult{hits[2]}, got)
	g.direction = storage.AdjacentBoth
	g.at, _ = storage.CoerceTemporalTime("2026-02-01")
	got, err = g.selectPath(t.Context(), db, hits, q, 60)
	require.NoError(t, err)
	require.Empty(t, got)
	g.at, _ = storage.CoerceTemporalTime("2026-01-01")
	g.start = "root"
	g.depth = 1
	got, err = g.selectPath(t.Context(), db, []SearchResult{{ID: "branch01", Relationship: &storage.Edge{ID: "branch01"}}, hits[1], hits[0]}, q, 60)
	require.NoError(t, err)
	require.Len(t, got, 2)
	require.NotNil(t, got[0].Relationship)
	require.Nil(t, got[1].Relationship)
}

func TestGuidedRelationships(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	engine := relationshipTestEngine(t)
	svc := startRelationshipService(t, engine, (&countingEmbed{}).embed, nil)
	waitRelationshipVectors(t, svc, 2)
	opts := DefaultSearchOptions()
	opts.Limit = 1
	opts.Relationships = true
	var err error
	opts.Guided, err = ParseGuidedTraversal(map[string]any{"type": "CITES", "startId": "a", "maxDepth": 1}, opts.Limit)
	require.NoError(t, err)
	for _, call := range []SearchQueryFunc{svc.SearchRelationships, svc.Search} {
		resp, err := call(t.Context(), "zephyrine", nil, opts)
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		require.Equal(t, storage.EdgeID("r1"), resp.Results[0].Relationship.ID)
	}
}

func BenchmarkGuidedBFS(b *testing.B) {
	for _, d := range []int{2, 1024} {
		b.Run(fmt.Sprintf("d%d", d), func(b *testing.B) { benchmarkGuidedFork(b, d) })
	}
}
func benchmarkGuidedFork(b *testing.B, dimensions int) {
	b.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "20000")
	db := guidedFork(b, 32, dimensions)
	svc := NewService(db, dimensions, nil)
	b.Cleanup(func() { require.NoError(b, svc.Close()) })
	require.NoError(b, svc.BuildIndexes(b.Context()))
	hits := []SearchResult{{ID: "target"}}
	for _, tc := range []struct {
		name  string
		width int
		q     []float32
		count int
	}{
		{"all", 32, nil, 1}, {"bounded", 1, nil, 0}, {"indexed", 1, []float32{1, 0}, 1}, {"semantic", 1, []float32{1, 0}, 1}, {"misleading", 1, []float32{0, 1}, 0},
	} {
		b.Run(tc.name, func(b *testing.B) {
			g := GuidedTraversal{last: "NEXT", start: "root", depth: 2, width: tc.width, pool: 100, limit: 1}
			if tc.name == "indexed" {
				g.index = svc
			}
			if tc.q != nil {
				tc.q = append(tc.q, make([]float32, dimensions-len(tc.q))...)
			}
			db.expansions = 0
			b.ReportAllocs()
			for b.Loop() {
				got, err := g.selectPath(b.Context(), db, hits, tc.q, 60)
				if err != nil || len(got) != tc.count {
					b.Fatalf("got %v err %v", got, err)
				}
			}
			b.ReportMetric(float64(db.expansions)/float64(b.N), "expansions/op")
		})
	}
}

func TestGuidedPublicSemanticSearch(t *testing.T) {
	t.Setenv(guidedEnv, "true")
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "20000")
	db := guidedFork(t, 5, 2)
	svc := NewService(db, 2, nil)
	t.Cleanup(func() { require.NoError(t, svc.Close()) })
	require.NoError(t, svc.BuildIndexes(t.Context()))
	opts := DefaultSearchOptions()
	opts.Limit = 1
	var err error
	opts.Guided, err = ParseGuidedTraversal(map[string]any{"type": "NEXT", "startId": "root", "maxDepth": 2, "width": 1}, 1)
	require.NoError(t, err)
	opts.Where = func(ctx context.Context, n *storage.Node) (bool, error) { return n.ID == "target", nil }
	for _, tc := range []struct {
		q []float32
		n int
	}{{nil, 0}, {[]float32{1, 0}, 1}, {nil, 0}} {
		res, err := svc.Search(t.Context(), "target", tc.q, opts)
		require.NoError(t, err)
		require.Len(t, res.Results, tc.n)
		if tc.n > 0 {
			require.Equal(t, "target", res.Results[0].ID)
		}
	}

	// The chunk pipeline also uses the indexed scorer, without retaining
	// the service or its embedding on the caller's reusable options.
	resp, err := SearchTextChunks(t.Context(), "target", opts, nil,
		func(context.Context, string) ([]float32, error) { return []float32{1, 0}, nil }, svc.Search)
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	require.Equal(t, "target", resp.Results[0].ID)
	require.Nil(t, opts.Guided.chunks)
	require.Nil(t, opts.Guided.index)
}
