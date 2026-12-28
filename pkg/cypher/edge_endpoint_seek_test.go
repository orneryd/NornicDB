package cypher

import (
	"context"
	"fmt"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type endpointSeekProbe struct {
	*storedLinkAdjacencyProbe
	scans, streamed, adjacent int
	hidden                    storage.EdgeID
}

func (p *endpointSeekProbe) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	if p.hidden == id {
		return nil, storage.ErrNotFound
	}
	return p.NamespacedEngine.GetEdge(ctx, id)
}

func (p *endpointSeekProbe) StreamEdgesByType(ctx context.Context, typ string, visit func(*storage.Edge) error) error {
	p.scans++
	return p.NamespacedEngine.StreamEdgesByType(ctx, typ, func(r *storage.Edge) error { p.streamed++; return visit(r) })
}

func (p *endpointSeekProbe) ReadAdjacentEdges(ctx context.Context, q storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	edges, err := p.NamespacedEngine.ReadAdjacentEdges(ctx, q)
	p.adjacent += len(edges)
	return edges, err
}

func newEndpointSeekFixture(t testing.TB, noise int) (*StorageExecutor, *endpointSeekProbe) {
	t.Helper()
	f := newTraversalLabSeedFixture(t)
	for _, n := range []string{"heat", "team", "log", "reply"} {
		f.createNode(t, n, []string{"Person"}, map[string]any{"k": n})
	}
	edge := func(k, a, b, typ string) { f.createEdge(t, k, a, b, typ, map[string]any{"k": k}) }
	ref := func(id string) string { return string(storage.EdgeEndpointID(storage.EdgeID(id))) }
	edge("flash", "log", "heat", "SAYS")
	edge("bell", "reply", "heat", "SAYS")
	edge("early", "team", "heat", "VIEW")
	edge("crossed", "team", "heat", "VIEW")
	edge("glint", ref("flash"), ref("early"), "BACKS")
	edge("wake", ref("flash"), ref("crossed"), "BACKS")
	edge("bow", ref("bell"), ref("crossed"), "BACKS")
	edge("echo", ref("bell"), ref("glint"), "DISPUTES")
	edge("smear", "reply", ref("echo"), "FLAGS")
	for i := 0; i < noise; i++ {
		edge(fmt.Sprintf("a%d", i), ref("bell"), ref("crossed"), "BACKS")
	}
	f.createConstraints(t, "CREATE CONSTRAINT one_use FOR ()-[u:BACKS]-() REQUIRE u.k IS UNIQUE", "CREATE CONSTRAINT saying FOR ()-[s:SAYS]-() REQUIRE s.k IS UNIQUE", "CREATE CONSTRAINT flag FOR ()-[f:FLAGS]-() REQUIRE f.k IS UNIQUE")
	p := &endpointSeekProbe{storedLinkAdjacencyProbe: &storedLinkAdjacencyProbe{NamespacedEngine: f.store}}
	return NewStorageExecutor(p, QueryCachePolicy{MaxEntries: 0}), p
}

const endpointSeekQuery = "MATCH [s]-[r:BACKS {k:'glint'}]->[v] RETURN r.k,s.k,v.k"

func TestEdgeEndpointSeek(t *testing.T) {
	for _, noise := range []int{0, 128} {
		t.Run(fmt.Sprint(noise), func(t *testing.T) {
			forEachCypherParserSetting(t, func(t *testing.T) {
				exec, p := newEndpointSeekFixture(t, noise)
				hit := [][]any{{"glint", "flash", "early"}}
				for _, c := range []struct {
					query    string
					want     [][]any
					adjacent int
				}{
					{endpointSeekQuery, hit, 0},
					{"MATCH (m)-[r:FLAGS {k:'smear'}]->[z] RETURN m.k,z.k", [][]any{{"reply", "echo"}}, 0},
					{"MATCH [z]<-[r:FLAGS {k:'smear'}]-(m) RETURN m.k,z.k", [][]any{{"reply", "echo"}}, 0},
					{"MATCH [s]-[r:BACKS {k:'glint'}]-[v] RETURN s.k,v.k ORDER BY s.k", [][]any{{"early", "flash"}, {"flash", "early"}}, 0},
					{"MATCH [s]-[r:BACKS {k:'glint'}]->[v] WHERE v.k='crossed' RETURN r.k", nil, 0},
					{"MATCH [v]<-[r:BACKS {k:'glint'}]-[s] RETURN r.k,s.k,v.k", hit, 0},
					{"MATCH [s]-[r:BACKS]->[v] WHERE r.k='glint' RETURN r.k,s.k,v.k", hit, 0},
					{"MATCH [s]-[r:BACKS {k:'absent'}]->[v] RETURN r.k,s.k,v.k", nil, 0},
					{"MATCH [s]-[r:BACKS {k:'glint'}]->[v] MATCH [t]-[:DISPUTES]->[r] RETURN t.k,r.k,v.k", [][]any{{"bell", "glint", "early"}}, 1},
					{"MATCH [s]-[r:BACKS {k:'glint'}]->[v] MATCH [r]<-[:DISPUTES]-[t] RETURN t.k,r.k,v.k", [][]any{{"bell", "glint", "early"}}, 1},
					{"MATCH ()-[s:SAYS {k:'flash'}]->() MATCH [s]-[r:BACKS]->[v] RETURN s.k LIMIT 1", [][]any{{"flash"}}, 1},
					{"MATCH ()-[s:SAYS {k:'flash'}]->() MATCH [v]<-[r:BACKS]-[s] RETURN s.k LIMIT 1", [][]any{{"flash"}}, 1},
					{"MATCH ()-[s:SAYS {k:'flash'}]->() MATCH [v]<-[r:BACKS]-[s] WHERE r.k <> 'glint' RETURN v.k LIMIT 1", [][]any{{"crossed"}}, 2},
					{"MATCH ()-[s:SAYS {k:'flash'}]->() MATCH [v]<-[r:BACKS]-[s] RETURN r.k ORDER BY r.k DESC LIMIT 1", [][]any{{"wake"}}, 2},
				} {
					t.Run(c.query, func(t *testing.T) {
						for i := 0; i < 2; i++ {
							p.lookupHandled, p.adjacent, p.scans, p.streamed = 0, 0, 0, 0
							res, err := exec.Execute(t.Context(), c.query, nil)
							require.NoError(t, err)
							if c.want == nil {
								require.Empty(t, res.Rows)
							} else {
								require.Equal(t, c.want, res.Rows)
							}
							t.Logf("handled=%d adjacent=%d scans=%d streamed=%d", p.lookupHandled, p.adjacent, p.scans, p.streamed)
							require.Equal(t, 1, p.lookupHandled)
							require.Zero(t, p.scans)
							require.Equal(t, c.adjacent, p.adjacent)
						}
					})
				}
			})
		})
	}
}

func TestEdgeEndpointSeekVisibility(t *testing.T) {
	forEachCypherParserSetting(t, func(t *testing.T) {
		exec, p := newEndpointSeekFixture(t, 0)
		for _, id := range []storage.EdgeID{"flash", "early"} {
			p.hidden = id
			res, err := exec.Execute(t.Context(), endpointSeekQuery, nil)
			require.NoError(t, err)
			require.Empty(t, res.Rows)
		}
		p.hidden = ""
		const query = "MATCH ()-[s:SAYS {k:'flash'}]->() MATCH [v]<-[r:BACKS]-[s] RETURN v.k LIMIT 1"
		res, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		first := res.Rows[0][0].(string)
		p.hidden = storage.EdgeID(first)
		p.adjacent = 0
		res, err = exec.Execute(t.Context(), query, nil)
		require.NoError(t, err)
		require.Len(t, res.Rows, 1)
		require.ElementsMatch(t, []any{"early", "crossed"}, []any{first, res.Rows[0][0]})
		require.Equal(t, 3, p.adjacent, "one rejected candidate, then both neighbors")
	})
}

func BenchmarkEdgeEndpointSeek(b *testing.B) {
	exec, p := newEndpointSeekFixture(b, 128)
	_, err := exec.Execute(b.Context(), endpointSeekQuery, nil)
	require.NoError(b, err)
	p.streamed, p.lookupHandled = 0, 0
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		res, err := exec.Execute(b.Context(), endpointSeekQuery, nil)
		if err != nil || len(res.Rows) != 1 {
			b.Fatalf("result %v, err %v", res, err)
		}
	}
	b.ReportMetric(float64(p.streamed)/float64(b.N), "streamed/op")
	b.ReportMetric(float64(p.lookupHandled)/float64(b.N), "lookups/op")
}
