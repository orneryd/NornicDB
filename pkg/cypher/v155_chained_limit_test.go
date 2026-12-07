package cypher

import (
	"context"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// Unlike boundedPathWorkEngine, this probe forwards every request field and
// preserves adjacency order; it counts the canonical reads without sorting.
type v155ChainReadProbe struct {
	storage.Engine
	reads int
}

func (p *v155ChainReadProbe) ReadAdjacentEdges(ctx context.Context, request storage.AdjacentEdgeRead) ([]*storage.Edge, error) {
	p.reads++
	return p.Engine.ReadAdjacentEdges(ctx, request)
}

func TestV155ChainedLimitStopsAdmittedFullPaths(t *testing.T) {
	seeded, ctx := newLabelledTraversalBenchmark(t)
	probe := &v155ChainReadProbe{Engine: seeded.getStorage(ctx)}
	exec := NewStorageExecutor(probe, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	const pattern = "MATCH p=(r:Root {id:1})<-[:A]-(c:Child)<-[:B]-(l:Leaf) RETURN p"
	limited, err := exec.Execute(ctx, pattern+" LIMIT 10", nil)
	require.NoError(t, err)
	require.Len(t, limited.Rows, 10)
	limitedReads := probe.reads
	require.LessOrEqual(t, limitedReads, 3, "ten paths fit the first admitted22-leaf branch; do not expand every branch")
	for _, row := range limited.Rows {
		path, ok := row[0].(map[string]interface{})
		require.True(t, ok)
		nodes, edges, hasNodes, hasEdges := pathValueParts(path)
		require.True(t, hasNodes && hasEdges)
		require.Len(t, nodes, 3)
		require.Len(t, edges, 2)
		for i, edge := range edges {
			e, ok := edge.(*storage.Edge)
			require.True(t, ok)
			from := nodes[i+1].(*storage.Node)
			to := nodes[i].(*storage.Node)
			require.Equal(t, from.ID, e.StartNode)
			require.Equal(t, to.ID, e.EndNode)
		}
		require.Equal(t, traversalBenchLeafText, nodes[2].(*storage.Node).Properties["text"])
	}
	probe.reads = 0
	all, err := exec.Execute(ctx, pattern, nil)
	require.NoError(t, err)
	require.Len(t, all.Rows, 352)
	require.Greater(t, probe.reads, limitedReads)
	probe.reads = 0
	empty, err := exec.Execute(ctx, pattern+" LIMIT 0", nil)
	require.NoError(t, err)
	require.Empty(t, empty.Rows)
	require.Zero(t, probe.reads)

	prefix := strings.TrimSuffix(pattern, " RETURN p")
	for _, c := range []struct {
		name, query string
		rows        int
		minimum     int64
		ordered     bool
	}{
		{"later_filter", prefix + " WHERE l.id>330 RETURN p LIMIT 10", 10, 331, false},
		{"later_with_filter", prefix + " WITH p,l WHERE l.id>330 RETURN p LIMIT 10", 10, 331, false},
		{"ordered_full_path", prefix + " RETURN p ORDER BY l.id DESC LIMIT 10", 10, 343, true},
		{"inline_endpoint", "MATCH p=(r:Root {id:1})<-[:A]-(c:Child)<-[:B]-(l:Leaf {id:352}) RETURN p LIMIT 10", 1, 352, false},
		{"bound_interior", "MATCH (c:Child {id:16}) WITH c MATCH p=(r:Root {id:1})<-[:A]-(c)<-[:B]-(l:Leaf) RETURN p LIMIT 10", 10, 331, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			result, err := exec.Execute(ctx, c.query, nil)
			require.NoError(t, err)
			require.Len(t, result.Rows, c.rows)
			seen := make(map[int64]bool)
			for i, row := range result.Rows {
				image, ok := row[0].(map[string]interface{})
				require.True(t, ok)
				nodes, _, _, _ := pathValueParts(image)
				require.Len(t, nodes, 3)
				leaf, ok := nodes[2].(*storage.Node)
				require.True(t, ok)
				id, ok := leaf.Properties["id"].(int64)
				require.True(t, ok)
				require.GreaterOrEqual(t, id, c.minimum)
				require.LessOrEqual(t, id, int64(352))
				require.False(t, seen[id])
				seen[id] = true
				require.Equal(t, traversalBenchLeafText, leaf.Properties["text"])
				if c.ordered {
					require.Equal(t, int64(352-i), id)
				}
			}
		})
	}
	_, err = seeded.Execute(ctx, "BEGIN", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = seeded.Execute(context.Background(), "ROLLBACK", nil) })
	snapshot, err := seeded.Execute(ctx, pattern+" LIMIT 10", nil)
	require.NoError(t, err)
	require.Len(t, snapshot.Rows, 10)
	_, err = seeded.Execute(ctx, "ROLLBACK", nil)
	require.NoError(t, err)
}
