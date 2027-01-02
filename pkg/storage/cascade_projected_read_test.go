package storage

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCascadeIndexProjectionSkipsPayloadIndexedOnlyOnAnotherType(t *testing.T) {
	b := relationshipUniqueRetentionEngine(t)
	ctx := t.Context()
	const edgeCount = 16
	for i := range edgeCount {
		require.NoError(t, b.CreateEdge(ctx, &Edge{ID: EdgeID(fmt.Sprintf("test:e%d", i)), StartNode: "test:a", EndNode: "test:b", Type: "T", Properties: map[string]any{"k": []int64{int64(i), 9}, "text": fmt.Sprintf("owned-%d", i), "bytes": []byte{byte(i), 7}, "payload": strings.Repeat("x", 512<<10)}}))
	}
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "T", []string{"k", "text", "bytes"}))
	require.NoError(t, b.BuildRelationshipPropertyEqualityIndex(ctx, "test", "U", []string{"payload"}))
	tx, err := b.BeginTransaction(ctx, OrdinaryBegin)
	require.NoError(t, err)
	defer tx.Rollback()
	require.NoError(t, tx.SetNamespace("test"))
	expected := make(map[EdgeID]map[string]any, edgeCount)
	for i := range edgeCount {
		id := EdgeID(fmt.Sprintf("test:e%d", i))
		stored, err := tx.GetEdge(ctx, id)
		require.NoError(t, err)
		expected[id] = map[string]any{"k": stored.Properties["k"], "text": stored.Properties["text"], "bytes": stored.Properties["bytes"]}
	}
	incident, err := tx.IncidentEdges(ctx, "test:a")
	require.NoError(t, err)
	require.Len(t, incident, edgeCount)
	for _, edge := range incident {
		require.Len(t, edge.Properties["payload"].(string), 512<<10, "public incidence keeps full bodies")
		require.Equal(t, expected[edge.ID]["k"], edge.Properties["k"])
	}
	require.NoError(t, tx.DeleteGraphNode(ctx, "test:a", CascadeEdges))
	measurement := testing.Benchmark(func(bench *testing.B) {
		bench.ReportAllocs()
		for range bench.N {
			images, release, err := tx.prepareCascadeIndexProjection(ctx, tx.operations, false)
			require.NoError(bench, err)
			release()
			// Inspect every image after all subsequent physical reads reused scratch.
			for id, want := range expected {
				require.Equal(bench, want, images.indexImage(id).Properties)
			}
		}
	})
	// Physical-read scratch is allocated once per projection, then reused.
	// A decoded 512KiB payload per relationship exceeds this generous bound.
	// This measures allocation ownership, not latency.
	require.Less(t, measurement.AllocedBytesPerOp()/edgeCount, int64(128<<10))
	require.NoError(t, tx.Commit())
	index := b.relationshipUniqueIndexes.entries[relationshipUniqueIndexKey{"test", "T", relationshipPropertyKey([]string{"k", "text", "bytes"})}]
	for _, want := range expected {
		ids, err := index.index.LookupFull(ctx, want["k"], want["text"], want["bytes"])
		require.NoError(t, err)
		require.Empty(t, ids)
	}
}
