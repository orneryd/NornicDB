package adminimport

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/stretchr/testify/require"
)

func TestNeo4jCSVRoundTripMixedPropertyTypes(t *testing.T) {
	ctx := context.Background()
	source := newRoundTripSource(t)
	exec := cypher.NewStorageExecutor(source)
	_, err := exec.Execute(ctx, `CREATE
        (a:Item {uid:'a', code:7, flag:true, payload:['x', 'y'], common:1}),
        (b:Item {uid:'b', code:'007', flag:'yes', payload:'x', common:2}),
        (c:Item {uid:'c', common:3}),
        (a)-[:LINK {uid:'one', code:8}]->(b),
        (b)-[:LINK {uid:'two', code:'008'}]->(c)`, nil)
	require.NoError(t, err)
	restored, outDir := roundTripNeo4jCSVWithOptions(t, source, Neo4jCSVExportOptions{}, Options{})
	dest := cypher.NewStorageExecutor(restored)
	for _, query := range []string{
		"MATCH (n:Item) RETURN n.uid, n.code, n.flag, n.payload, n.common ORDER BY n.uid",
		"MATCH (a)-[r:LINK]->(b) RETURN r.uid, r.code, a.uid, b.uid ORDER BY r.uid",
	} {
		before, err := exec.Execute(ctx, query, nil)
		require.NoError(t, err, query)
		after, err := dest.Execute(ctx, query, nil)
		require.NoError(t, err, query)
		require.Equal(t, before.Rows, after.Rows, query)
	}

	// Reusing an output directory must not mix the old partitions with the
	// replacement export or leave previously exported relationships behind.
	replacement := newRoundTripSource(t)
	_, err = cypher.NewStorageExecutor(replacement).Execute(ctx, "CREATE (:Item {uid:'replacement', code:9})", nil)
	require.NoError(t, err)
	require.NoError(t, ExportNeo4jCSV(replacement, Neo4jCSVExportOptions{OutputDir: outDir}))
	nodeSources, relSources, err := DiscoverNeo4jCSVSources(outDir, Options{})
	require.NoError(t, err)
	require.Len(t, nodeSources, 1)
	require.Empty(t, relSources)
	imported := importNeo4jCSVPackage(t, Options{}, nodeSources, relSources)
	result, err := cypher.NewStorageExecutor(imported).Execute(ctx, "MATCH (n) RETURN n.uid, n.code", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{"replacement", int64(9)}}, result.Rows)
}
