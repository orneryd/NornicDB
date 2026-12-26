package edgelink_test

import (
	"github.com/orneryd/nornicdb/pkg/cypher"
	"github.com/orneryd/nornicdb/pkg/edgelink"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestCypherRelationshipEndpoints(t *testing.T) {
	ctx, g := t.Context(), graph(t)
	exec := cypher.NewStorageExecutor(g)
	_, err := exec.Execute(ctx, "CREATE CONSTRAINT one_successor FOR ()-[r:NEXT]->() REQUIRE MAX COUNT 1", nil)
	require.NoError(t, err)
	l := edgelink.Link{ID: "step", From: "first", To: "second", Type: "NEXT", Properties: map[string]any{"weight": int64(7)}}
	require.NoError(t, l.Create(ctx, g))
	l.ID = "duplicate"
	require.Error(t, l.Create(ctx, g))
	r, err := exec.Execute(ctx, "MATCH (a:Event)-[p:NEXT]->(b:Event) RETURN p.sourceEdgeId AS source, p.targetEdgeId AS target", nil)
	require.NoError(t, err)
	require.Empty(t, r.Rows)
	r, err = exec.Execute(ctx, "MATCH EDGE(a)-[p:NEXT]->EDGE(b) RETURN p.weight AS weight", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(7)}}, r.Rows)
}
