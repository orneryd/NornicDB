package cypher

import (
	"context"
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestSchemaVisualizationVirtualNodeIsNotAPersistedMutationSource reproduces
// whether the mutation-source guard treats a db.schema.visualization virtual
// storage.Node as a persisted entity. The virtual node has a negative ID
// produced by the schema factory; it never existed in storage. A SET value
// derived from it must remain a valid query.
func TestSchemaVisualizationVirtualNodeIsNotAPersistedMutationSource(t *testing.T) {
	ctx := context.Background()
	exec, store := newTestExecutor(t)
	_, err := exec.Execute(ctx, "CREATE (:Person {id:'p'}), (:Target {id:'t', copy:'unset'})", nil)
	require.NoError(t, err)

	viz, err := exec.Execute(ctx, "CALL db.schema.visualization()", nil)
	require.NoError(t, err)
	require.Len(t, viz.Rows, 1)
	virtualNodes, ok := viz.Rows[0][0].([]*storage.Node)
	require.True(t, ok)
	personVirtual := (*storage.Node)(nil)
	for _, node := range virtualNodes {
		if len(node.Labels) == 1 && node.Labels[0] == "Person" {
			personVirtual = node
		}
	}
	require.NotNil(t, personVirtual)
	require.Equal(t, storage.NodeID("-1"), personVirtual.ID)
	_, persistedErr := store.GetNode(ctx, personVirtual.ID)
	require.ErrorIs(t, persistedErr, storage.ErrNotFound, "the virtual node ID is not persisted")

	const query = "CALL db.schema.visualization() YIELD nodes UNWIND nodes AS v WITH v WHERE v.name='Person' MATCH(m:Target) SET m.copy=v.name RETURN m.copy"
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"Person"}}, result.Rows)

	copied, err := exec.Execute(ctx, "MATCH (m:Target) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"Person"}}, copied.Rows)
}

// TestSchemaVisualizationVirtualEdgeIsNotAPersistedMutationSource reproduces
// the same case for the virtual relationship list.
func TestSchemaVisualizationVirtualEdgeIsNotAPersistedMutationSource(t *testing.T) {
	ctx := context.Background()
	exec, store := newTestExecutor(t)
	_, err := exec.Execute(ctx, "CREATE (p:Person {id:'p'}), (t:Target {id:'t', copy:'unset'}), (p)-[:LINK]->(t)", nil)
	require.NoError(t, err)

	viz, err := exec.Execute(ctx, "CALL db.schema.visualization()", nil)
	require.NoError(t, err)
	require.Len(t, viz.Rows, 1)
	virtualEdges, ok := viz.Rows[0][1].([]*storage.Edge)
	require.True(t, ok)
	linkVirtual := (*storage.Edge)(nil)
	for _, edge := range virtualEdges {
		if edge.Type == "LINK" {
			linkVirtual = edge
		}
	}
	require.NotNil(t, linkVirtual)
	require.Equal(t, "LINK", linkVirtual.Properties["name"])
	require.True(t, strings.HasPrefix(string(linkVirtual.ID), "-"), "virtual edge IDs are negative: %q", linkVirtual.ID)
	_, persistedErr := store.GetEdge(ctx, linkVirtual.ID)
	require.ErrorIs(t, persistedErr, storage.ErrNotFound, "the virtual edge ID is not persisted")

	const query = "CALL db.schema.visualization() YIELD relationships UNWIND relationships AS v WITH v WHERE v.name='LINK' MATCH(m:Target) SET m.copy=v.name RETURN m.copy"
	result, err := exec.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"LINK"}}, result.Rows)

	copied, err := exec.Execute(ctx, "MATCH (m:Target) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"LINK"}}, copied.Rows)
}

// TestPersistedNegativeIDNodeStaleSourceStillConflicts is the negative control:
// a real persisted node whose NodeID is "-1" must still reject a SET value
// derived from a stale snapshot image of it, so a later fix cannot simply skip
// negative-looking IDs.
func TestPersistedNegativeIDNodeStaleSourceStillConflicts(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := store.CreateNode(ctx, &storage.Node{
		ID:         "-1",
		Labels:     []string{"Source"},
		Properties: map[string]interface{}{"x": int64(0)},
	})
	require.NoError(t, err)
	_, err = setup.Execute(ctx, "CREATE (:Doc {id:'m', copy:-1})", nil)
	require.NoError(t, err)

	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	observed, err := writer.Execute(ctx, "MATCH (n:Source) RETURN n, n.x", nil)
	require.NoError(t, err)
	require.Len(t, observed.Rows, 1)
	boundNode, ok := observed.Rows[0][0].(*storage.Node)
	require.True(t, ok)
	require.Equal(t, storage.NodeID("-1"), boundNode.ID, "the real persisted node is bound under NodeID -1")
	require.Equal(t, int64(0), observed.Rows[0][1])

	_, err = writer.Execute(ctx, "MATCH (n:Source), (m:Doc {id:'m'}) SET m.copy = n.x", nil)
	require.NoError(t, err)

	holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
	_, err = holder.Execute(ctx, "MATCH (n:Source) SET n.x = 1", nil)
	require.NoError(t, err)
	_, err = holder.Execute(ctx, "COMMIT", nil)
	require.NoError(t, err)

	_, commitErr := writer.Execute(ctx, "COMMIT", nil)
	require.ErrorIs(t, commitErr, storage.ErrConflict, "a stale value read of a persisted NodeID -1 must still conflict")
	_, _ = writer.Execute(ctx, "ROLLBACK", nil)

	preserved, err := setup.Execute(ctx, "MATCH (m:Doc {id:'m'}) RETURN m.copy", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(-1)}}, preserved.Rows)
}

// Virtual values can still be selected using a real node's snapshot data.
// Excluding the synthetic ID must not drop the real selection dependency.
func TestVirtualValueAliasRetainsRealSelectionDependency(t *testing.T) {
	ctx := context.Background()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "CREATE (:Person), (:Selector {flag:1}), (:Target {copy:'unset'})", nil)
	require.NoError(t, err)
	query := `MATCH (p:Selector), (m:Target)
CALL db.schema.visualization() YIELD nodes
UNWIND nodes AS v WITH p, m, v WHERE v.name='Person'
WITH m, CASE WHEN p.flag=1 THEN v ELSE null END AS src
SET m.copy=src.name RETURN m.copy`
	positive, err := setup.Execute(ctx, query, nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"Person"}}, positive.Rows)
	_, err = setup.Execute(ctx, "MATCH (m:Target) SET m.copy='unset'", nil)
	require.NoError(t, err)
	writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
	before, err := writer.Execute(ctx, "MATCH (p:Selector) RETURN p.flag", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{int64(1)}}, before.Rows)
	_, err = setup.Execute(ctx, "MATCH (p:Selector) SET p.flag=0", nil)
	require.NoError(t, err)
	requireStaleSourceWriteRejected(t, ctx, setup, writer, query, "MATCH (m:Target) RETURN m.copy")
	after, err := setup.Execute(ctx, "MATCH (m:Target), (p:Selector) RETURN m.copy, p.flag", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"unset", int64(0)}}, after.Rows)
}

// A synthetic ID can equal an unrelated stored entity's ID. Its spelling or
// existence must not turn a schema value into that entity's dependency.
func TestVirtualSchemaIDsDoNotObserveCollidingStoredEntities(t *testing.T) {
	for _, relationship := range []bool{false, true} {
		name := "node"
		if relationship {
			name = "relationship"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			store, setup := newMergeRaceStore(t)
			_, err := setup.Execute(ctx, "CREATE (p:Person)-[:LINK]->(m:Target {copy:'unset'})", nil)
			require.NoError(t, err)
			read := "MATCH (n:Z) RETURN n.x"
			change := "MATCH (n:Z) SET n.x=1"
			query := "CALL db.schema.visualization() YIELD nodes UNWIND nodes AS v WITH v WHERE v.name='Person' MATCH(m:Target) SET m.copy=v.name RETURN m.copy"
			want := "Person"
			if relationship {
				people, e := store.GetNodesByLabel(ctx, "Person")
				require.NoError(t, e)
				targets, e := store.GetNodesByLabel(ctx, "Target")
				require.NoError(t, e)
				require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "-3", StartNode: people[0].ID, EndNode: targets[0].ID, Type: "UNRELATED", Properties: map[string]any{"x": int64(0)}}))
				read = "MATCH ()-[r:UNRELATED]->() RETURN r.x"
				change = "MATCH ()-[r:UNRELATED]->() SET r.x=1"
				query = "CALL db.schema.visualization() YIELD relationships UNWIND relationships AS v WITH v WHERE v.name='LINK' MATCH(m:Target) SET m.copy=v.name RETURN m.copy"
				want = "LINK"
			} else {
				_, err = store.CreateNode(ctx, &storage.Node{ID: "-1", Labels: []string{"Z"}, Properties: map[string]any{"x": int64(0)}})
				require.NoError(t, err)
			}
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			before, err := writer.Execute(ctx, read, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(0)}}, before.Rows)
			_, err = setup.Execute(ctx, change, nil)
			require.NoError(t, err)
			result, err := writer.Execute(ctx, query, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{want}}, result.Rows)
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err, "a computed schema value must not observe the unrelated colliding entity")
			peer, err := setup.Execute(ctx, read, nil)
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{int64(1)}}, peer.Rows)
		})
	}
}
