package cypher

import (
	"strings"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const vectorDemandCall = "CALL db.index.vector.queryNodes('vectors', 12, [1.0, 5.0]) "

// A vector search reads its hits together and only as far as the statement uses
// them, no more of them than a page behind the call needs, and answers as it does
// over whole nodes.
func TestVectorProcedureReadsWhatTheStatementUses(t *testing.T) {
	const presence, whole = "presence", "whole"
	fixture := newDemandFixture(t)
	for _, tc := range []struct {
		name, statement, read string
		asked                 int
	}{
		{"score", vectorDemandCall + "YIELD score RETURN score", presence, 12},
		{"count", vectorDemandCall + "YIELD node RETURN count(node)", presence, 12},
		{"identity", vectorDemandCall + "YIELD node, score RETURN elementId(node) AS id, score", presence, 12},
		{"label test", vectorDemandCall + "YIELD node, score WHERE node:Article RETURN elementId(node) AS id, score", "properties ", 12},
		{"label in the list", vectorDemandCall + "YIELD node, score WHERE 'Article' IN labels(node) RETURN id(node) AS id, score", "properties ", 12},
		{"returned label test", vectorDemandCall + "YIELD node, score RETURN node:Note AS note, score", "properties ", 12},
		{"one property", vectorDemandCall + "YIELD node, score RETURN node.title AS title, score", "properties title", 12},
		{"property and label", vectorDemandCall + "YIELD node, score WHERE node:Article AND node.group = '2' RETURN node.title AS title, score", "properties group,title", 12},
		{"node", vectorDemandCall + "YIELD node, score RETURN node, score", whole, 12},
		{"later pattern", vectorDemandCall + "YIELD node MATCH (node)-[:NEXT]->(next) RETURN next.id AS id ORDER BY id", whole, 12},
		{"page", vectorDemandCall + "YIELD node, score RETURN node.title AS title, score LIMIT 3", "properties title", 3},
		{"later page by score", vectorDemandCall + "YIELD node, score RETURN node, score ORDER BY score DESC SKIP 2 LIMIT 3", whole, 5},
		{"page by a property", vectorDemandCall + "YIELD node, score RETURN node.title AS title, score ORDER BY title LIMIT 3", "properties title", 12},
		{"page of a filter", vectorDemandCall + "YIELD node, score WHERE node.group = '2' RETURN node.title AS title LIMIT 2", "properties group,title", 12},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want, err := fixture.reference.Execute(t.Context(), tc.statement, nil)
			require.NoError(t, err)
			require.NotEmpty(t, want.Rows)
			fixture.store.reads, fixture.store.asked, fixture.store.points = nil, 0, 0
			got, err := fixture.exec.Execute(t.Context(), tc.statement, nil)
			require.NoError(t, err)
			require.Equal(t, tc.read, strings.Join(fixture.store.reads, "|"))
			require.Equal(t, tc.asked, fixture.store.asked)
			if tc.name != "later pattern" { // which reads the neighbours
				require.Zero(t, fixture.store.points, "hits read alone")
			}
			require.Equal(t, want.Columns, got.Columns)
			require.Equal(t, demandRows(want), demandRows(got))
		})
	}
}

// A hit that is gone by the time it is read makes room for the next on a page, and
// a later search no longer finds it.
func TestVectorProcedurePageSkipsAGoneHit(t *testing.T) {
	fixture := newDemandFixture(t)
	statement := vectorDemandCall + "YIELD node, score RETURN elementId(node) AS id, score LIMIT 3"
	all, err := fixture.exec.Execute(t.Context(), vectorDemandCall+"YIELD node, score RETURN elementId(node) AS id, score", nil)
	require.NoError(t, err)
	require.Len(t, all.Rows, 12)
	_, local, _ := strings.Cut(strings.TrimPrefix(all.Rows[1][0].(string), "4:"), ":")
	fixture.store.onRead = func() {
		fixture.store.onRead = nil
		require.NoError(t, fixture.store.NamespacedEngine.DeleteNode(t.Context(), storage.NodeID(local)))
	}
	page, err := fixture.exec.Execute(t.Context(), statement, nil)
	require.NoError(t, err)
	require.Len(t, page.Rows, 3)
	fixture.store.reads = nil
	again, err := fixture.exec.Execute(t.Context(), statement, nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{all.Rows[0], all.Rows[2], all.Rows[3]}, again.Rows)
}
