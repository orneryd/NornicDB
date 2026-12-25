package cypher

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// neighbourCountCase is one count and the statement that lists what it counts.
type neighbourCountCase struct{ name, count, listing string }

var neighbourCountCases = []neighbourCountCase{
	{"label", "MATCH (t:Thing) RETURN count(t)", "MATCH (t:Thing) RETURN t.id"},
	{"label, count(*)", "MATCH (t:Thing) RETURN count(*)", "MATCH (t:Thing) RETURN t.id"},
	{"label of the written node", "MATCH (t:Extra) RETURN count(t)", "MATCH (t:Extra) RETURN t.id"},
	{"two labels", "MATCH (t:Thing:Old) RETURN count(t)", "MATCH (t:Thing:Old) RETURN t.id"},
	{"all nodes", "MATCH (t) RETURN count(t)", "MATCH (t) RETURN t.id"},
	{"COUNT subquery", "RETURN COUNT { (:Thing) }", "MATCH (t:Thing) RETURN t.id"},
	{"type", "MATCH ()-[r:KNOWS]->() RETURN count(r)", "MATCH ()-[r:KNOWS]->() RETURN elementId(r)"},
	{"any type", "MATCH ()-[r]->() RETURN count(r)", "MATCH ()-[r]->() RETURN elementId(r)"},
	{"undirected", "MATCH ()-[r:KNOWS]-() RETURN count(r)", "MATCH ()-[r:KNOWS]-() RETURN elementId(r)"},
	{"from a label", "MATCH (:Hub)-[r:KNOWS]->() RETURN count(r)", "MATCH (:Hub)-[r:KNOWS]->() RETURN elementId(r)"},
	{"to a label", "MATCH ()-[r:KNOWS]->(:Thing) RETURN count(r)", "MATCH ()-[r:KNOWS]->(:Thing) RETURN elementId(r)"},
	{"from the other label", "MATCH (:Thing)-[r:KNOWS]->() RETURN count(r)", "MATCH (:Thing)-[r:KNOWS]->() RETURN elementId(r)"},
}

// newNeighbourCounts returns two clients of one graph: a hub with four things
// and one other node as neighbours, and things without a relationship to it. The
// transaction reads through the probe.
func newNeighbourCounts(t *testing.T) (run func(exec *StorageExecutor, query string) [][]any, transaction, peer *StorageExecutor, probe *transactionScopedCountProbe) {
	t.Helper()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "neighbour_counts")
	probe = &transactionScopedCountProbe{NamespacedEngine: store}
	transaction, peer = NewStorageExecutor(probe), NewStorageExecutor(store)
	run = func(exec *StorageExecutor, query string) [][]any {
		t.Helper()
		result, err := exec.Execute(t.Context(), query, nil)
		require.NoError(t, err, query)
		return result.Rows
	}
	run(peer, "CREATE (h:Hub:Extra {id: 1}) WITH h UNWIND range(2, 5) AS i CREATE (h)-[:KNOWS]->(:Thing:Old {id: i})")
	run(peer, "MATCH (h:Hub) CREATE (h)-[:KNOWS]->(:Other:Old {id: 50})")
	run(peer, "UNWIND range(6, 40) AS i CREATE (:Thing:Old {id: i})")
	run(peer, "MATCH (a:Thing {id: 10}), (b:Thing {id: 11}) CREATE (a)-[:KNOWS]->(b)")
	run(transaction, "BEGIN")
	t.Cleanup(func() { _, _ = transaction.Execute(context.Background(), "ROLLBACK", nil) })
	run(transaction, "MATCH (h:Hub {id: 1}) RETURN h.id")
	return run, transaction, peer, probe
}

// Once a transaction has changed a node, it reads its relationships, and then
// the nodes at their other end, as last committed. Every count agrees with the
// rows of the same pattern, whatever others do to them (N152-1049).
func TestCountsAgreeWithRowsReadAsLastCommitted(t *testing.T) {
	const joined = "MATCH (h:Hub {id: 1}) CREATE (h)-[:KNOWS]->(:Thing {id: 99})"
	for _, c := range []struct {
		name          string
		before, after string // by the other client: before the own write, and after the own read of the relationships
		then          string // by the transaction itself, last
		things        int64
	}{
		{"neighbour changed", "", "MATCH (t:Thing {id: 3}) SET t.name = 'new'", "", 39},
		{"neighbour loses the label", "", "MATCH (t:Thing {id: 3}) REMOVE t:Thing", "", 38},
		{"neighbour gains the label", "", "MATCH (t:Other {id: 50}) SET t:Thing", "", 40},
		{"neighbour deleted", "", "MATCH (t:Thing {id: 3}) DETACH DELETE t", "", 38},
		{"neighbour created", joined, "", "", 40},
		{"no neighbour deleted", "", "MATCH (t:Thing {id: 30}) DETACH DELETE t", "", 39},
		{"relationship deleted", "", "MATCH (:Hub {id: 1})-[r:KNOWS]->({id: 3}) DELETE r", "", 39},
		{"relationship created", "", "MATCH (h:Hub {id: 1}), (t:Thing {id: 30}) CREATE (h)-[:KNOWS]->(t)", "", 39},
		{"written node loses a label", "MATCH (h:Hub {id: 1}) REMOVE h:Extra", "", "", 39},
		{"written node gains the label", "MATCH (h:Hub {id: 1}) SET h:Thing", "", "", 40},
		{"own change of a relationship created by others", "", joined, "MATCH (:Hub {id: 1})-[r:KNOWS]->({id: 99}) SET r.w = 1", 40},
		{"own delete of a relationship created by others", "", joined, "MATCH (:Hub {id: 1})-[r:KNOWS]->({id: 99}) DELETE r", 40},
		{"own delete of a neighbour created by others", "", joined, "MATCH (:Hub {id: 1})-[:KNOWS]->(t {id: 99}) DETACH DELETE t", 39},
		{"own delete of the written node", "", joined, "MATCH (h:Hub {id: 1}) DETACH DELETE h", 39},
		{"own create beside a deleted neighbour", "", "MATCH (t:Thing {id: 3}) DETACH DELETE t", "MATCH (h:Hub {id: 1}) CREATE (h)-[:KNOWS]->(:Thing {id: 98})", 39},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, shape := range neighbourCountCases {
				run, transaction, peer, _ := newNeighbourCounts(t)
				run(peer, "CREATE (:Another)")
				if c.before != "" {
					run(peer, c.before)
				}
				run(transaction, "MATCH (h:Hub {id: 1}) SET h.seen = true")
				run(transaction, "MATCH (:Hub {id: 1})-[:KNOWS]->(t) RETURN t.id")
				if c.after != "" {
					run(peer, c.after)
				}
				if c.then != "" {
					run(transaction, c.then)
				}
				count := run(transaction, shape.count)
				require.Equal(t, [][]any{{int64(len(run(transaction, shape.listing)))}}, count, shape.name)
				require.Equal(t, count, run(transaction, shape.count), "%s, counted again", shape.name)
				if shape.name == "label" {
					require.Equal(t, [][]any{{c.things}}, count)
				}
				_, _ = transaction.Execute(context.Background(), "ROLLBACK", nil)
			}
		})
	}
}

// Only a count that such nodes change leaves the counter. All others are still
// one counter read at the transaction's snapshot that reads no nodes, also in a
// transaction that has written and whose neighbours others have changed.
func TestCountsStayCounterServedBesideRowsReadAsLastCommitted(t *testing.T) {
	const byLabel, byType, fromLabel, toLabel = "MATCH (t:Thing) RETURN count(t)", "MATCH ()-[r:KNOWS]->() RETURN count(r)", "MATCH (:Hub)-[r:KNOWS]->() RETURN count(r)", "MATCH ()-[r:KNOWS]->(:Thing) RETURN count(r)"
	const otherLabel = "MATCH (t:Old) RETURN count(t)"
	for _, c := range []struct {
		name, peer string
		served     map[string]bool
	}{
		{"others change nodes that are no neighbours", "MATCH (t:Thing {id: 30}) DETACH DELETE t", map[string]bool{byLabel: true, otherLabel: true, byType: true, fromLabel: true, toLabel: true}},
		{"others change a property of a neighbour", "MATCH (t:Thing {id: 3}) SET t.name = 'new'", map[string]bool{byLabel: true, otherLabel: true, byType: true, fromLabel: true, toLabel: true}},
		{"others take the label from a neighbour", "MATCH (t:Thing {id: 3}) REMOVE t:Thing", map[string]bool{byLabel: false, otherLabel: true, byType: true, fromLabel: true, toLabel: false}},
		{"others give the written node a relationship", "MATCH (h:Hub {id: 1}), (t:Thing {id: 30}) CREATE (h)-[:KNOWS]->(t)", map[string]bool{byLabel: true, otherLabel: true, byType: true, fromLabel: false, toLabel: true}},
		{"others delete a neighbour", "MATCH (t:Thing {id: 3}) DETACH DELETE t", map[string]bool{byLabel: false, otherLabel: false, byType: false, fromLabel: false, toLabel: false}},
	} {
		for statement, served := range c.served {
			run, transaction, peer, probe := newNeighbourCounts(t)
			run(peer, "CREATE (:Another)")
			run(transaction, "MATCH (h:Hub {id: 1}) SET h.seen = true")
			run(transaction, "MATCH (:Hub {id: 1})-[:KNOWS]->(t) RETURN t.id")
			run(peer, c.peer)
			probe.countReads, probe.consumed = 0, 0
			_, accesses := transactionScopedCountReads(t, transaction, t.Context(), statement)
			if !served {
				require.Zero(t, probe.consumed, "%s: %s", c.name, statement)
				continue
			}
			require.Equal(t, 1, probe.countReads, "%s: %s", c.name, statement)
			require.Equal(t, 1, probe.consumed, "%s: %s", c.name, statement)
			require.NotEmpty(t, accesses)
			for _, access := range accesses {
				require.Contains(t, []string{profileKindNodeCountFromCountStore, profileKindRelationshipCountFromCountStore}, access.Kind, "%s: %s", c.name, statement)
			}
			_, _ = transaction.Execute(context.Background(), "ROLLBACK", nil)
		}
	}
}
