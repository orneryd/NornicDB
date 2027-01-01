package cypher

import (
	"context"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// indexReadWriters are statements that write what they have read by an index:
// one for each way of reading it.
var indexReadWriters = map[string]string{
	"range":             "MATCH (n:Item) WHERE n.p >= 10 AND n.p < 20 WITH count(n) AS c CREATE (:Result {c: c})",
	"range, written":    "MATCH (n:Item) WHERE n.p >= 10 AND n.p < 20 SET n.seen = 1",
	"not null":          "MATCH (n:Item) WHERE n.p IS NOT NULL WITH count(n) AS c CREATE (:Result {c: c})",
	"order":             "MATCH (n:Item) WHERE n.p >= 10 WITH n ORDER BY n.p, n.id LIMIT 5 WITH collect(n.id) AS c CREATE (:Result {c: c})",
	"order, descending": "MATCH (n:Item) WHERE n.p < 20 WITH n ORDER BY n.p DESC, n.id LIMIT 5 WITH collect(n.id) AS c CREATE (:Result {c: c})",
	"counted":           "MATCH (c:Counter) SET c.n = COUNT { MATCH (n:Item) WHERE n.p >= 10 AND n.p < 20 }",
	"exists":            "MATCH (c:Counter) SET c.n = EXISTS { MATCH (n:Item) WHERE n.p >= 10 AND n.p < 20 }",
	"collected":         "MATCH (c:Counter) SET c.n = COLLECT { MATCH (n:Item) WHERE n.p >= 10 AND n.p < 20 RETURN n.id }",
	"counted, not null": "MATCH (c:Counter) SET c.n = COUNT { MATCH (n:Item) WHERE n.p IS NOT NULL }",
	"with lookups":      "MATCH (n:Item) MATCH (o:Other {id: n.id}) WITH n, o ORDER BY n.p LIMIT 5 SET o.seen = 1",
	"order, not null":   "MATCH (n:Item) WHERE n.p IS NOT NULL WITH n ORDER BY n.p LIMIT 5 WITH collect(n.id) AS c CREATE (:Result {c: c})",
}

// indexReadPeers are what another client commits: node 12 has p = 12 and lies
// in the range, node 30 does not.
var indexReadPeers = map[string]string{
	"nothing":            "",
	"inserted inside":    "CREATE (:Item {id: 900, p: 11})",
	"moved in":           "MATCH (n:Item {id: 30}) SET n.p = 11",
	"moved out":          "MATCH (n:Item {id: 12}) SET n.p = 30",
	"moved within":       "MATCH (n:Item {id: 12}) SET n.p = 11",
	"deleted inside":     "MATCH (n:Item {id: 12}) DETACH DELETE n",
	"relabelled in":      "MATCH (n:Spare {id: 800}) SET n:Item",
	"relabelled out":     "MATCH (n:Item {id: 12}) REMOVE n:Item",
	"changed inside":     "MATCH (n:Item {id: 12}) SET n.other = 1",
	"changed outside":    "MATCH (n:Item {id: 30}) SET n.other = 1",
	"inserted outside":   "CREATE (:Item {id: 901, p: 35})",
	"another label made": "CREATE (:Scratch {id: 2})",
}

// indexReadOutcomes is what happens to the transaction. The key is "way of
// reading | what the peer commits | when | what the transaction has written
// before".
func indexReadOutcomes(t *testing.T) map[string]string {
	outcomes := map[string]string{}
	var mu sync.Mutex
	t.Run("ways", func(t *testing.T) {
		for way, statement := range indexReadWriters {
			t.Run(way, func(t *testing.T) {
				t.Parallel()
				found := indexReadOutcomesOf(t, way, statement)
				mu.Lock()
				defer mu.Unlock()
				maps.Copy(outcomes, found)
			})
		}
	})
	return outcomes
}

func indexReadOutcomesOf(t *testing.T, way, statement string) map[string]string {
	w := newIndexReadWorld(t, storage.BadgerOptions{})
	w.must(w.auto, "CREATE CONSTRAINT key_k FOR (k:Key) REQUIRE k.k IS UNIQUE", nil)
	w.others(1200)
	written := w.begin()
	w.must(written, "CREATE (:Scratch {id: 9})", nil)
	require.NotContains(t, w.operators(written, "MATCH (n:Item) WHERE n.p >= 10 AND n.p < 20 RETURN n.id", nil), "NodeByLabelScan", "the outcomes are to be those of the index")
	w.must(written, "ROLLBACK", nil)
	outcomes := map[string]string{}
	for change, peer := range indexReadPeers {
		for _, when := range []string{"before the read", "after the read"} {
			for _, before := range []string{"nothing", "another label", "a node of others, a commit since", "a MERGE of a newer node"} {
				w.must(w.auto, "MATCH (n) WHERE n.bare IS NULL DETACH DELETE n", nil)
				w.must(w.auto, "UNWIND range(0, 39) AS i CREATE (:Item {id: i, p: i}) CREATE (:Spare {id: 800 + i, p: 11}) CREATE (:Other {id: i})", nil)
				w.must(w.auto, "CREATE (:Counter {n: -1})-[:NEXT]->(:Scratch {id: 0})", nil)
				tx := w.begin()
				switch before {
				case "another label":
					w.must(tx, "CREATE (:Scratch {id: 1})", nil)
				case "a node of others, a commit since":
					w.must(tx, "MATCH (s:Scratch {id: 0}) SET s.x = 1", nil)
					w.must(w.auto, "CREATE (:Scratch {id: 3})", nil)
				case "a MERGE of a newer node":
					w.must(tx, "MATCH (c:Counter) RETURN c.n", nil)
					w.must(w.auto, "CREATE (:Key {k: 1})", nil)
					if _, err := w.ask(tx, "MERGE (k:Key {k: 1}) ON MATCH SET k.x = 1", nil); err != nil {
						_, _ = w.ask(tx, "ROLLBACK", nil)
						outcomes[fmt.Sprintf("%s | %s | %s | %s", way, change, when, before)] = "the MERGE is refused"
						continue
					}
				}
				if peer != "" && when == "before the read" {
					w.must(w.auto, peer, nil)
				}
				_, err := w.ask(tx, statement, nil)
				at := "statement"
				waits := ""
				if err == nil && peer != "" && when == "after the read" {
					// The transaction may hold a lock that the peer needs.
					short, cancel := context.WithTimeout(w.ctx, 400*time.Millisecond)
					if _, blocked := w.auto.Execute(short, peer, nil); blocked != nil {
						waits = ", the peer waits"
					}
					cancel()
				}
				if err == nil {
					at = "COMMIT"
					_, err = w.ask(tx, "COMMIT", nil)
				}
				outcome := "committed"
				if err != nil {
					_, _ = w.ask(tx, "ROLLBACK", nil)
					kind := "error"
					if strings.Contains(strings.ToLower(err.Error()), "conflict") {
						kind = "conflict"
					}
					outcome = kind + " at " + at
				} else if rows := w.must(w.auto, "MATCH (r:Result) RETURN r.c", nil); rows != "" {
					outcome += " " + rows
				} else {
					outcome += " " + w.must(w.auto, "MATCH (n) WHERE n.seen = 1 RETURN count(n)", nil) + " seen, counter " + w.must(w.auto, "MATCH (c:Counter) RETURN c.n", nil)
				}
				outcomes[fmt.Sprintf("%s | %s | %s | %s", way, change, when, before)] = outcome + waits
			}
		}
	}
	return outcomes
}

// A transaction that has read by an index and writes ends as it did when the
// label was read: a writer inside what it read is noticed, or not, as before.
func TestTransactionIndexReadOutcomes(t *testing.T) {
	outcomes := indexReadOutcomes(t)
	keys := make([]string, 0, len(outcomes))
	for key := range outcomes {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var listed strings.Builder
	for _, key := range keys {
		fmt.Fprintf(&listed, "%s = %s\n", key, outcomes[key])
	}
	const golden = "testdata/transaction_index_outcomes.txt"
	want, err := os.ReadFile(golden)
	if err != nil {
		fmt.Print("OUTCOMES\n" + strings.ReplaceAll(listed.String(), "\n", "\nOUT ") + "\n")
	}
	require.NoError(t, err)
	require.Equal(t, strings.ReplaceAll(string(want), "\r\n", "\n"), listed.String())
}
