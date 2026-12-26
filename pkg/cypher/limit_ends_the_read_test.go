package cypher

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/internal/queryprofile"
	"github.com/orneryd/nornicdb/pkg/config"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// readCounters is an observer that counts what a statement reads, by kind of read.
type readCounters struct {
	mu       sync.Mutex
	counters map[string]*queryprofile.ReadCounter
}

func (r *readCounters) WithLifetime(lifetime, _ context.Context) context.Context {
	return queryprofile.WithObserver(lifetime, r)
}

func (*readCounters) UnobservedRead(context.Context, string, string) {}

func (r *readCounters) Access(_ context.Context, kind, _ string) *queryprofile.ReadCounter {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.counters[kind] == nil {
		r.counters[kind] = &queryprofile.ReadCounter{}
	}
	return r.counters[kind]
}

func (r *readCounters) scanned() (nodes int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, kind := range []string{queryprofile.KindNodeByLabelScan, queryprofile.KindAllNodesScan} {
		if counter := r.counters[kind]; counter != nil {
			_, hits := counter.Values()
			nodes += hits
		}
	}
	return nodes
}

// limitedReadStore holds 60 nodes :L with q from 1 to 60, each with a relationship to a
// node :T with the same q, two nodes :A, and no index.
func limitedReadStore(t *testing.T) *StorageExecutor {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{
		"UNWIND range(1, 60) AS i CREATE (:L {q: i, s: 'w', key: 'k' + toString(i)})-[:R]->(:T {q: i})",
		"CREATE (:A {id: 1}), (:A {id: 2})",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

// The LIMIT behind a MATCH ends its read, however the statement hands it on: with a
// parameter in the condition, behind OPTIONAL MATCH, and before the WHERE of a WITH.
func TestLimitEndsTheReadOfTheNodes(t *testing.T) {
	params := map[string]interface{}{"x": int64(0), "y": int64(20), "w": "w", "l": int64(5), "k": int64(2), "id": int64(1), "ids": []interface{}{int64(1), int64(2)}}
	for _, test := range []struct {
		statement string
		rows      int
		read      int64 // at most
	}{
		{"MATCH (n:L) WHERE n.q > 0 RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.q > $x RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.s = $w RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.s = 'w' AND n.q > $x RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n) WHERE n.q > $x RETURN n.q LIMIT 5", 5, 7},
		{"MATCH (n:L) WHERE n.q > $x RETURN n.key SKIP $k LIMIT $l", 5, 7},
		{"MATCH (n:L) WHERE n.q > $x WITH n LIMIT 5 RETURN n.key", 5, 5},
		{"MATCH (n:L) WHERE n.q > $x WITH n LIMIT 5 SET n.done = 1 RETURN n.key", 5, 5},
		{"MERGE (a:A {id: $id}) WITH a MATCH (n:L) WHERE n.q > $x RETURN n.key LIMIT 5", 5, 7},
		{"UNWIND $ids AS i MATCH (n:L) WHERE n.q > $x RETURN i, n.key LIMIT 5", 5, 10},
		{"OPTIONAL MATCH (n:L) RETURN n.key LIMIT 5", 5, 5},
		{"OPTIONAL MATCH (n:L) WHERE n.q > 0 RETURN n.key LIMIT 5", 5, 5},
		{"OPTIONAL MATCH (n:L) WHERE n.q > $x RETURN n.key LIMIT 5", 5, 5},
		{"OPTIONAL MATCH (n:L) RETURN n.key SKIP $k LIMIT $l", 5, 7},
		{"OPTIONAL MATCH (n:L) WITH n LIMIT 5 RETURN n.key", 5, 5},
		{"OPTIONAL MATCH (n:L)-[:R]->(m:T) RETURN m.q LIMIT 5", 5, 5},
		{"MATCH (a:A) OPTIONAL MATCH (n:L) WHERE n.q > 0 RETURN a.id, n.key LIMIT 5", 5, 12},
		{"MATCH (n:L) WITH n LIMIT 5 WHERE n.q > 0 RETURN n.key", 5, 5},
		{"MATCH (n:L) WITH n SKIP 2 LIMIT 5 WHERE n.q > $x RETURN n.key", 5, 7},
		{"MATCH (n:L) WITH n.key AS key LIMIT 5 WHERE key IS NOT NULL RETURN key", 5, 5},
		{"MATCH (n:L) WHERE n.q > $x WITH n LIMIT 5 WHERE n.s = $w RETURN n.key", 5, 5},
		{"OPTIONAL MATCH (n:L) WITH n LIMIT 5 WHERE n.q > $x RETURN n.key", 5, 5},
	} {
		for name, parser := range map[string]func() func(){"ordinary": config.WithNornicParser, "ANTLR": config.WithANTLRParser} {
			t.Run(name+"/"+test.statement, func(t *testing.T) {
				defer parser()()
				exec := limitedReadStore(t)
				reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
				result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), test.statement, params)
				require.NoError(t, err)
				require.Len(t, result.Rows, test.rows)
				require.LessOrEqual(t, reads.scanned(), test.read, "nodes read for the LIMIT")
			})
		}
	}
}

// A LIMIT never costs a row: what the read hands on and the statement refuses
// afterwards does not count.
func TestLimitReturnsEveryRowThereIs(t *testing.T) {
	params := map[string]interface{}{"x": int64(0), "y": int64(20), "last": int64(58), "none": int64(99), "p": 0.5, "zero": int64(0), "ids": []interface{}{int64(1), int64(2)}}
	for _, test := range []struct {
		statement string
		rows      int
	}{
		{"MATCH (n:L) WHERE n.q > $last RETURN n.key LIMIT 5", 2},
		{"MATCH (n:L) WHERE n.q > $none RETURN n.key LIMIT 5", 0},
		{"MATCH p = (n:L) WHERE n.q > 20 AND length(p) = 0 RETURN n.key LIMIT 5", 5},
		{"MATCH p = (n:L) WHERE n.q > $y AND length(p) = 0 RETURN n.key LIMIT 5", 5},
		{"MATCH (n:L) WHERE rand() < 0.5 RETURN n.key LIMIT 5", 5},
		{"MATCH (n:L) WHERE rand() < $p RETURN n.key LIMIT 5", 5},
		{"OPTIONAL MATCH (n:L) WHERE rand() < $p RETURN n.key LIMIT 5", 5},
		{"UNWIND $ids AS i MATCH (n:L) WHERE n.q > $last RETURN i, n.key LIMIT 5", 4},
		{"UNWIND $ids AS i MATCH (n:L) WHERE n.q > $last + i RETURN i, n.key LIMIT 5", 1},
		{"WITH $last AS y MATCH (n:L) WHERE n.q > y RETURN n.key LIMIT 5", 2},
		{"OPTIONAL MATCH (n:L) WHERE n.q > $none RETURN n.key LIMIT 5", 1},
		{"MATCH (a:A) OPTIONAL MATCH (n:L) WHERE n.q > $none RETURN a.id, n.key LIMIT 5", 2},
		{"MATCH (a:A) OPTIONAL MATCH (n:L) WHERE n.q > $last RETURN a.id, n.key LIMIT 3", 3},
		{"MATCH (a:A) OPTIONAL MATCH (n:L) WHERE n.q > $last RETURN a.id, n.key SKIP 3 LIMIT 5", 1},
		{"OPTIONAL MATCH (n:L) RETURN n.key LIMIT $zero", 0},
		{"OPTIONAL MATCH (n:L) RETURN count(n) LIMIT 5", 1},
		{"MATCH (n:L) WITH n LIMIT 5 WHERE n.q > $none RETURN n.key", 0},
		{"MATCH (n:L) WITH n ORDER BY n.q LIMIT 5 WHERE n.q > 3 RETURN n.key", 2},
		{"MATCH (n:L) WITH n ORDER BY n.q DESC SKIP 1 LIMIT 5 WHERE n.q > $last RETURN n.key", 1},
		{"MATCH (n:L) WITH n WHERE n.q > $last RETURN n.key LIMIT 5", 2},
		{"MATCH (n:L) WITH count(n) AS c LIMIT 5 WHERE c = 60 RETURN c", 1},
		{"MATCH (n:L) WITH DISTINCT n.s AS s LIMIT 5 WHERE s = 'w' RETURN s", 1},
		{"MATCH (n:L) WITH n LIMIT $zero WHERE n.q > 0 RETURN n.key", 0},
	} {
		t.Run(test.statement, func(t *testing.T) {
			exec := limitedReadStore(t)
			for range 5 { // rand() is another one each time
				result, err := exec.Execute(t.Context(), test.statement, params)
				require.NoError(t, err)
				require.Len(t, result.Rows, test.rows)
			}
		})
	}
	exec := limitedReadStore(t)
	for statement, passed := range map[string]func(q int64) bool{
		"MATCH (n:L) WITH n LIMIT 30 WHERE n.q % 2 = 0 RETURN n.q AS q": func(q int64) bool { return q%2 == 0 },
		"MATCH (n:L) WHERE n.q > $y RETURN n.q AS q LIMIT 30":           func(q int64) bool { return q > 20 },
	} {
		result, err := exec.Execute(t.Context(), statement, params)
		require.NoError(t, err)
		require.LessOrEqual(t, len(result.Rows), 30)
		require.NotEmpty(t, result.Rows)
		for _, row := range result.Rows {
			require.True(t, passed(row[0].(int64)), "%s: %v", statement, row)
		}
	}
}

// The window of an ordered index read counts only what has passed the whole WHERE too.
func TestOrderedLimitReturnsEveryRowThereIs(t *testing.T) {
	exec := limitedReadStore(t)
	_, err := exec.Execute(t.Context(), "CREATE INDEX FOR (n:L) ON (n.q)", nil)
	require.NoError(t, err)
	params := map[string]interface{}{"x": int64(0), "y": int64(20), "p": 0.5}
	for range 5 {
		for _, statement := range []string{
			"MATCH (n:L) WHERE n.q > 0 AND rand() < 0.5 RETURN n.q ORDER BY n.q LIMIT 5", "MATCH (n:L) WHERE n.q > $x AND rand() < $p RETURN n.q ORDER BY n.q DESC LIMIT 5",
			"MATCH (n:L) WHERE n.q > $x AND rand() < $p WITH n ORDER BY n.q LIMIT 5 RETURN n.q",
		} {
			result, err := exec.Execute(t.Context(), statement, params)
			require.NoError(t, err, statement)
			require.Len(t, result.Rows, 5, statement)
		}
	}
	for _, statement := range []string{
		"MATCH p = (n:L) WHERE n.q > 0 AND nodes(p)[0].q > 20 RETURN n.q ORDER BY n.q LIMIT 2", "MATCH p = (n:L) WHERE n.q > $x AND nodes(p)[0].q > $y RETURN n.q ORDER BY n.q LIMIT 2",
	} {
		result, err := exec.Execute(t.Context(), statement, params)
		require.NoError(t, err, statement)
		require.Equal(t, [][]interface{}{{int64(21)}, {int64(22)}}, result.Rows, statement)
	}
}

// indexedReadStore is limitedReadStore with an index on q and on s, nodes with both of two
// labels that are indexed, and values that several nodes share (g).
func indexedReadStore(t *testing.T) *StorageExecutor {
	exec := limitedReadStore(t)
	for _, statement := range []string{
		"MATCH (n:L) SET n.g = n.q % 4", "MATCH (n:L) WHERE n.q > 30 SET n:M",
		"CREATE INDEX FOR (n:L) ON (n.q)", "CREATE INDEX FOR (n:L) ON (n.s)", "CREATE INDEX FOR (n:L) ON (n.g)", "CREATE INDEX FOR (n:M) ON (n.g)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

func (r *readCounters) sought() int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	if counter := r.counters[queryprofile.KindNodeByIDSeek]; counter != nil {
		_, hits := counter.Values()
		return hits
	}
	return 0
}

// A LIMIT ends the read of the nodes that an index lists. What a residual condition refuses
// does not count, so every row there is comes back.
func TestLimitEndsTheReadBehindAnIndex(t *testing.T) {
	params := map[string]interface{}{"x": int64(0), "last": int64(58), "w": "w", "p": 0.5, "ids": []interface{}{int64(1), int64(2)}, "g": []interface{}{int64(1), int64(1), int64(2)}}
	for _, test := range []struct {
		statement string
		rows      int
		read      int64 // at most
	}{
		{"MATCH (n:L) WHERE n.q > 0 RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.q > $x RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L {s: 'w'}) RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.s = $w RETURN n.key SKIP 2 LIMIT 5", 5, 7},
		{"MATCH (n:L) WHERE n.q IS NOT NULL RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.g IN $g RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.q > $x WITH n LIMIT 5 SET n.done = 1 RETURN n.key", 5, 10},
		{"MATCH (n:L) WHERE n.q > $x WITH n LIMIT 5 WHERE n.s = $w RETURN n.key", 5, 5},
		{"OPTIONAL MATCH (n:L) WHERE n.q > $x RETURN n.key LIMIT 5", 5, 5},
		{"MATCH (n:L) WHERE n.s = $w AND n.key = 'k60' RETURN n.key LIMIT 5", 1, 60},
		{"MATCH (n:L) WHERE n.q > $x AND n.key = 'k60' RETURN n.key LIMIT 5", 1, 60},
		{"MATCH (n:L) WHERE n.s = $w AND rand() < $p RETURN n.key LIMIT 5", 5, 60},
		{"MATCH p = (n:L) WHERE n.s = $w AND length(p) = 0 AND n.q > $last RETURN n.key LIMIT 5", 2, 60},
		{"MATCH (n:L {s: 'w'}) WHERE n.q % 30 = 0 RETURN n.key LIMIT 5", 2, 60},
		{"MATCH (n:L:M) WHERE n.g = 1 RETURN n.key LIMIT 5", 5, 15},
		{"MATCH (n:L:M {g: 1}) RETURN n.key LIMIT 50", 7, 60},
		{"UNWIND $ids AS i MATCH (n:L) WHERE n.g = i RETURN i, n.key LIMIT 20", 20, 60},
		{"UNWIND $ids AS i MATCH (n:L) WHERE n.s = $w RETURN i, n.key LIMIT 8", 8, 16},
	} {
		t.Run(test.statement, func(t *testing.T) {
			exec := indexedReadStore(t)
			reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
			result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), test.statement, params)
			require.NoError(t, err)
			require.Len(t, result.Rows, test.rows)
			require.LessOrEqual(t, reads.sought()+reads.scanned(), test.read, "nodes read for the LIMIT")
			seen := map[string]bool{}
			for _, row := range result.Rows {
				seen[fmt.Sprint(row)] = true
			}
			require.Len(t, seen, test.rows, "a node came twice: %v", result.Rows)
		})
	}
}

// A page behind the first one reads the window of the index that ends with it, not the label.
func TestLimitWithSkipReadsTheOrderedWindow(t *testing.T) {
	params := map[string]interface{}{"x": int64(0), "k": int64(10), "l": int64(5)}
	page := func(from, step int64) (rows [][]interface{}) {
		for i := range int64(5) {
			rows = append(rows, []interface{}{from + i*step})
		}
		return rows
	}
	for _, test := range []struct {
		statement string
		rows      [][]interface{}
	}{
		{"MATCH (n:L) WHERE n.q > 0 RETURN n.q ORDER BY n.q SKIP 10 LIMIT 5", page(11, 1)},
		{"MATCH (n:L) WHERE n.q > $x RETURN n.q ORDER BY n.q DESC SKIP $k LIMIT $l", page(50, -1)},
		{"MATCH (n:L) RETURN n.q ORDER BY n.q SKIP 10 LIMIT 5", page(11, 1)},
		{"MATCH (n:L) RETURN DISTINCT n.q ORDER BY n.q SKIP 10 LIMIT 5", page(11, 1)},
		{"MATCH (n:L) WHERE n.q > 0 WITH n ORDER BY n.q SKIP 10 LIMIT 5 RETURN n.q", page(11, 1)},
		{"MATCH (n:L) WHERE n.q > 0 WITH n ORDER BY n.q SKIP 10 LIMIT 5 WHERE n.q < 90 RETURN n.q", page(11, 1)},
	} {
		t.Run(test.statement, func(t *testing.T) {
			exec := indexedReadStore(t)
			reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
			result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads), test.statement, params)
			require.NoError(t, err)
			require.Equal(t, test.rows, result.Rows)
			require.LessOrEqual(t, reads.sought()+reads.scanned(), int64(15), "nodes read for the page")
		})
	}
	exec := indexedReadStore(t)
	for statement, rows := range map[string]int{
		"MATCH (n:L) RETURN n.q ORDER BY n.q SKIP 57 LIMIT 5": 3, "MATCH (n:L) RETURN n.q ORDER BY n.q SKIP 90 LIMIT 5": 0, "MATCH (n:L) RETURN n.q ORDER BY n.q SKIP 2 LIMIT 0": 0,
		"MATCH (n:L) RETURN DISTINCT n.g ORDER BY n.g SKIP 1 LIMIT 5": 3, "MATCH (n:L) RETURN n.none ORDER BY n.none SKIP 58 LIMIT 5": 2,
	} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Len(t, result.Rows, rows, statement)
	}
}

// A node that an index lists and that is gone when it is read does not count.
func TestLimitDoesNotCountANodeThatIsGone(t *testing.T) {
	exec := limitedReadStore(t)
	result, err := exec.Execute(t.Context(), "MATCH (n:L) WHERE n.q > 57 RETURN elementId(n)", nil)
	require.NoError(t, err)
	ids := []storage.NodeID{"gone"}
	for _, row := range result.Rows {
		id := row[0].(string)
		ids = append(ids, storage.NodeID(id[strings.LastIndex(id, ":")+1:]), "gone")
	}
	nodes, err := exec.readNodeCandidates(t.Context(), exec.storage, ids, nodeCandidateRead{
		policy: nodeCandidateReadIndexedProperty, labels: []string{"L"}, limit: 2, admits: func(*storage.Node) bool { return true },
	}, nil)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
}
