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
		policy: nodeCandidateReadIndexedProperty, labels: []string{"L"}, limit: atMost(2), admits: func(*storage.Node) bool { return true },
	}, nil)
	require.NoError(t, err)
	require.Len(t, nodes, 2)
}

// relationReadStore is limitedReadStore with a weight on each relationship, relationships
// of a node to itself, and a second type between the nodes :L.
func relationReadStore(t *testing.T) *StorageExecutor {
	exec := limitedReadStore(t)
	for _, statement := range []string{
		"MATCH (n:L)-[r:R]->() SET r.w = n.q", "MATCH (n:L) WHERE n.q % 3 = 0 CREATE (n)-[:S {w: n.q}]->(n)",
		"MATCH (n:L), (m:L) WHERE m.q = n.q + 1 CREATE (n)-[:S {w: n.q}]->(m)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return exec
}

// A LIMIT ends the read of the start nodes of a relationship pattern when enough paths have
// passed the WHERE, whichever part of the path it asks for.
func TestLimitEndsTheReadOfTheStartNodes(t *testing.T) {
	params := map[string]interface{}{"x": int64(0)}
	for _, test := range []struct {
		statement string
		read      int // at most
	}{
		{"MATCH (n:L)-[:R]->(m:T) RETURN m.q LIMIT 5", 5},
		{"MATCH (n:L)-[:R]->(m:T) WHERE n.q > 0 RETURN m.q LIMIT 5", 5},
		{"MATCH (n:L)-[:R]->(m:T) WHERE m.q > $x RETURN m.q LIMIT 5", 5},
		{"MATCH (n:L)-[r:R]->(m:T) WHERE r.w > $x AND n.q > 0 AND m.q > 0 RETURN r.w LIMIT 5", 5},
		{"MATCH (n:L {s: 'w'})-[:R]->(m:T) RETURN m.q LIMIT 5", 5},
		{"MATCH (n:L {s: 'w'})-[:R]->(m:T) WHERE m.q > 0 RETURN m.q SKIP 2 LIMIT 5", 7},
		{"MATCH (m:T)<-[:R]-(n:L) WHERE n.q > $x RETURN m.q LIMIT 5", 5},
		{"MATCH (n:L)-[:R]-(m) WHERE n.q > $x RETURN m.q LIMIT 5", 5},
		{"MATCH p = (n:L)-[:R]->(m) WHERE length(p) = 1 AND n.q > 0 RETURN m.q LIMIT 5", 5},
		{"MATCH (n:L)-[:R]->(m:T) WHERE n.q > 0 WITH m LIMIT 5 RETURN m.q", 5},
		{"OPTIONAL MATCH (n:L)-[:R]->(m:T) WHERE m.q > $x RETURN m.q LIMIT 5", 5},
	} {
		t.Run(test.statement, func(t *testing.T) {
			probe := &projectedTraversalCountingEngine{Engine: relationReadStore(t).storage}
			result, err := NewStorageExecutor(probe).Execute(t.Context(), test.statement, params)
			require.NoError(t, err)
			require.Len(t, result.Rows, 5)
			require.Positive(t, probe.startNodeVisits)
			require.LessOrEqual(t, probe.startNodeVisits, test.read)
		})
	}
}

// With a LIMIT a relationship pattern returns that many of the rows it returns without one,
// and all of them when there are no more.
func TestLimitedRelationshipPatternReturnsItsRows(t *testing.T) {
	exec := relationReadStore(t)
	params := map[string]interface{}{"x": int64(0), "last": int64(57)}
	for _, statement := range []string{
		"MATCH (n:L)-[:R]->(m:T) WHERE n.q > $last RETURN n.q, m.q", "MATCH (n:L)-[:R]->(m:T) WHERE m.q = 60 RETURN n.q, m.q", "MATCH (n:L)-[r:R]->(m) WHERE r.w % 7 = 1 RETURN r.w, m.q",
		"MATCH (a:L)-[r:S]->(b) WHERE a.q > $last RETURN a.q, r.w, b.q", "MATCH (a:L)-[r:S]-(b) WHERE a.q > $last RETURN a.q, r.w, b.q", "MATCH (a:L)<-[r:S]-(b) WHERE r.w > $last RETURN a.q, r.w, b.q",
		"MATCH (a:L)-[r:S]->(a) WHERE a.q > $x RETURN a.q, r.w", "MATCH (a:L)-[r:S]->(b) WHERE a <> b RETURN a.q, b.q", "MATCH (a:L)-[r:S|R]->(b) WHERE type(r) = 'S' AND b.q < 9 RETURN a.q, b.q",
		"MATCH p = (a:L)-[:S*1..2]->(b) WHERE length(p) = 2 AND a.q > $last RETURN a.q, b.q", "MATCH (n:L)-[:R]->(m:T) WHERE n.q > $last AND EXISTS { (n)-[:S]->(n) } RETURN n.q, m.q",
		"MATCH (n:L)-[:R]->(m:T) WHERE n.q > 99 RETURN n.q, m.q", "OPTIONAL MATCH (n:L)-[:R]->(m:T) WHERE n.q > 99 RETURN n.q, m.q",
		"MATCH (x:A) OPTIONAL MATCH (n:L)-[:R]->(m:T) WHERE n.q > $last + x.id RETURN x.id, n.q, m.q", "UNWIND [1, 2] AS i MATCH (n:L)-[:R]->(m:T) WHERE n.q > $last RETURN i, n.q, m.q",
	} {
		all, err := exec.Execute(t.Context(), statement, params)
		require.NoError(t, err, statement)
		for _, limit := range []int{1, 2, 7, 1000} {
			some, err := exec.Execute(t.Context(), fmt.Sprintf("%s LIMIT %d", statement, limit), params)
			require.NoError(t, err, statement)
			require.Len(t, some.Rows, min(limit, len(all.Rows)), "%s LIMIT %d", statement, limit)
			require.Subset(t, all.Rows, some.Rows, "%s LIMIT %d", statement, limit)
		}
	}
	for range 5 {
		result, err := exec.Execute(t.Context(), "MATCH (n:L)-[:R]->(m:T) WHERE n.q > $x AND rand() < 0.5 RETURN m.q LIMIT 5", params)
		require.NoError(t, err)
		require.Len(t, result.Rows, 5)
	}
}

// A WHERE that fails for one row fails the statement when that row is asked for, and only then.
func TestLimitedRelationshipPatternAsksNoRowItDoesNotNeed(t *testing.T) {
	exec := relationReadStore(t)
	for _, statement := range []string{
		"MATCH (n:L)-[:R]->(m:T) WHERE 100 / (m.q - $z) <> 1000 RETURN m.q LIMIT $l", "MATCH (n:L)-[:R]->(m:T) WHERE 100 / (n.q - $z) <> 1000 RETURN m.q LIMIT $l",
		"MATCH (n:L) WHERE 100 / (n.q - $z) <> 1000 RETURN n.q LIMIT $l",
	} {
		for _, limit := range []int{1, 5, 60} {
			failed := 0
			for z := range 60 {
				if _, err := exec.Execute(t.Context(), statement, map[string]interface{}{"z": int64(z + 1), "l": int64(limit)}); err != nil {
					failed++
				}
			}
			require.Equal(t, limit, failed, "%s with LIMIT %d", statement, limit)
		}
	}
}

type cancellingStartReader struct {
	projectedTraversalCountingEngine
	cancel func()
}

func (engine *cancellingStartReader) StreamNodesByLabelProjected(ctx context.Context, label string, properties []string, visit func(*storage.Node) error) error {
	return engine.projectedTraversalCountingEngine.StreamNodesByLabelProjected(ctx, label, properties, func(node *storage.Node) error {
		if engine.startNodeVisits == 10 {
			engine.cancel()
		}
		return visit(node)
	})
}

func TestLimitedRelationshipPatternInATransaction(t *testing.T) {
	exec := relationReadStore(t)
	run := func(statement string) [][]interface{} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		return result.Rows
	}
	// The statement's own writes that are not committed yet.
	run("BEGIN")
	run("CREATE (:L {q: 100})-[:R {w: 100}]->(:T {q: 100})")
	require.Equal(t, [][]interface{}{{int64(100)}}, run("MATCH (n:L)-[:R]->(m:T) WHERE n.q > 99 RETURN m.q LIMIT 5"))
	run("MATCH (n:L)-[r:R]->() WHERE r.w = 100 DELETE r")
	require.Empty(t, run("MATCH (n:L)-[:R]->(m:T) WHERE n.q > 99 RETURN m.q LIMIT 5"))
	run("ROLLBACK")
	// A write behind the LIMIT.
	require.Len(t, run("MATCH (n:L)-[r:R]->(:T) WHERE n.q > 50 WITH n, r LIMIT 5 DELETE r RETURN n.q"), 5)
	require.Equal(t, [][]interface{}{{int64(55)}}, run("MATCH (:L)-[r:R]->(:T) RETURN count(r)"))
	// A statement that is cancelled while it reads.
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	reader := &cancellingStartReader{projectedTraversalCountingEngine{Engine: exec.storage}, cancel}
	_, err := NewStorageExecutor(reader).Execute(ctx, "MATCH (n:L)-[:R]->(m:T) WHERE m.q < 0 RETURN m.q LIMIT 5", nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Less(t, reader.startNodeVisits, 60)
}

// A pattern with a relationship as an endpoint makes no more matches than are asked for,
// also behind OPTIONAL MATCH, and gives the rows of the window.
func TestLimitEndsAnEndpointPattern(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	_, err := store.CreateNode(t.Context(), &storage.Node{ID: "x", Labels: []string{"X"}})
	require.NoError(t, err)
	for i := int64(1); i <= 20; i++ {
		node, target := storage.NodeID(fmt.Sprintf("m%d", i)), storage.EdgeID(fmt.Sprintf("a%d", i))
		_, err := store.CreateNode(t.Context(), &storage.Node{ID: node, Labels: []string{"M"}, Properties: map[string]interface{}{"k": i}})
		require.NoError(t, err)
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: target, StartNode: "x", EndNode: "x", Type: "A"}))
		require.NoError(t, store.CreateEdge(t.Context(), &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("f%d", i)), StartNode: node, EndNode: storage.EdgeEndpointID(target), Type: "FLAGS"}))
	}
	exec := NewStorageExecutor(store)
	// The rows alone do not show it: RETURN would cut twenty matches to the same three.
	for _, tc := range []struct {
		query string
		rows  int
		hits  int64
	}{
		{"OPTIONAL MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k LIMIT 3", 3, 3},
		{"OPTIONAL MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k SKIP $skip LIMIT $limit", 3, 5},
	} {
		reads := &readCounters{counters: map[string]*queryprofile.ReadCounter{}}
		result, err := exec.Execute(queryprofile.WithObserver(t.Context(), reads),
			tc.query, map[string]interface{}{"skip": int64(2), "limit": int64(3)})
		require.NoError(t, err)
		require.Len(t, result.Rows, tc.rows)
		expansion := reads.counters[profileKindExpand]
		require.NotNil(t, expansion)
		_, hits := expansion.Values()
		require.Equal(t, tc.hits, hits, tc.query)
	}
	for _, optional := range []bool{false, true} {
		for _, test := range []struct {
			needed rowBound
			rows   int
		}{{rowBound{}, 20}, {atMost(3), 3}, {atMost(50), 20}} {
			rows, err := exec.endpointMatch(withExpressionFailureSlot(t.Context()), []pipelineRow{{}}, "(m:M)-[f:FLAGS]->[r]", optional, test.needed)
			require.NoError(t, err)
			require.Len(t, rows, test.rows, "optional %v, asked for %+v", optional, test.needed)
		}
	}
	for statement, rows := range map[string]int{
		"MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k LIMIT 0": 0, "MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k LIMIT 3": 3, "MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k SKIP 18 LIMIT 5": 2, "MATCH (m:M)-[f:FLAGS]->[r] WHERE m.k > 16 RETURN m.k LIMIT 3": 3, "MATCH (m:M)-[f:FLAGS]->[r] WHERE m.k > 18 RETURN m.k LIMIT 3": 2,
		"OPTIONAL MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k LIMIT 0": 0, "OPTIONAL MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k LIMIT 3": 3, "OPTIONAL MATCH (m:M)-[f:FLAGS]->[r] RETURN m.k SKIP 18 LIMIT 5": 2, "OPTIONAL MATCH (m:M)-[f:FLAGS]->[r] WHERE m.k > 18 RETURN m.k LIMIT 3": 2,
		"OPTIONAL MATCH (m:M)-[f:MISSING]->[r] RETURN m.k LIMIT 3": 1, "MATCH (m:M) OPTIONAL MATCH (m)-[f:MISSING]->[r] RETURN m.k LIMIT 4": 4, "MATCH (m:M) OPTIONAL MATCH (m)-[f:FLAGS]->[r] RETURN m.k SKIP 1 LIMIT 4": 4,
	} {
		result, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
		require.Len(t, result.Rows, rows, statement)
	}
}
