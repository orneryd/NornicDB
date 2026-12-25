package cypher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func newWriteGuardStore(t *testing.T) (storage.Engine, *StorageExecutor) {
	t.Helper()
	store, setup := newMergeRaceStore(t)
	for _, statement := range []string{
		"CREATE CONSTRAINT FOR (n:N) REQUIRE n.id IS UNIQUE",
		"CREATE (:N {id:'n', x:0, name:'abc', tags:['red','blue'], at:datetime('2020-01-01T00:00:00Z')})<-[:R]-(:M {id:'m', x:0}), (:K {id:'k', y:0}), (:Other)",
	} {
		_, err := setup.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	return store, setup
}

// writeBesideAPeer runs write in a transaction whose BEGIN precedes change, and
// reports the count write returned, or -1 when the write or its commit was
// refused with the retryable conflict.
func writeBesideAPeer(t *testing.T, store storage.Engine, setup *StorageExecutor, write, change string) int64 {
	t.Helper()
	writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
	_, err := writer.Execute(t.Context(), "MATCH (o:Other) RETURN count(o)", nil)
	require.NoError(t, err)
	_, err = setup.Execute(t.Context(), change, nil)
	require.NoError(t, err)
	ids, err := setup.Execute(t.Context(), "MATCH (n:N) RETURN elementId(n), id(n)", nil)
	require.NoError(t, err)
	result, err := writer.Execute(t.Context(), write, map[string]any{"zero": int64(0),
		"elements": []any{ids.Rows[0][0]}, "ids": []any{ids.Rows[0][1]}, "keys": []any{"n"},
		"items": []any{map[string]any{"key": "n", "name": "abc"}}})
	if err == nil {
		_, err = writer.Execute(t.Context(), "COMMIT", nil)
	}
	if err != nil {
		require.ErrorIs(t, err, storage.ErrConflict)
		_, _ = writer.Execute(t.Context(), "ROLLBACK", nil)
		return -1
	}
	return result.Rows[0][0].(int64)
}

// A peer changes a property the condition does not read. The condition holds
// before and after, so the write arrives, whatever the condition is made of
// (N152-1093).
func TestWriteArrivesWhenItsConditionStillHolds(t *testing.T) {
	for _, condition := range []string{
		"n.x = 0", "n.x IN [0, 1]", "n.x IS NOT NULL", "n.gone IS NULL", "n.name STARTS WITH 'a'", "n.name =~ 'a.*'", "NOT n.x = 1", "n.x = 0 OR n.x = 1",
		"n:N", "n:N OR n:Q", "NOT n:Q", "n.x = $zero", "n['x'] = 0", "coalesce(n.gone, 0) = 0", "n.at < datetime()", "size(n.tags) = 2", "'red' IN n.tags",
		"any(t IN n.tags WHERE t = 'red')", "all(t IN n.tags WHERE t <> 'x')", "none(t IN n.tags WHERE t = 'x')", "single(t IN n.tags WHERE t = 'red')",
		"size([t IN n.tags WHERE t = 'red']) = 1", "reduce(s = 0, t IN n.tags | s + 1) = 2", "CASE WHEN n.x = 0 THEN true ELSE false END", "exists(n.name)",
		"n.gone IS NULL AND {a: 1}.a = 1", "n.x < point({x: 1, y: 2}).x", "any(n2 IN [n] WHERE n2.x = 0)",
		"EXISTS { (n)<-[:R]-(:M) }", "EXISTS { MATCH (n)<-[:R]-(m:M) WHERE m.x = n.x }", "EXISTS { MATCH (m:M) WHERE m.x = n.x RETURN m }",
		"NOT EXISTS { (n)-[:R]->(:M) }", "NOT (n)-[:R]->(:M)", "(n)<-[:R]-()", "(n)<--()", "(n)<-[:R]-(:M {id:'m'})", "COUNT { (n)<-[:R]-() } = 1", "n.x = 0 AND EXISTS { (n)<-[:R]-(:M) }",
		"size([(n)<-[:R]-(m) | m]) = 1", "size(COLLECT { MATCH (n)<-[:R]-(m) RETURN m.id }) = 1",
	} {
		for _, set := range []string{"SET n.seen = true", "SET n:Q", "SET n.x = n.x + 1"} {
			t.Run(condition+" "+set, func(t *testing.T) {
				store, setup := newWriteGuardStore(t)
				require.Equal(t, int64(1), writeBesideAPeer(t, store, setup, "MATCH (n:N) WHERE "+condition+" "+set+" RETURN count(n)", "MATCH (n:N) SET n.other = 1"))
				got, err := setup.Execute(t.Context(), "MATCH (n:N) RETURN n.seen = true OR n:Q OR n.x = 1, n.other", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{true, int64(1)}}, got.Rows, "both changes stay")
			})
		}
	}
}

// Where the condition stands elsewhere, or can no longer be decided when the
// node is written, the write arrives or is refused with the retryable conflict.
// It is never left out without a word.
func TestWriteArrivesOrIsRefused(t *testing.T) {
	const linked = "MATCH (n:N) WHERE EXISTS { (n)<-[:R]-(:M) } "
	for _, tc := range []struct {
		name, write string
		arrives     bool
	}{
		{"relationship in the pattern", "MATCH (n:N)<-[:R]-(:M) SET n.seen = true RETURN count(n)", true},
		{"after WITH", linked + "WITH n SET n.seen = true RETURN count(n)", true},
		{"after an aggregation", linked + "WITH collect(n) AS all UNWIND all AS n SET n.seen = true RETURN count(n)", true},
		{"as a value", "MATCH (n:N) WITH n, EXISTS { (n)<-[:R]-(:M) } AS linked WHERE linked SET n.seen = true RETURN count(n)", true},
		{"FILTER", "MATCH (n:N) FILTER any(t IN n.tags WHERE t = 'red') SET n.seen = true RETURN count(n)", true},
		{"after its own write", "MATCH (n:N) SET n.lock = 1 WITH n WHERE EXISTS { (n)<-[:R]-(:M) } SET n.seen = true RETURN count(n)", true},
		{"variable dropped", "MATCH (n:N), (k:K) WHERE n.x = k.y WITH n SET n.seen = true RETURN count(n)", true},
		{"variable given another value", "MATCH (n:N), (k:K) WHERE n.x = k.y WITH n, 7 AS k SET n.seen = true RETURN count(n)", true},
		{"other variable written before", "MATCH (n:N), (k:K) WHERE n.x = k.y SET k.y = 5 WITH n, k SET n.seen = true RETURN count(n)", true},
		{"graph written before", "MATCH (n:N) WHERE NOT EXISTS { MATCH (:Made) } CREATE (:Made) SET n.seen = true RETURN count(n)", true},
		{"graph written before, FOREACH", "MATCH (n:N) WHERE COUNT { (:Made) } = 0 FOREACH (i IN [1] | CREATE (:Made)) SET n.seen = true RETURN count(n)", true},
		{"in a FOREACH", linked + "FOREACH (i IN [1] | SET n.seen = true) RETURN count(n)", true},
		{"in a CALL", linked + "CALL (n) { SET n.seen = true } RETURN count(n)", true},
		{"MERGE action", linked + "MERGE (n)-[r:NEW]->(z:Z) ON CREATE SET n.seen = true RETURN count(n)", false},
		{"REMOVE", linked + "SET n.seen = true REMOVE n.name RETURN count(n)", true},
		{"batch by element id", "UNWIND $elements AS e MATCH (n) WHERE elementId(n) = e WITH n, n.x AS v SET n.seen = true RETURN count(n)", true},
		{"batch by element id, with a label", "UNWIND $elements AS e MATCH (n:N) WHERE elementId(n) = e WITH n SET n.seen = true RETURN count(n)", true},
		{"batch by id", "UNWIND $ids AS e MATCH (n) WHERE id(n) = e WITH n SET n.seen = true RETURN count(n)", true},
		{"batch by key", "UNWIND $keys AS k MATCH (n:N {id: k}) WITH n SET n += {seen: true} RETURN count(n)", true},
		{"batch by key, value kept", "UNWIND $keys AS k MATCH (n:N {id: k}) WITH n, n.x AS v SET n.x = v + 1, n.seen = true RETURN count(n)", true},
		{"batch by key, value kept by a function", "UNWIND $keys AS k MATCH (n:N {id: k}) WITH n, coalesce(n.x, 0) AS v SET n.x = v + 1, n.seen = true RETURN count(n)", true},
		{"batch, label test before a write", "UNWIND $items AS item MERGE (w:N {id: item.key}) ON CREATE SET w.made = true WITH item, w WHERE w:N SET w += {} WITH item, w WHERE w.name = item.name SET w.seen = true RETURN count(w)", true},
		{"batch, label test after a write", "UNWIND $items AS item MERGE (w:N {id: item.key}) ON CREATE SET w.made = true SET w += {} WITH item, w WHERE w:N AND w.x = $zero AND w.name = item.name SET w.seen = true REMOVE w:Q RETURN count(w)", true},
		{"batch", "UNWIND [{id:'n'}] AS row MATCH (n:N {id:row.id}) WHERE n:N AND EXISTS { (n)<-[:R]-(:M) } SET n.seen = true RETURN count(n)", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store, setup := newWriteGuardStore(t)
			count := writeBesideAPeer(t, store, setup, tc.write, "MATCH (n:N) SET n.other = 1")
			if count < 0 {
				require.False(t, tc.arrives, "nothing the condition reads has changed")
				return
			}
			require.Equal(t, int64(1), count)
			got, err := setup.Execute(t.Context(), "MATCH (n:N) RETURN n.seen, n.other", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{true, int64(1)}}, got.Rows)
		})
	}
}

// A clause that writes several rows changes the graph its own condition reads.
// The condition admitted every row before the first of them was written.
func TestWriteOfSeveralRowsIsCompleteOrRefused(t *testing.T) {
	for _, write := range []string{
		"MATCH (n:Row) WHERE COUNT { (:Done) } = 0 SET n:Done RETURN count(n)",
		"MATCH (n:Row), (k:K) WHERE n.x = k.y SET n:Done, k.y = 5 RETURN count(n)",
	} {
		t.Run(write, func(t *testing.T) {
			store, setup := newWriteGuardStore(t)
			_, err := setup.Execute(t.Context(), "CREATE (:Row {x:0}), (:Row {x:0}), (:Row {x:0})", nil)
			require.NoError(t, err)
			count := writeBesideAPeer(t, store, setup, write, "MATCH (n:Row) SET n.other = 1")
			got, err := setup.Execute(t.Context(), "MATCH (n:Done) RETURN count(n)", nil)
			require.NoError(t, err)
			if count < 0 {
				require.Equal(t, [][]any{{int64(0)}}, got.Rows)
				return
			}
			require.Equal(t, int64(3), count)
			require.Equal(t, [][]any{{int64(3)}}, got.Rows)
		})
	}
}

// Where the condition is false on what the peer committed, the row is dropped.
func TestWriteIsNotMadeWhenItsConditionNoLongerHolds(t *testing.T) {
	for condition, change := range map[string]string{
		"n.x = 0":                                            "SET n.x = 5",
		"n:N AND NOT n:Q":                                    "SET n:Q",
		"any(t IN n.tags WHERE t = 'red')":                   "SET n.tags = ['blue']",
		"size([t IN n.tags WHERE t = 'red']) = 1":            "SET n.tags = []",
		"reduce(s = 0, t IN n.tags | s + 1) = 2":             "SET n.tags = []",
		"EXISTS { MATCH (n)<-[:R]-(m:M) WHERE m.x = n.x }":   "SET n.x = 5",
		"COUNT { (n)<-[:R]-() } = 1 AND n.name = 'abc'":      "SET n.name = 'def'",
		"size([(n)<-[:R]-(m) WHERE m.x = n.x | m]) = 1":      "SET n.x = 5",
		"EXISTS { MATCH (m:M) WHERE m.x = n.x RETURN m.id }": "SET n.x = 5",
	} {
		t.Run(condition, func(t *testing.T) {
			store, setup := newWriteGuardStore(t)
			require.Equal(t, int64(0), writeBesideAPeer(t, store, setup, "MATCH (n:N) WHERE "+condition+" SET n.seen = true RETURN count(n)", "MATCH (n:N) "+change))
			got, err := setup.Execute(t.Context(), "MATCH (n:N) RETURN n.seen", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{nil}}, got.Rows)
		})
	}
}

// A row whose condition is false on the current node is left out only while the
// statement has written nothing for it. A write it made before rests on the
// same condition, so the whole statement is refused then.
func TestWriteIsRefusedWhenAnEarlierOneRestedOnItsCondition(t *testing.T) {
	const both = "MATCH (n:N), (k:K) WHERE n.x = 0 "
	for _, write := range []string{
		both + "SET k.seen = true WITH n, k SET n.seen = true RETURN count(n)",
		both + "SET k.seen = true WITH n, k REMOVE n.name RETURN count(n)",
		both + "FOREACH (i IN [1] | SET k.seen = true) SET n.seen = true RETURN count(n)",
		both + "UNWIND [1, 2] AS i SET k.seen = i WITH n, k SET n.seen = true RETURN count(n)",
		both + "REMOVE k.y WITH n, k SET n.seen = true RETURN count(n)",
		"MATCH (n:N) WHERE n.x = 0 CREATE (:Made) SET n.seen = true RETURN count(n)",
		"MATCH (n:N) WHERE n.x = 0 MERGE (:Made {id: 1}) SET n.seen = true RETURN count(n)",
		"MATCH (n:N {x: 0}) CREATE (:Made) SET n.seen = true RETURN count(n)",
	} {
		t.Run(write, func(t *testing.T) {
			store, setup := newWriteGuardStore(t)
			require.Equal(t, int64(-1), writeBesideAPeer(t, store, setup, write, "MATCH (n:N) SET n.x = 5"))
			got, err := setup.Execute(t.Context(), "MATCH (n:N), (k:K) RETURN n.seen, n.name, k.seen, k.y, COUNT { (:Made) }", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{nil, "abc", nil, int64(0), int64(0)}}, got.Rows)
		})
	}
}

// Both nodes a condition compares are written and have changed. What it read of
// either is checked again, so the commit is not refused.
func TestConditionOverTwoWrittenNodesIsCheckedOnBoth(t *testing.T) {
	const write = "MATCH (n:N), (k:K) WHERE n.x = k.y SET n.seen = true, k.seen = true RETURN count(n)"
	for change, want := range map[string]int64{"MATCH (n:N), (k:K) SET n.x = 5, k.y = 5": 1, "MATCH (n:N), (k:K) SET n.x = 5, k.y = 6": 0} {
		t.Run(change, func(t *testing.T) {
			store, setup := newWriteGuardStore(t)
			require.Equal(t, want, writeBesideAPeer(t, store, setup, write, change))
			got, err := setup.Execute(t.Context(), "MATCH (n:N {seen: true}), (k:K {seen: true}) RETURN count(n)", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{want}}, got.Rows)
		})
	}
}

// No write of the statement changes a plain value of the row, so a condition
// over one can be decided after a write too.
func TestConditionOverAPlainValueIsCheckedAfterAWrite(t *testing.T) {
	for _, write := range []string{
		"WITH [0, 1] AS allowed MATCH (n:N) WHERE n.x IN allowed CREATE (:Made) SET n.seen = true RETURN count(n)",
		"WITH [0, 1] AS allowed MATCH (n:N), (k:K) WHERE n.x IN allowed SET k.y = 2 WITH n, allowed SET n.seen = true RETURN count(n)",
		"UNWIND [{ok: [0, 1]}] AS item MATCH (n:N) WHERE n.x IN item.ok CREATE (:Made) SET n.seen = true RETURN count(n)",
	} {
		t.Run(write, func(t *testing.T) {
			store, setup := newWriteGuardStore(t)
			require.Equal(t, int64(1), writeBesideAPeer(t, store, setup, write, "MATCH (n:N) SET n.x = 1"))
			got, err := setup.Execute(t.Context(), "MATCH (n:N) RETURN n.seen, n.x", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{true, int64(1)}}, got.Rows)
		})
	}
}

// Its own earlier write must not make a condition true again that the current
// node no longer meets, however deep the row holds the other node: the value is
// no plain one then, and the statement is refused.
func TestConditionOverAHeldNodeIsNotDecidedByAnOwnWrite(t *testing.T) {
	for _, held := range []struct{ value, property string }{
		{"k", "box.y"}, {"{node: k}", "box.node.y"}, {"[k]", "box[0].y"}, {"[{node: k}]", "box[0].node.y"}, {"[[k]]", "box[0][0].y"},
		{"{items: [{node: k}]}", "box.items[0].node.y"}, {"{path: p}", "nodes(box.path)[0].y"},
	} {
		for _, write := range []string{"SET n.seen = true", "REMOVE n.name", "DETACH DELETE n"} {
			t.Run(held.value+", "+write, func(t *testing.T) {
				store, setup := newWriteGuardStore(t)
				require.Equal(t, int64(-1), writeBesideAPeer(t, store, setup, "MATCH p = (k:K) WITH k, "+held.value+" AS box MATCH (n:N) WHERE n.x = "+held.property+
					" SET k.y = 1 WITH n, box "+write+" RETURN count(n)", "MATCH (n:N) SET n.x = 1"))
				got, err := setup.Execute(t.Context(), "MATCH (n:N), (k:K) RETURN n.seen, n.name, k.y", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{nil, "abc", int64(0)}}, got.Rows)
			})
		}
	}
}

// A peer that changes both sides of a comparison leaves the condition true. The
// other node is read as of BEGIN, so the check says false: the write is refused
// then, not left out.
func TestWriteIsRefusedWhenItsConditionComparesAnOldValue(t *testing.T) {
	store, setup := newWriteGuardStore(t)
	require.Equal(t, int64(-1), writeBesideAPeer(t, store, setup, "MATCH (n:N), (k:K) WHERE n.x = k.y SET n.seen = true RETURN count(n)", "MATCH (n:N), (k:K) SET n.x = 5, k.y = 5"))
}

// The condition is checked again on the node and the relationships as last
// committed. Any other node it reads stays a dependency, and so does a
// relationship it found: the commit is refused when that one has changed or is
// gone.
func TestConditionCheckedAgainSeesCommittedRelationships(t *testing.T) {
	for _, tc := range []struct {
		name, change string
		written      int64
		conflict     bool
	}{
		{"relationship deleted", "MATCH (n:N)<-[r:R]-(:M) SET n.other = 1 DELETE r", 0, true},
		{"node behind the relationship changed", "MATCH (n:N)<-[:R]-(m:M) SET n.other = 1, m.x = 5", 0, true},
		{"other node changed", "MATCH (n:N), (o:Other) SET n.other = 1, o.y = 1", 1, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			store, _ := newWriteGuardStore(t)
			writer := beginTransactionForStaleWriteTest(t, ctx, store, "writer")
			_, err := writer.Execute(ctx, "MATCH (o:Other) RETURN count(o)", nil)
			require.NoError(t, err)
			holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
			for _, statement := range []string{"MATCH (k:K) SET k.held = 1", tc.change} {
				_, err = holder.Execute(ctx, statement, nil)
				require.NoError(t, err)
			}
			// The writer has admitted its row when it waits for k.
			waits := fixtureowner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 8)
			type outcome struct {
				result *ExecuteResult
				err    error
			}
			done := make(chan outcome, 1)
			go func() {
				result, err := writer.Execute(ctx, "MATCH (n:N), (k:K) WHERE EXISTS { MATCH (n)<-[:R]-(m:M) WHERE m.x = 0 } AND EXISTS { MATCH (o:Other) WHERE o.y IS NULL } SET k.taken = 1, n.seen = true RETURN count(n)", nil)
				done <- outcome{result, err}
			}()
			select {
			case <-waits:
			case early := <-done:
				t.Fatalf("the writer did not wait: %v", early.err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			_, err = holder.Execute(ctx, "COMMIT", nil)
			require.NoError(t, err)
			written := <-done
			require.NoError(t, written.err)
			_, err = writer.Execute(ctx, "COMMIT", nil)
			require.Equal(t, [][]any{{tc.written}}, written.result.Rows)
			if tc.conflict {
				require.ErrorIs(t, err, storage.ErrConflict)
				return
			}
			require.NoError(t, err)
		})
	}
}

// Clients raise one counter under a condition that always holds. Every
// statement says how many nodes it wrote: the counter is the sum, and none
// writes nothing without an error.
func TestCounterUnderAConditionLosesNoWrite(t *testing.T) {
	const clients, rounds = 8, 40
	for _, condition := range []string{"n:N", "any(t IN n.tags WHERE t = 'red')", "EXISTS { (n)<-[:R]-(:M) }", "(n)<-[:R]-(:M)", "COUNT { MATCH (n)<-[:R]-(m) WHERE m.x <= n.x } = 1"} {
		for _, transaction := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, transaction %t", condition, transaction), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				defer cancel()
				store, setup := newWriteGuardStore(t)
				statements := []string{"MATCH (n:N {id:'n'}) WHERE " + condition + " SET n.x = n.x + 1 RETURN count(n)"}
				if transaction {
					statements = []string{"BEGIN", statements[0], "COMMIT"}
				}
				var wrote, silent atomic.Int64
				failures := make(chan error, clients)
				var workers sync.WaitGroup
				for range clients {
					workers.Go(func() {
						exec := NewStorageExecutor(store)
						for range rounds {
							var count int64
							var err error
							for _, statement := range statements {
								var result *ExecuteResult
								if result, err = exec.Execute(ctx, statement, nil); err != nil {
									break
								}
								if strings.HasPrefix(statement, "MATCH") {
									count = result.Rows[0][0].(int64)
								}
							}
							switch {
							case errors.Is(err, storage.ErrConflict):
								if transaction {
									_, _ = exec.Execute(ctx, "ROLLBACK", nil)
								}
							case err != nil:
								failures <- err
								return
							case count == 0:
								silent.Add(1)
							default:
								wrote.Add(count)
							}
						}
					})
				}
				workers.Wait()
				close(failures)
				for err := range failures {
					require.NoError(t, err)
				}
				require.Zero(t, silent.Load(), "writes left out without an error")
				require.NotZero(t, wrote.Load())
				got, err := setup.Execute(ctx, "MATCH (n:N) RETURN n.x", nil)
				require.NoError(t, err)
				require.Equal(t, [][]any{{wrote.Load()}}, got.Rows)
			})
		}
	}
}
