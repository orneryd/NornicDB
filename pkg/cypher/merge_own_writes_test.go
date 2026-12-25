package cypher

import (
	"context"
	"fmt"
	"math"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
)

func mergeCount(t *testing.T, exec *StorageExecutor, query string) int64 {
	t.Helper()
	result, err := exec.Execute(t.Context(), query, nil)
	require.NoError(t, err)
	return result.Rows[0][0].(int64)
}

// A MERGE matches what its own transaction has written so far: a node it made,
// a key it moved, and not a node it deleted or relabelled. It holds for every
// kind of key and without a commit in between.
func TestMergeSeesItsTransactionsOwnWrites(t *testing.T) {
	schemas := map[string][]string{
		"no index":                      nil,
		"index":                         {"CREATE INDEX FOR (n:Job) ON (n.id)"},
		"unique":                        {"CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS UNIQUE"},
		"unique on the second label":    {"CREATE CONSTRAINT FOR (n:Part) REQUIRE n.id IS UNIQUE"},
		"node key":                      {"CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS NODE KEY"},
		"unique pair":                   {"CREATE CONSTRAINT FOR (n:Job) REQUIRE (n.id, n.kind) IS UNIQUE"},
		"index and unique second label": {"CREATE INDEX FOR (n:Job) ON (n.id)", "CREATE CONSTRAINT FOR (n:Part) REQUIRE n.id IS UNIQUE"},
	}
	const node = "Job:Part {id: %s, kind: 'k'}"
	n := func(id string) string { return fmt.Sprintf(node, id) }
	cases := []struct {
		name        string
		statements  []string
		jobs, nodes int64
	}{
		{"repeated key in one statement", []string{"UNWIND [1, 1, 2, 1] AS i MERGE (n:" + n("i") + ")"}, 2, 2},
		{"repeated key in two statements", []string{"MERGE (n:" + n("1") + ")", "MERGE (n:" + n("1") + ")"}, 1, 1},
		{"after CREATE", []string{"CREATE (:" + n("1") + ") WITH 1 AS one MERGE (n:" + n("1") + ")"}, 1, 1},
		{"key moved here", []string{"MERGE (n:" + n("1") + ") SET n.id = 2 WITH 1 AS one MERGE (m:" + n("2") + ")"}, 1, 1},
		{"key moved away", []string{"MERGE (n:" + n("1") + ") SET n.id = 2 WITH 1 AS one MERGE (m:" + n("1") + ")"}, 2, 2},
		{"after DELETE", []string{"MERGE (n:" + n("1") + ") DELETE n WITH 1 AS one MERGE (m:" + n("1") + ")"}, 1, 1},
		{"after REMOVE of the labels", []string{"MERGE (n:" + n("1") + ") REMOVE n:Job:Part WITH 1 AS one MERGE (m:" + n("1") + ")"}, 1, 2},
	}
	for schema, setup := range schemas {
		for _, tc := range cases {
			for _, committed := range []bool{false, true} {
				for _, explicit := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s/%s/committed=%t/explicit=%t", schema, tc.name, committed, explicit), func(t *testing.T) {
						exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
						run := func(statement string) {
							_, err := exec.Execute(t.Context(), statement, nil)
							require.NoError(t, err, statement)
						}
						for _, statement := range setup {
							run(statement)
						}
						if committed && tc.name != "after CREATE" {
							run("MERGE (:" + n("1") + ")")
						}
						if explicit {
							run("BEGIN")
						}
						for _, statement := range tc.statements {
							run(statement)
						}
						if explicit {
							run("COMMIT")
						}
						require.Equal(t, tc.jobs, mergeCount(t, exec, "MATCH (n:Job) RETURN count(n)"))
						require.Equal(t, tc.nodes, mergeCount(t, exec, "MATCH (n) RETURN count(n)"))
					})
				}
			}
		}
	}
}

// Two clients, each with an executor of its own as over Bolt: a MERGE follows
// what the other one committed to a node this client merged before, and what
// this client rolled back or failed to write is not there.
func TestMergeFollowsOtherClientsAndRollback(t *testing.T) {
	for _, key := range []string{"", "CREATE INDEX FOR (n:Job) ON (n.id)", "CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS UNIQUE"} {
		for _, tc := range []struct {
			name, peer string
			created    int
		}{
			{"unchanged", "RETURN 1", 0},
			{"deleted", "MATCH (n:Job {id: 1}) DELETE n", 1},
			{"relabelled", "MATCH (n:Job {id: 1}) REMOVE n:Job SET n:Old", 1},
			{"key changed", "MATCH (n:Job {id: 1}) SET n.id = 2", 1},
			{"replaced", "MATCH (n:Job {id: 1}) DELETE n WITH 1 AS one CREATE (:Job {id: 1})", 0},
		} {
			t.Run(key+"/"+tc.name, func(t *testing.T) {
				store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
				exec, peer := NewStorageExecutor(store), NewStorageExecutor(store)
				if key != "" {
					_, err := exec.Execute(t.Context(), key, nil)
					require.NoError(t, err)
				}
				merge := func() int {
					result, err := exec.Execute(t.Context(), "MERGE (n:Job {id: 1}) SET n.seen = true", nil)
					require.NoError(t, err)
					return result.Stats.NodesCreated
				}
				for _, statements := range [][]string{{"BEGIN", "MERGE (n:Job {id: 1})", "ROLLBACK"}, {"MERGE (n:Job {id: 1}) WITH n RETURN date('no date')"}} {
					for i, statement := range statements {
						_, err := exec.Execute(t.Context(), statement, nil)
						require.Equal(t, len(statements) == 1, err != nil, "%d: %v", i, err)
					}
				}
				require.Equal(t, 1, merge(), "neither the rolled back nor the failed statement left a node")
				_, err := peer.Execute(t.Context(), tc.peer, nil)
				require.NoError(t, err)
				require.Equal(t, tc.created, merge())
				require.Equal(t, int64(1), mergeCount(t, peer, "MATCH (n:Job {id: 1}) WHERE n.seen RETURN count(n)"))
			})
		}
	}
}

// An explicit transaction keeps finding the node it has read, also after another
// client has deleted it, moved its key or taken the label with the constraint
// away: MERGE agrees with MATCH, whichever label of the pattern comes first and
// whichever statement made the node.
func TestMergeKeepsItsSnapshotForEveryLabelOrder(t *testing.T) {
	schemas := map[string][]string{
		"constraint on Part":         {"CREATE CONSTRAINT FOR (n:Part) REQUIRE n.id IS UNIQUE"},
		"constraints on both labels": {"CREATE CONSTRAINT FOR (n:Part) REQUIRE n.id IS UNIQUE", "CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS UNIQUE"},
		"index on Part":              {"CREATE INDEX FOR (n:Part) ON (n.id)"},
		"no index":                   nil,
	}
	for schema, setup := range schemas {
		for _, peer := range []string{"DELETE n", "SET n.id = 2", "REMOVE n:Part", "REMOVE n:Part:Job"} {
			if schema == "constraints on both labels" && peer == "REMOVE n:Part" {
				continue // the other constraint still refuses a second node
			}
			for _, seed := range []string{"MERGE", "CREATE"} {
				for _, labels := range []string{"Job:Part", "Part:Job"} {
					for _, writeBehind := range []bool{false, true} {
						t.Run(fmt.Sprintf("%s/%s/%s/%s/writeBehind=%t", schema, peer, seed, labels, writeBehind), func(t *testing.T) {
							options := storage.BadgerOptions{InMemory: true}
							if writeBehind {
								options = storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: true, WriteBehindInterval: time.Hour}
							}
							engine, err := runtimeFixtureOwner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
							require.NoError(t, err)
							store := storage.NewNamespacedEngine(engine, "test")
							exec, other := NewStorageExecutor(store), NewStorageExecutor(store)
							pattern := "(n:" + labels + " {id: 1})"
							run := func(e *StorageExecutor, query string) *ExecuteResult {
								result, err := e.Execute(t.Context(), query, nil)
								require.NoError(t, err, query)
								return result
							}
							for _, statement := range append(setup, seed+" "+pattern+" SET n.name = 'old'", "BEGIN") {
								run(exec, statement)
							}
							t.Cleanup(func() { _, _ = exec.Execute(context.Background(), "ROLLBACK", nil) })
							require.Equal(t, [][]interface{}{{"old"}}, run(exec, "MATCH "+pattern+" RETURN n.name").Rows)
							run(other, "MATCH "+pattern+" "+peer)
							seen := run(exec, "MATCH "+pattern+" RETURN n.name").Rows
							if !writeBehind { // whose reads follow the current state
								require.Equal(t, [][]interface{}{{"old"}}, seen)
							}
							merged := run(exec, "MERGE "+pattern+" RETURN n.name")
							require.Equal(t, 1-len(seen), merged.Stats.NodesCreated)
							if len(seen) == 1 {
								require.Equal(t, seen, merged.Rows)
							}
						})
					}
				}
			}
		}
	}
}

// A repeated MERGE finds its node for every value a property can have, whoever
// made it, under every kind of index: one that does not keep the value, as a
// byte array, or files it where no lookup finds it, as an index over one property
// does with a duration, sends the MERGE to the label. For a new key of every other
// value the index is enough.
func TestMergeFindsItsNodeForEveryValue(t *testing.T) {
	const kept, readsLabel = false, true
	values := map[string]bool{
		"$bytes": readsLabel, "$none": readsLabel, "[date('2026-01-02')]": readsLabel, "[duration('PT26H')]": readsLabel, "[point({x: 1, y: 2})]": readsLabel, "duration('P1DT2H')": readsLabel, "duration('P1D') + duration('PT2H')": readsLabel,
		"1": kept, "1.5": kept, "'1'": kept, "true": kept, "[1, 2]": kept, "[1.0, 2.0]": kept, "['a', 'b']": kept, "[]": kept, "point({x: 1, y: 2})": kept, "date('2026-01-02')": kept, "localdatetime('2026-01-02T03:04:05')": kept,
		"datetime('2026-01-02T03:04:05Z')": kept, "datetime('2026-01-02T04:04:05+01:00')": kept, "time('03:04:05Z')": kept, "localtime('03:04:05')": kept, "localtime('23:00') + duration('PT2H')": kept,
	}
	for name, setup := range map[string]string{
		"index":                      "CREATE INDEX FOR (n:Job) ON (n.id)",
		"composite index":            "CREATE INDEX FOR (n:Job) ON (n.id, n.kind)",
		"composite index, id last":   "CREATE INDEX FOR (n:Job) ON (n.kind, n.id)",
		"constraint":                 "CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS UNIQUE",
		"constraint on second label": "CREATE CONSTRAINT FOR (n:Part) REQUIRE n.id IS UNIQUE",
		"unique pair":                "CREATE CONSTRAINT FOR (n:Job) REQUIRE (n.id, n.kind) IS UNIQUE",
	} {
		t.Run(name, func(t *testing.T) {
			store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
			exec, other := NewStorageExecutor(store), NewStorageExecutor(store)
			run := func(e *StorageExecutor, statement string) *ExecuteResult {
				result, err := e.Execute(t.Context(), statement, map[string]interface{}{"bytes": []byte{1, 2}, "none": []byte{}})
				require.NoError(t, err, statement)
				return result
			}
			run(exec, setup)
			for value, reads := range values {
				if strings.HasPrefix(value, "duration") && !strings.HasPrefix(name, "index") && !strings.HasPrefix(name, "constraint") {
					reads = kept // an index over two properties files a duration by its text
				}
				pattern := "(n:Job:Part {id: " + value + ", kind: 1})"
				for _, seed := range []string{"MERGE", "CREATE"} {
					for _, maker := range []*StorageExecutor{exec, other} {
						if made := run(maker, seed+" "+pattern); seed == "MERGE" {
							require.Equal(t, 1, made.Stats.NodesCreated, value)
							require.Equal(t, reads, maker.LastHotPathTrace().MergeScanFallbackUsed, "new key %s", value)
						}
						for range 2 {
							require.Zero(t, run(exec, "MERGE "+pattern).Stats.NodesCreated, "%s after %s", value, seed)
						}
						run(exec, "BEGIN")
						require.Zero(t, run(exec, "MERGE "+pattern).Stats.NodesCreated, "%s after %s, explicit", value, seed)
						run(exec, "ROLLBACK")
						run(exec, "MATCH (n) DELETE n")
					}
				}
			}
		})
	}
}

// A pattern finds the clock time that a sum gave through an index by the same clock
// time written out: its index key also has the day, so the miss is no proof.
func TestMatchFindsAnEqualClockTimeThroughAnIndex(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{"CREATE INDEX FOR (n:Shift) ON (n.start)", "CREATE (:Shift {start: localtime('23:00') + duration('PT2H')})"} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
	}
	require.Equal(t, int64(1), mergeCount(t, exec, "MATCH (n:Shift {start: localtime('01:00')}) RETURN count(n)"))
}

// An index lists one node and the transaction itself has taken it away: MATCH
// finds nothing and MERGE makes a node, for every value and every kind of index.
// The two judge an empty answer in places of their own (resolvePatternPropertySeek
// and mergeNodeIndexedCandidateIDs); this one they must judge alike.
func TestMatchAndMergeAgreeWhenTheTransactionEmptiesAnIndexAnswer(t *testing.T) {
	for _, setup := range []string{"CREATE INDEX FOR (n:Job) ON (n.id)", "CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS UNIQUE", "CREATE INDEX FOR (n:Job) ON (n.id, n.kind)"} {
		for _, value := range []string{"1", "'a'", "[1, 2]", "date('2026-01-02')", "localtime('01:00')", "point({x: 1, y: 2})", "duration('PT1H')", "$bytes"} {
			for _, away := range []string{"DELETE n", "SET n.id = 'moved'", "REMOVE n:Job"} {
				exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
				run := func(statement string) *ExecuteResult {
					result, err := exec.Execute(t.Context(), statement, map[string]interface{}{"bytes": []byte{1, 2}})
					require.NoError(t, err, statement)
					return result
				}
				for _, statement := range []string{setup, "CREATE (:Job {id: " + value + ", kind: 1, first: true})", "BEGIN", "MATCH (n:Job {first: true}) " + away} {
					run(statement)
				}
				pattern := "(n:Job {id: " + value + ", kind: 1})"
				require.Equal(t, int64(0), run("MATCH " + pattern + " RETURN count(n)").Rows[0][0], "%s, %s, %s", setup, value, away)
				require.Equal(t, 1, run("MERGE "+pattern).Stats.NodesCreated, "%s, %s, %s", setup, value, away)
				run("ROLLBACK")
			}
		}
	}
}

// MATCH asks a composite index only with values whose miss it believes
// (propertyIndexMissIsAuthoritative). Such an index can answer for all of them,
// so compositeIndexLookup need not say that it cannot.
func TestCompositeIndexAnswersForEveryValueWhoseMissMatchBelieves(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	_, err := NewStorageExecutor(store).Execute(t.Context(), "CREATE INDEX FOR (n:Job) ON (n.id, n.kind)", nil)
	require.NoError(t, err)
	indexes, err := store.GetSchema().SeekableCompositeIndexesForLabel(t.Context(), "Job")
	require.NoError(t, err)
	require.Len(t, indexes, 1)
	for _, value := range []interface{}{"a", "", true, false, 1, int8(1), int16(1), int32(1), int64(math.MaxInt64), uint(1), uint8(1), uint16(1), uint32(1), uint64(math.MaxUint64), float32(1), 1.5, math.NaN(), math.Inf(1)} {
		require.True(t, propertyIndexMissIsAuthoritative(value), "%T", value)
		for _, values := range [][]interface{}{{value}, {value, value}} {
			_, answered, err := readNodeIndex(t.Context(), store, store.GetSchema(), nodeIndexRead{label: "Job", composite: indexes[0], full: len(values) == 2}, values...)
			require.NoError(t, err)
			require.True(t, answered, "%T %v", value, value)
		}
	}
}

// Nothing of the nodes that MERGE made is copied by a later write, whichever
// way the statements reach their transaction.
func TestSmallWriteCopiesNoMergedNodes(t *testing.T) {
	paths := map[string][]string{
		"auto-commit":              {"CREATE (:Small)"},
		"explicit transaction":     {"BEGIN", "CREATE (:Small)", "COMMIT"},
		"CALL IN TRANSACTIONS":     {"UNWIND [1] AS i CALL (i) { CREATE (:Small) } IN TRANSACTIONS OF 1 ROW"},
		"apoc.periodic.iterate":    {"CALL apoc.periodic.iterate('UNWIND [1] AS i RETURN i', 'CREATE (:Small)', {batchSize: 1})"},
		"MERGE of an existing key": {"MERGE (n:Job {id: 0}) SET n.seen = true"},
	}
	for name, statements := range paths {
		t.Run(name, func(t *testing.T) {
			exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
			run := func(statement string) {
				_, err := exec.Execute(context.Background(), statement, nil)
				require.NoError(t, err, statement)
			}
			run("CREATE CONSTRAINT FOR (n:Job) REQUIRE n.id IS UNIQUE")
			run("MERGE (n:Job {id: 0})")
			cost := func() uint64 {
				const writes = 20
				least := uint64(math.MaxUint64) // of four: the first fills caches, the store works beside
				for range 4 {
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					for range writes {
						for _, statement := range statements {
							run(statement)
						}
					}
					runtime.ReadMemStats(&after)
					least = min(least, (after.TotalAlloc-before.TotalAlloc)/writes)
				}
				return least
			}
			empty := cost()
			run("UNWIND range(1, 5000) AS i MERGE (n:Job {id: i})")
			merged := cost()
			t.Logf("bytes allocated for one small write: %d, after 5,000 merged nodes %d", empty, merged)
			require.Less(t, merged, empty+empty/10)
		})
	}
}

// An index over two properties files a duration and a clock time by their text.
// The nodes that are not in the index yet, those of the transaction and those of
// the write-behind buffer, are found by the same key: MERGE makes no second one.
func TestMergeFindsUncommittedNodesUnderTheKeyOfACompositeIndex(t *testing.T) {
	spellings := [][2]string{{"duration('PT1H')", "duration('PT1H')"}, {"duration('PT60S')", "duration('PT1M')"}, {"duration('P1D') + duration('PT2H')", "duration('P1DT2H')"}, {"localtime('23:00') + duration('PT2H')", "localtime('01:00')"}, {"time('01:00Z')", "time('23:00Z') + duration('PT2H')"}, {"date('2026-01-02')", "date('2026-01-02')"}, {"1", "1.0"}}
	for schema, setup := range map[string]string{
		"index":       "CREATE INDEX FOR (n:Job) ON (n.k, n.z)",
		"key last":    "CREATE INDEX FOR (n:Job) ON (n.z, n.k)",
		"unique pair": "CREATE CONSTRAINT FOR (n:Job) REQUIRE (n.k, n.z) IS UNIQUE",
	} {
		for _, mode := range []struct {
			name                  string
			explicit, writeBehind bool
		}{{"explicit", true, false}, {"explicit, write-behind", true, true}, {"auto-commit, write-behind", false, true}} {
			for _, others := range []int{0, 20} { // more than a few pending nodes are found through an index of their own
				t.Run(fmt.Sprintf("%s/%s/%d others", schema, mode.name, others), func(t *testing.T) {
					options := storage.BadgerOptions{InMemory: true}
					if mode.writeBehind {
						options = storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: true, WriteBehindInterval: time.Hour}
					}
					engine, err := runtimeFixtureOwner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(options))
					require.NoError(t, err)
					exec := NewStorageExecutor(storage.NewNamespacedEngine(engine, "test"))
					run := func(query string) *ExecuteResult {
						result, err := exec.Execute(t.Context(), query, nil)
						require.NoError(t, err, query)
						return result
					}
					run(setup)
					for z, pair := range spellings {
						made, sought := fmt.Sprintf("MERGE (n:Job {k: %s, z: %d})", pair[0], z), fmt.Sprintf("MERGE (n:Job {k: %s, z: %d})", pair[1], z)
						if mode.explicit {
							run("BEGIN")
						}
						run(fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:Job {k: duration({days: i}), z: %d})", others, z))
						require.Equal(t, 1, run(made).Stats.NodesCreated, made)
						for range 2 {
							require.Zero(t, run(sought).Stats.NodesCreated, "%s after %s", sought, made)
						}
						run(fmt.Sprintf("MATCH (n:Job {k: %s, z: %d}) DELETE n", pair[0], z))
						require.Equal(t, 1, run(sought).Stats.NodesCreated, "%s after DELETE", sought)
						run(fmt.Sprintf("MATCH (n:Job {k: %s, z: %d}) SET n.k = 'moved away'", pair[1], z))
						require.Equal(t, 1, run(made).Stats.NodesCreated, "%s after SET moved the node away", made)
						run(fmt.Sprintf("MATCH (n:Job {k: %s, z: %d}) DELETE n", pair[0], z))
						run(fmt.Sprintf("MATCH (n:Job {k: 'moved away', z: %d}) SET n.k = %s", z, pair[0]))
						require.Zero(t, run(sought).Stats.NodesCreated, "%s after SET moved a node to the key", sought)
						if mode.explicit {
							run("COMMIT")
						}
						require.Zero(t, run(sought).Stats.NodesCreated, "%s at the end", sought)
					}
				})
			}
		}
	}
}

// Every other value stands for itself in the pending view: points with -0.0 and
// 0.0 are equal, though their texts differ.
func TestMergeFindsAnUncommittedPointWithTheOtherZero(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	zero, negative := map[string]interface{}{"x": 0.0}, map[string]interface{}{"x": math.Copysign(0, -1)}
	for i, statement := range []string{"CREATE INDEX FOR (n:Job) ON (n.k, n.z)", "BEGIN", "MERGE (n:Job {k: point({x: $x, y: 1}), z: 1})"} {
		_, err := exec.Execute(t.Context(), statement, negative)
		require.NoError(t, err, "statement %d", i)
	}
	for _, others := range []int{0, 20} {
		_, err := exec.Execute(t.Context(), fmt.Sprintf("UNWIND range(1, %d) AS i CREATE (:Job {k: i, z: 1})", others), nil)
		require.NoError(t, err)
		result, err := exec.Execute(t.Context(), "MERGE (n:Job {k: point({x: $x, y: 1}), z: 1})", zero)
		require.NoError(t, err)
		require.Zero(t, result.Stats.NodesCreated, "%d others", others)
	}
	_, err := exec.Execute(t.Context(), "ROLLBACK", nil)
	require.NoError(t, err)
}
