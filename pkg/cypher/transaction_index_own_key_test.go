package cypher

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// pollCountingContext counts how often a statement asks whether it was
// cancelled. A lookup asks once for each entry and each node it looks at.
type pollCountingContext struct {
	context.Context
	polls *atomic.Int64
}

func (c pollCountingContext) Err() error {
	c.polls.Add(1)
	return c.Context.Err()
}

func newOwnKeyStore(t testing.TB) *storage.NamespacedEngine {
	t.Helper()
	base, err := fixtureowner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineInMemory())
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, base.Close()) })
	return storage.NewNamespacedEngine(base, "ownkey")
}

func mustExecute(t testing.TB, exec *StorageExecutor, query string, params map[string]any) [][]any {
	t.Helper()
	result, err := exec.Execute(t.Context(), query, params)
	require.NoError(t, err, query)
	return result.Rows
}

// Statements that find their nodes by key, for reading and as the targets of
// SET and MERGE, cost the same in an open transaction whether others changed
// few or many nodes since its BEGIN.
func TestKeyedStatementsInOpenTransactionCostTheirOwnKeysOnly(t *testing.T) {
	const things, others, keys = 1200, 2400, 10
	statements := map[string]struct {
		query string
		count int64
	}{
		"MATCH":                        {"UNWIND range($from, $from+9) AS i MATCH (t:Thing {id: i}) RETURN count(t)", keys},
		"MATCH, SET":                   {"UNWIND range($from, $from+9) AS i MATCH (t:Thing {id: i}) SET t.n = 1 RETURN count(t)", keys},
		"MATCH WHERE, SET":             {"UNWIND range($from, $from+9) AS i MATCH (t:Thing) WHERE t.id = i SET t.n = 1 RETURN count(t)", keys},
		"MATCH, absent key":            {"UNWIND range($from, $from+9) AS i MATCH (t:Thing {id: -1 - i}) RETURN count(t)", 0},
		"MERGE, existing key":          {"UNWIND range($from, $from+9) AS i MERGE (t:Thing {id: i}) SET t.n = 1 RETURN count(t)", keys},
		"MERGE, new key":               {"UNWIND range($from, $from+9) AS i MERGE (t:Thing {id: 1000000 + i}) RETURN count(t)", keys},
		"composite index":              {"UNWIND range($from, $from+9) AS i MATCH (t:Thing {a: i, b: i}) SET t.n = 1 RETURN count(t)", keys},
		"composite index, first part":  {"UNWIND range($from, $from+9) AS i MATCH (t:Thing {a: i}) RETURN count(t)", keys},
		"composite, first part, SET":   {"UNWIND range($from, $from+9) AS i MATCH (t:Thing {a: i}) SET t.n = 1 RETURN count(t)", keys},
		"composite index, MERGE a new": {"UNWIND range($from, $from+9) AS i MERGE (t:Thing {a: 1000000 + i, b: i}) RETURN count(t)", keys},
	}
	// The first round of a statement also pays for what is prepared once.
	work := func(changed int) map[string][2]int64 {
		store := newOwnKeyStore(t)
		peer := NewStorageExecutor(store)
		mustExecute(t, peer, "CREATE INDEX thing_id FOR (n:Thing) ON (n.id)", nil)
		mustExecute(t, peer, "CREATE INDEX thing_a_b FOR (n:Thing) ON (n.a, n.b)", nil)
		mustExecute(t, peer, "UNWIND range(0, $n-1) AS i CREATE (:Thing {id: i, a: i, b: i, n: 0})", map[string]any{"n": things})
		mustExecute(t, peer, "UNWIND range(0, $n-1) AS i CREATE (:Other {id: i, n: 0})", map[string]any{"n": others})
		steps := make(map[string][2]int64)
		for name, statement := range statements {
			exec := NewStorageExecutor(store)
			mustExecute(t, exec, "BEGIN", nil)
			mustExecute(t, exec, "MATCH (t:Thing {id: 0}) RETURN t.n", nil)
			mustExecute(t, peer, "MATCH (o:Other) WHERE o.id < $n SET o.n = o.n + 1", map[string]any{"n": changed})
			mustExecute(t, peer, "MATCH (t:Thing) WHERE t.id >= $from SET t.b = t.b + 1", map[string]any{"from": things - changed/4})
			var rounds [2]int64
			for round := range rounds {
				ctx := pollCountingContext{Context: t.Context(), polls: new(atomic.Int64)}
				result, err := exec.Execute(ctx, statement.query, map[string]any{"from": 100 + 20*round})
				require.NoError(t, err, name)
				total := int64(0)
				for _, row := range result.Rows {
					total += row[0].(int64)
				}
				require.Equal(t, statement.count, total, name)
				rounds[round] = ctx.polls.Load()
			}
			steps[name] = rounds
			mustExecute(t, exec, "ROLLBACK", nil)
		}
		return steps
	}
	work(8) // fills the caches of the process, which would count for the first only
	few, many := work(8), work(others)
	for name, rounds := range many {
		t.Logf("%-30s %6d steps beside 8 changed nodes, %6d beside %d", name, few[name], rounds, others)
		for round, steps := range rounds {
			assert.LessOrEqual(t, steps, few[name][round]+50, "%s, round %d", name, round+1)
		}
	}
}

// The implicit transaction of a coordinated statement has an owner and looks
// keys up as of its snapshot, as an explicit one does. A statement of its own
// does not, and keeps no index entries.
func TestImplicitTransactionWithAnOwnerUsesTheIndexesOfItsSnapshot(t *testing.T) {
	store := newOwnKeyStore(t)
	peer := NewStorageExecutor(store)
	mustExecute(t, peer, "CREATE INDEX thing_id FOR (n:Thing) ON (n.id)", nil)
	mustExecute(t, peer, "UNWIND range(1, 300) AS i CREATE (:Thing {id: i})", nil)
	exec := NewStorageExecutor(store)
	engines := exec.resolveImplicitTxEngines()
	require.NoError(t, exec.beginNativeTransaction(t.Context(), engines.txEngine, transactionStart{implicit: true, namespace: engines.namespace}, nil))
	t.Cleanup(func() { _, _ = exec.Execute(context.Background(), "ROLLBACK", nil) })
	mustExecute(t, peer, "MATCH (t:Thing) WHERE t.id <= 100 SET t.id = -t.id", nil)
	for id, want := range map[int64]int{7: 1, -7: 0, 200: 1} {
		result, err := exec.Execute(t.Context(), "PROFILE MATCH (t:Thing {id: $id}) RETURN t.id", map[string]any{"id": id})
		require.NoError(t, err)
		require.Len(t, result.Rows, want, "id %d", id)
		plan, ok := result.Metadata["plan"].(*ExecutionPlan)
		require.True(t, ok)
		require.Less(t, plan.TotalDBHits, int64(40), "the index must answer for id %d", id)
	}
}

// A MERGE of its own looks its key up once, like the same MERGE in a transaction
// beside which nobody writes: there are no nodes of others to look for.
func TestMergeOutsideATransactionLooksItsKeyUpOnce(t *testing.T) {
	const keys = 50
	store := newOwnKeyStore(t)
	exec := NewStorageExecutor(store)
	mustExecute(t, exec, "CREATE INDEX thing_id FOR (n:Thing) ON (n.id)", nil)
	mustExecute(t, exec, "UNWIND range(1, 300) AS i CREATE (:Thing {id: i, name: 'n' + toString(i)})", nil)
	for _, property := range []string{"id", "name"} {
		hits := func() (total int64) {
			for i := range keys {
				value := any(int64(100 + i))
				if property == "name" {
					value = fmt.Sprintf("n%d", 100+i)
				}
				result, err := exec.Execute(t.Context(), "PROFILE MERGE (t:Thing {"+property+": $value}) RETURN t.id", map[string]any{"value": value})
				require.NoError(t, err)
				require.Equal(t, [][]any{{int64(100 + i)}}, result.Rows)
				plan, ok := result.Metadata["plan"].(*ExecutionPlan)
				require.True(t, ok)
				total += plan.TotalDBHits
			}
			return total
		}
		own := hits()
		mustExecute(t, exec, "BEGIN", nil)
		inTransaction := hits()
		mustExecute(t, exec, "ROLLBACK", nil)
		t.Logf("%d MERGE by %s: %d hits on their own, %d in a transaction", keys, property, own, inTransaction)
		assert.LessOrEqual(t, own, inTransaction, property)
	}
}

// Clients that each MERGE new keys of their own in transactions finish, find
// their own nodes, and create each key once.
func TestTransactionsMergingNewKeysBesideEachOther(t *testing.T) {
	const writers, rounds, keys = 8, 6, 25
	store := newOwnKeyStore(t)
	setup := NewStorageExecutor(store)
	mustExecute(t, setup, "CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", nil)
	mustExecute(t, setup, "UNWIND range(1, 2000) AS i CREATE (:Doc {id: 'old-' + toString(i)})", nil)
	var group sync.WaitGroup
	failed := make(chan error, writers)
	for w := range writers {
		group.Add(1)
		go func() {
			defer group.Done()
			for round := range rounds {
				exec := NewStorageExecutor(store)
				for _, statement := range []string{
					"BEGIN",
					"UNWIND range(1, $keys) AS i MERGE (d:Doc {id: $own + toString(i)}) ON CREATE SET d.by = $w",
					"UNWIND range(1, $keys) AS i MERGE (d:Doc {id: $own + toString(i)}) ON CREATE SET d.twice = true",
					"UNWIND range(1, $keys) AS i MATCH (d:Doc {id: $own + toString(i)}) SET d.seen = true",
					"COMMIT",
				} {
					if _, err := exec.Execute(t.Context(), statement, map[string]any{"keys": keys, "w": w, "own": fmt.Sprintf("w%d-%d-", w, round)}); err != nil {
						failed <- fmt.Errorf("writer %d, round %d, %s: %w", w, round, statement, err)
						return
					}
				}
			}
		}()
	}
	group.Wait()
	select {
	case err := <-failed:
		t.Fatal(err)
	default:
	}
	rows := mustExecute(t, setup, "MATCH (d:Doc) WHERE d.by IS NOT NULL RETURN count(d), count(DISTINCT d.id), count(d.twice), count(d.seen)", nil)
	want := int64(writers * rounds * keys)
	require.Equal(t, [][]any{{want, want, int64(0), want}}, rows)
}
