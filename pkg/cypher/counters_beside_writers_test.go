package cypher

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type counterForm struct{ name, write, read string }

// countersOfAStatement read a value under the write lock and write it again. Each adds
// one to what read returns.
var countersOfAStatement = []counterForm{
	{name: "node", write: "MATCH (n:N {id: 'n'}) SET n.x = n.x + 1", read: "MATCH (n:N) RETURN n.x"},
	{name: "node, map", write: "MATCH (n:N {id: 'n'}) SET n += {x: n.x + 1}", read: "MATCH (n:N) RETURN n.x"},
	{name: "node, returned", write: "MATCH (n:N {id: 'n'}) SET n.x = n.x + 1 RETURN n.x", read: "MATCH (n:N) RETURN n.x"},
	{name: "node reached from a locked one", write: "MATCH (h:H) SET h.t = 1 WITH h MATCH (h)-[:OF]->(n:N) SET n.x = n.x + 1", read: "MATCH (n:N) RETURN n.x"},
	{name: "relationship", write: "MATCH (:N {id: 'n'})-[r:R]->() SET r.x = r.x + 1", read: "MATCH ()-[r:R]->() RETURN r.x"},
	{name: "relationship of a locked node", write: "MATCH (n:N {id: 'n'}) SET n.t = 1 WITH n MATCH (n)-[r:R]->() SET r.x = r.x + 1", read: "MATCH ()-[r:R]->() RETURN r.x"},
	{name: "MERGE of a node, ON MATCH", write: "MERGE (n:N {id: 'n'}) ON MATCH SET n.x = n.x + 1", read: "MATCH (n:N) RETURN n.x"},
	{name: "MERGE of a node, SET", write: "MERGE (n:N {id: 'n'}) SET n.x = n.x + 1", read: "MATCH (n:N) RETURN n.x"},
	{name: "MERGE of a relationship, ON MATCH", write: "MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) MERGE (a)-[r:R]->(b) ON MATCH SET r.x = r.x + 1", read: "MATCH ()-[r:R]->() RETURN r.x"},
	{name: "MERGE of a relationship, SET", write: "MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) MERGE (a)-[r:R]->(b) SET r.x = r.x + 1", read: "MATCH ()-[r:R]->() RETURN r.x"},
	{name: "MERGE of a relationship, its end", write: "MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) MERGE (a)-[r:R]->(b) ON MATCH SET b.x = b.x + 1", read: "MATCH (b:M) RETURN b.x"},
	{name: "MERGE of a path, ON MATCH", write: "MATCH (a:N {id: 'n'}) MERGE (a)-[r:R]->(b:M {id: 'm'}) ON MATCH SET r.x = r.x + 1", read: "MATCH ()-[r:R]->() RETURN r.x"},
	{name: "text of a procedure", write: "CALL apoc.cypher.doIt('MATCH (n:N {id: \"n\"}) SET n.x = n.x + 1', {}) YIELD value RETURN value", read: "MATCH (n:N) RETURN n.x"},
	{name: "text of a procedure, returned", write: "CALL apoc.cypher.doIt('MATCH (n:N {id: \"n\"}) SET n.x = n.x + 1 RETURN n', {}) YIELD value RETURN value.n.x", read: "MATCH (n:N) RETURN n.x"},
	{name: "text of a procedure, MERGE", write: "CALL apoc.cypher.doIt('MATCH (a:N {id: \"n\"}), (b:M {id: \"m\"}) MERGE (a)-[r:R]->(b) ON MATCH SET r.x = r.x + 1', {}) YIELD value RETURN value", read: "MATCH ()-[r:R]->() RETURN r.x"},
	{name: "vector procedure", write: "MATCH (n:N {id: 'n'}) CALL db.create.setNodeVectorProperty(n, 'v', [1.0]) SET n.x = n.x + 1", read: "MATCH (n:N) RETURN n.x"},
}

// counterStores hands out databases with the graph of the counters.
func counterStores(t *testing.T, writeBehind bool) func() (storage.Engine, *StorageExecutor) {
	t.Helper()
	stores := newOldValueStores(t, writeBehind)
	return func() (storage.Engine, *StorageExecutor) {
		stores.count++
		store := storage.NewNamespacedEngine(stores.base, "counter"+strconv.Itoa(stores.count))
		setup := NewStorageExecutor(store)
		for _, statement := range []string{
			"CREATE (n:N {id: 'n', x: 0, t: 0, v: 0})-[:R {x: 0}]->(:M {id: 'm', x: 0}), (:H {t: 0})-[:OF]->(n), (:O {id: 1})",
			"CREATE (:N:M {id: 'none'})-[:S {x: 0}]->(:M {id: 'none'})", "MATCH (n {id: 'none'}) DETACH DELETE n",
		} {
			_, err := setup.Execute(t.Context(), statement, nil)
			require.NoError(t, err, statement)
		}
		return store, setup
	}
}

// What a statement reads under the write lock is what it rests on, whatever it was
// handed before: neither a commit between BEGIN and its first read nor one while it
// waits for the lock refuses a counter, and none is lost.
func TestCounterRestsOnWhatItReadsUnderTheLock(t *testing.T) {
	for _, writeBehind := range []bool{false, true} {
		next := counterStores(t, writeBehind)
		for _, form := range countersOfAStatement {
			for _, moment := range []struct {
				name           string
				explicit       bool
				before, waited bool
			}{
				{"changed after BEGIN", true, true, false}, {"changed while it waits", true, false, true}, {"both", true, true, true},
				{"changed while it waits, autocommit", false, false, true},
			} {
				for _, scoped := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s, %s, write-behind %t, fine-grained rights %t", form.name, moment.name, writeBehind, scoped), func(t *testing.T) {
						ctx := t.Context()
						if scoped {
							ctx = rightsContext(t, ctx)
						}
						store, setup := next()
						want := int64(1)
						writer := NewStorageExecutor(store)
						if moment.explicit {
							writer = beginTransactionForStaleWriteTest(t, ctx, store, "writer")
							_, err := writer.Execute(ctx, "MATCH (o:O) RETURN o.id", nil)
							require.NoError(t, err)
						}
						if moment.before {
							_, err := setup.Execute(t.Context(), form.write, nil)
							require.NoError(t, err)
							want++
						}
						var err error
						if moment.waited {
							holder := beginTransactionForStaleWriteTest(t, t.Context(), store, "holder")
							_, held := holder.Execute(t.Context(), form.write, nil)
							require.NoError(t, held)
							want++
							waits, ended := make(chan struct{}, 64), make(chan struct{})
							restore := storage.SetUniqueKeyLockWaitHookForTesting(func() { waits <- struct{}{} })
							defer restore()
							go func() {
								defer close(ended)
								_, err = writer.Execute(ctx, form.write, nil)
							}()
							select {
							case <-waits:
							case <-ended:
								t.Error("the writer did not wait")
							}
							_, held = holder.Execute(t.Context(), "COMMIT", nil)
							<-ended
							require.NoError(t, held)
						} else {
							_, err = writer.Execute(ctx, form.write, nil)
						}
						require.NoError(t, err)
						if moment.explicit {
							_, err = writer.Execute(ctx, "COMMIT", nil)
							require.NoError(t, err)
						}
						got, err := setup.Execute(t.Context(), form.read, nil)
						require.NoError(t, err)
						require.Equal(t, [][]any{{want}}, got.Rows)
					})
				}
			}
		}
	}
}

// Many clients that count at once: each count is there, and no client has to repeat.
func TestCountersOfManyClientsAreNotRefused(t *testing.T) {
	const clients, rounds = 6, 5
	for _, writeBehind := range []bool{false, true} {
		next := counterStores(t, writeBehind)
		for _, form := range append(countersOfAStatement[:len(countersOfAStatement):len(countersOfAStatement)],
			counterForm{name: "MERGE that makes it first", write: "MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) MERGE (a)-[r:S]->(b) ON CREATE SET r.x = 1 ON MATCH SET r.x = r.x + 1", read: "MATCH ()-[r:S]->() RETURN r.x"},
			counterForm{name: "deleted and made again", write: "MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) SET a.t = 1 WITH a, b MATCH (a)-[r:R]->(b) WITH a, b, r, r.x AS x DELETE r CREATE (a)-[:R {x: x + 1}]->(b)", read: "MATCH ()-[r:R]->() RETURN r.x"},
		) {
			for _, explicit := range []bool{false, true} {
				for _, scoped := range []bool{false, true} {
					t.Run(fmt.Sprintf("%s, transaction %t, write-behind %t, fine-grained rights %t", form.name, explicit, writeBehind, scoped), func(t *testing.T) {
						ctx := t.Context()
						if scoped {
							ctx = rightsContext(t, ctx)
						}
						store, setup := next()
						var refused []string
						var mu sync.Mutex
						var done sync.WaitGroup
						for range clients {
							done.Add(1)
							go func() {
								defer done.Done()
								for range rounds {
									if err := runMergeStatement(ctx, store, explicit, form.write, nil); err != nil {
										mu.Lock()
										refused = append(refused, err.Error())
										mu.Unlock()
									}
								}
							}()
						}
						done.Wait()
						got, err := setup.Execute(context.Background(), form.read, nil)
						require.NoError(t, err)
						require.Equal(t, [][]any{{int64(clients*rounds - len(refused))}}, got.Rows, "no count is lost")
						require.Empty(t, refused, "%d of %d", len(refused), clients*rounds)
					})
				}
			}
		}
	}
}

// A statement keeps the plan of its reads that it began with, although the cache has let
// go of it or another client has put its own one there: a statement that many clients
// send for the first time at once is planned by each of them.
func TestStatementKeepsThePlanOfItsReads(t *testing.T) {
	prior := PluginFunctionLookup
	t.Cleanup(func() { PluginFunctionLookup = prior })
	forgotten := 0
	PluginFunctionLookup = checkedTestLookup(func(name string) (interface{}, bool) {
		if name != "test.forget" {
			return nil, false
		}
		return func(context.Context) (int64, error) {
			forgotten++
			for index := range mutationReadPlans.shards {
				shard := &mutationReadPlans.shards[index]
				shard.mu.Lock()
				clear(shard.m)
				shard.mu.Unlock()
			}
			return 0, nil
		}, true
	})
	next := counterStores(t, false)
	for _, form := range []struct{ write, read string }{
		{"CALL apoc.cypher.doIt('MATCH (n:N {id: \"n\"}) WHERE test.forget() = 0 SET n.x = n.x + 1', {}) YIELD value RETURN value", "MATCH (n:N) RETURN n.x"},
		{"UNWIND [1] AS i CALL (i) { MATCH (n:N {id: 'n'}) WHERE test.forget() = 0 SET n.x = n.x + 1 }", "MATCH (n:N) RETURN n.x"},
		{"MATCH (n:N {id: 'n'}) WHERE test.forget() = 0 FOREACH (i IN [1] | SET n.x = n.x + 1)", "MATCH (n:N) RETURN n.x"},
		{"UNWIND [1] AS i MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) WHERE test.forget() = 0 CALL (a, b) { MERGE (a)-[r:R]->(b) ON MATCH SET r.x = r.x + 1 }", "MATCH ()-[r:R]->() RETURN r.x"},
		{"PROFILE MATCH (n:N {id: 'n'}) WHERE test.forget() = 0 SET n.x = n.x + 1", "MATCH (n:N) RETURN n.x"},
		{"MATCH (n:N {id: 'n'}) WHERE test.forget() = 0 SET n.x = n.x + 1", "MATCH (n:N) RETURN n.x"},
		{"MATCH (:N {id: 'n'})-[r:R]->() WHERE test.forget() = 0 SET r.x = r.x + 1", "MATCH ()-[r:R]->() RETURN r.x"},
		{"MATCH (a:N {id: 'n'}), (b:M {id: 'm'}) WHERE test.forget() = 0 MERGE (a)-[r:R]->(b) ON MATCH SET r.x = r.x + 1", "MATCH ()-[r:R]->() RETURN r.x"},
	} {
		t.Run(form.write, func(t *testing.T) {
			store, setup := next()
			writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
			_, err := writer.Execute(t.Context(), "MATCH (o:O) RETURN o.id", nil)
			require.NoError(t, err)
			for _, exec := range []*StorageExecutor{setup, writer} {
				_, err = exec.Execute(t.Context(), form.write, nil)
				require.NoError(t, err)
			}
			_, err = writer.Execute(t.Context(), "COMMIT", nil)
			require.NoError(t, err)
			got, err := setup.Execute(t.Context(), form.read, nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(2)}}, got.Rows)
		})
	}
	require.NotZero(t, forgotten)
}

// A text that a procedure runs is refused for a value that it read before the lock, and
// not for what the statement around it may still read of what it returns.
func TestTextOfAProcedureRestsOnItsOwnReads(t *testing.T) {
	next := counterStores(t, false)
	for _, form := range []struct {
		name, text string
		refused    bool
	}{
		{"counter", "MATCH (n:N {id: $id}) SET n.x = n.x + 1", false},
		{"counter, returned", "MATCH (n:N {id: $id}) SET n.x = n.x + 1 RETURN n", false},
		{"old value copied", "MATCH (n:N {id: $id}) CREATE (:M {x: n.x})", true},
		{"old value written", "MATCH (n:N {id: $id}) WITH n, n.x AS old SET n.x = old + 1", true},
		{"old value returned", "MATCH (n:N {id: $id}) WITH n, n.x AS old SET n.x = 7 RETURN old", true},
	} {
		for _, change := range []string{"SET n.x = n.x + 1", "SET n.t = 1"} {
			t.Run(form.name+", "+change, func(t *testing.T) {
				store, setup := next()
				writer := beginTransactionForStaleWriteTest(t, t.Context(), store, "writer")
				_, err := writer.Execute(t.Context(), "MATCH (o:O) RETURN o.id", nil)
				require.NoError(t, err)
				_, err = setup.Execute(t.Context(), "MATCH (n:N) "+change, nil)
				require.NoError(t, err)
				_, err = writer.Execute(t.Context(), "CALL apoc.cypher.doIt($text, {id: 'n'}) YIELD value RETURN value", map[string]any{"text": form.text})
				require.NoError(t, err)
				_, err = writer.Execute(t.Context(), "COMMIT", nil)
				if form.refused && change == "SET n.x = n.x + 1" {
					require.ErrorIs(t, err, storage.ErrConflict)
				} else if !form.refused {
					require.NoError(t, err)
				}
			})
		}
	}
}
