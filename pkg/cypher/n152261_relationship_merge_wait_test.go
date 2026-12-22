package cypher

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestRelationshipMergeWaitsForConcurrentCreator(t *testing.T) {
	for _, tc := range []struct {
		name, first, second, firstEnd string
	}{
		{
			name:     "directed",
			first:    "MATCH (a:A {id:'a'}), (b:B {id:'b'}) MERGE (a)-[r:LINK {id:'k'}]->(b) SET r.v=$v RETURN r.v",
			second:   "MATCH (a:A {id:'a'}), (b:B {id:'b'}) MERGE (a)-[r:LINK {id:'k'}]->(b) SET r.v=$v RETURN r.v",
			firstEnd: "COMMIT",
		},
		{
			name:     "creator rollback",
			first:    "MATCH (a:A {id:'a'}), (b:B {id:'b'}) MERGE (a)-[r:LINK {id:'k'}]->(b) SET r.v=$v RETURN r.v",
			second:   "MATCH (a:A {id:'a'}), (b:B {id:'b'}) MERGE (a)-[r:LINK {id:'k'}]->(b) SET r.v=$v RETURN r.v",
			firstEnd: "ROLLBACK",
		},
		{
			name:     "undirected reverse bindings",
			first:    "MATCH (a:A {id:'a'}), (b:B {id:'b'}) MERGE (a)-[r:LINK {id:'k'}]-(b) SET r.v=$v RETURN r.v",
			second:   "MATCH (b:B {id:'b'}), (a:A {id:'a'}) MERGE (b)-[r:LINK {id:'k'}]-(a) SET r.v=$v RETURN r.v",
			firstEnd: "COMMIT",
		},
	} {
		for _, backend := range []struct {
			name  string
			store func(*testing.T) storage.Engine
		}{
			{"memory", func(t *testing.T) storage.Engine {
				return storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
			}},
			{"durable Badger", func(t *testing.T) storage.Engine {
				base, err := fixtureowner.OwnResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngine(t.TempDir()))
				require.NoError(t, err)
				return storage.NewNamespacedEngine(base, "test")
			}},
		} {
			t.Run(tc.name+"/"+backend.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				store := backend.store(t)
				setup := NewStorageExecutor(store)
				for _, query := range []string{
					"CREATE CONSTRAINT a_id FOR (n:A) REQUIRE n.id IS UNIQUE",
					"CREATE CONSTRAINT b_id FOR (n:B) REQUIRE n.id IS UNIQUE",
					"CREATE CONSTRAINT link_id FOR ()-[r:LINK]-() REQUIRE r.id IS UNIQUE",
					"CREATE (:A {id:'a'})",
					"CREATE (:B {id:'b'})",
				} {
					_, err := setup.Execute(ctx, query, nil)
					require.NoError(t, err)
				}
				first, second := NewStorageExecutor(store), NewStorageExecutor(store)
				_, err := first.Execute(ctx, "BEGIN", nil)
				require.NoError(t, err)
				defer first.Execute(context.Background(), "ROLLBACK", nil)
				_, err = second.Execute(ctx, "BEGIN", nil)
				require.NoError(t, err)
				defer second.Execute(context.Background(), "ROLLBACK", nil)
				_, err = first.Execute(ctx, tc.first, map[string]interface{}{"v": int64(1)})
				require.NoError(t, err)

				waited := fixtureowner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 1)
				done := make(chan error, 1)
				go func() {
					_, callErr := second.Execute(ctx, tc.second, map[string]interface{}{"v": int64(2)})
					done <- callErr
				}()
				select {
				case <-waited:
				case err := <-done:
					t.Fatalf("relationship MERGE returned before its peer committed: %v", err)
				case <-ctx.Done():
					t.Fatalf("relationship MERGE never reached the held identity lock: %v", ctx.Err())
				}
				select {
				case err := <-done:
					t.Fatalf("relationship MERGE returned while its peer held the identity lock: %v", err)
				default:
				}
				_, err = first.Execute(ctx, tc.firstEnd, nil)
				require.NoError(t, err)
				select {
				case err := <-done:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatalf("relationship MERGE did not finish after peer %s: %v", tc.firstEnd, ctx.Err())
				}
				_, err = second.Execute(ctx, "COMMIT", nil)
				require.NoError(t, err)
				result, err := setup.Execute(ctx, "MATCH ()-[r:LINK {id:'k'}]->() RETURN count(r), max(r.v)", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(1), int64(2)}}, result.Rows)
			})
		}
	}
}

// TestRelationshipMergeBatchesDoNotRefuse uses the same sorted, overlapping
// auto-commit shape that refused relationship creates in N152-261. The default
// size keeps the package test bounded; N152261_REPORT_SCALE exercises the
// reporter's 120 batches of 100 rows from 400 identities.
func TestRelationshipMergeBatchesDoNotRefuse(t *testing.T) {
	const workers = 8
	batches, rowsPerBatch, keys := 16, 25, 100
	if os.Getenv("N152261_REPORT_SCALE") == "1" {
		batches, rowsPerBatch, keys = 120, 100, 400
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
	setup := NewStorageExecutor(store)
	for _, ddl := range []string{
		"CREATE CONSTRAINT claim_id FOR (n:Claim) REQUIRE n.id IS UNIQUE",
		"CREATE CONSTRAINT link_id FOR ()-[r:LINK]-() REQUIRE r.id IS UNIQUE",
	} {
		_, err := setup.Execute(ctx, ddl, nil)
		require.NoError(t, err)
	}
	ids := make([]interface{}, keys)
	for i := range ids {
		ids[i] = fmt.Sprintf("k%03d", i)
	}
	_, err := setup.Execute(ctx, "UNWIND $ids AS id CREATE (:Claim {id: id})", map[string]interface{}{"ids": ids})
	require.NoError(t, err)

	const query = `UNWIND $rows AS row
		MATCH (a:Claim {id: row.a}), (b:Claim {id: row.b})
		MERGE (a)-[r:LINK {id: row.k}]->(b)
		SET r.v = row.v
		RETURN count(r)`
	type outcome struct {
		batch int
		count interface{}
		err   error
	}
	jobs := make(chan int, batches)
	for i := 0; i < batches; i++ {
		jobs <- i
	}
	close(jobs)
	results := make(chan outcome, batches)
	start := make(chan struct{})
	var done sync.WaitGroup
	for client := 0; client < workers; client++ {
		done.Add(1)
		go func() {
			defer done.Done()
			exec := NewStorageExecutor(store)
			<-start
			for batch := range jobs {
				rows := make([]interface{}, rowsPerBatch)
				for offset := range rows {
					key := (batch%(keys/rowsPerBatch))*rowsPerBatch + offset
					rows[offset] = map[string]interface{}{
						"a": fmt.Sprintf("k%03d", key),
						"b": fmt.Sprintf("k%03d", (key+1)%keys),
						"k": fmt.Sprintf("k%03d", key),
						"v": batch,
					}
				}
				result, callErr := exec.Execute(ctx, query, map[string]interface{}{"rows": rows})
				var count interface{}
				if callErr == nil && len(result.Rows) == 1 && len(result.Rows[0]) == 1 {
					count = result.Rows[0][0]
				}
				results <- outcome{batch: batch, count: count, err: callErr}
			}
		}()
	}
	close(start)
	done.Wait()
	close(results)
	for item := range results {
		require.NoError(t, item.err, "batch %d", item.batch)
		require.EqualValues(t, rowsPerBatch, item.count, "batch %d reported a false success", item.batch)
	}
	result, err := setup.Execute(ctx, "MATCH ()-[r:LINK]->() RETURN count(r)", nil)
	require.NoError(t, err)
	require.EqualValues(t, keys, result.Rows[0][0])
}
