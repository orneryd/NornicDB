package cypher

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"testing"
	"time"

	runtimeFixtureOwner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestKeptUniqueValueRaces updates nodes without changing their unique value
// while other clients create, delete, change and MERGE the same values, take
// the label away and give it back, and drop and create the constraint.
func TestKeptUniqueValueRaces(t *testing.T) {
	const values = 3
	set := []string{"MATCH (n:K {id: $k}) SET n.z = $i"}
	lose := []string{"MATCH (n:K {id: $k}) REMOVE n:K", "MATCH (n:Any {id: $k}) SET n:K"}
	change := []string{"MATCH (n:K {id: $k}) SET n.id = $k + 100", "MATCH (n:K {id: $k + 100}) SET n.id = $k"}
	for _, scenario := range []struct {
		name    string
		clients [][]string
		schema  bool
	}{
		{"writers", [][]string{set, set, {"CREATE (:K:Any {id: $k})"}, {"MERGE (n:K {id: $k}) ON CREATE SET n:Any SET n.m = $i"},
			{"MATCH (n:K {id: $k}) DETACH DELETE n", "CREATE (:K:Any {id: $k})"}, {"MATCH (n:K {id: $k}) DELETE n"}, change, lose}, false},
		// Without the rule a CREATE may repeat a value, so these clients only
		// change nodes that exist.
		{"constraint dropped and created", [][]string{set, set, change, lose}, true},
	} {
		for _, buffered := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/buffered=%v", scenario.name, buffered), func(t *testing.T) {
				engine, err := runtimeFixtureOwner.TrackResult[*storage.BadgerEngine](t, storage.ErrStorageClosed)(storage.NewBadgerEngineWithOptions(storage.BadgerOptions{DataDir: t.TempDir(), WriteBehind: buffered, WriteBehindInterval: 2 * time.Millisecond}))
				require.NoError(t, err)
				t.Cleanup(func() { _ = engine.Close() })
				store := storage.NewNamespacedEngine(engine, "test")
				setup := NewStorageExecutor(store)
				run := func(query string, params map[string]any) ([][]any, error) {
					result, err := setup.Execute(context.Background(), query, params)
					if err != nil {
						return nil, err
					}
					return result.Rows, nil
				}
				const rule = "CREATE CONSTRAINT k_id FOR (n:K) REQUIRE n.id IS UNIQUE"
				_, err = run(rule, nil)
				require.NoError(t, err)
				_, err = run("UNWIND range(0, $n) AS k CREATE (:K:Any {id: k})", map[string]any{"n": values - 1})
				require.NoError(t, err)

				ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
				defer cancel()
				var done sync.WaitGroup
				committed := make([]int, len(scenario.clients))
				for c, statements := range scenario.clients {
					done.Add(1)
					go func() {
						defer done.Done()
						r := rand.New(rand.NewSource(int64(c)))
						for i := 0; ctx.Err() == nil; i++ {
							session := NewStorageExecutor(store)
							params := map[string]any{"k": r.Intn(values), "i": i}
							if len(statements) == 1 && i%2 == 0 {
								if _, err := session.Execute(ctx, statements[0], params); err == nil {
									committed[c]++
								}
								continue
							}
							if _, err := session.Execute(ctx, "BEGIN", nil); err != nil {
								continue
							}
							failed := false
							for _, statement := range statements {
								if _, err := session.Execute(ctx, statement, params); err != nil {
									failed = true
									break
								}
							}
							if failed {
								_, _ = session.Execute(context.Background(), "ROLLBACK", nil)
							} else if _, err := session.Execute(context.Background(), "COMMIT", nil); err == nil {
								committed[c]++
							}
						}
					}()
				}
				if scenario.schema {
					for ctx.Err() == nil {
						_, err := run("DROP CONSTRAINT k_id", nil)
						require.NoError(t, err)
						_, err = run(rule, nil)
						require.NoError(t, err, "nobody repeats a value, so the rule can be created again")
						_, err = run("CREATE (:K:Any {id: 0}) CREATE (:K:Any {id: 0})", nil)
						require.Error(t, err)
					}
				}
				done.Wait()
				t.Log("committed by client:", committed)
				require.Positive(t, committed[0])

				require.NoError(t, engine.FlushWriteBehind(context.Background()))
				rows, err := run("MATCH (n:K) WITH n.id AS id, count(*) AS c WHERE c > 1 RETURN id, c", nil)
				require.NoError(t, err)
				require.Empty(t, rows, "a unique value has one holder")
				for k := 0; k < values; k++ {
					scanned, err := run("MATCH (n:K) WHERE toString(n.id) = toString($k) RETURN count(n)", map[string]any{"k": k})
					require.NoError(t, err)
					looked, err := run("MATCH (n:K {id: $k}) RETURN count(n)", map[string]any{"k": k})
					require.NoError(t, err)
					require.Equal(t, scanned, looked, "value %d", k)
					_, err = run("CREATE (:K:Any {id: $k})", map[string]any{"k": k})
					if scanned[0][0] == int64(1) {
						require.Error(t, err, "value %d has a holder", k)
					} else {
						require.NoError(t, err, "value %d is free", k)
					}
				}
			})
		}
	}
}
