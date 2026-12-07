package cypher

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// BenchmarkV155MergeFixedMatrix measures fixed-population autocommit matches and updates.
// It intentionally excludes create/rollback latency and persistent-engine IO.
// Each worker owns an executor, while all share the canonical namespaced engine.
func BenchmarkV155MergeFixedMatrix(b *testing.B) { benchmarkV155MergeMatrix(b, []int{1}, false) }

// BenchmarkV155MergeTupleMatrix adds two-component UNIQUE keys to the same
// fixed-population autocommit controls; it is not the earlier scalar baseline.
func BenchmarkV155MergeTupleMatrix(b *testing.B) { benchmarkV155MergeMatrix(b, []int{2}, false) }

// BenchmarkV155MergeCreateRollbackMatrix measures create plus BEGIN/ROLLBACK.
// Every operation must create all requested keys again, and restore the seed
// population. The identical missing keys deliberately expose stale rollback state.
func BenchmarkV155MergeCreateRollbackMatrix(b *testing.B) {
	benchmarkV155MergeMatrix(b, []int{1, 2}, true)
}

func benchmarkV155MergeMatrix(b *testing.B, arities []int, create bool) {
	for _, arity := range arities {
		for _, width := range []int{16, 256} {
			for _, batch := range []int{1, 100} {
				for _, mode := range []struct {
					name    string
					workers int
					hot     bool
					write   bool
				}{
					{"rotating", 1, false, false}, {"hot", 1, true, false}, {"shared_hot", 4, true, false}, {"contended_update", 4, true, true},
				} {
					if create && mode.name != "hot" {
						continue
					}
					name := fmt.Sprintf("bytes%d/batch%d/%s", width, batch, mode.name)
					if arity > 1 || create {
						name = fmt.Sprintf("arity%d/%s", arity, name)
					}
					b.Run(name, func(b *testing.B) {
						const population = 1000
						store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "test")
						setup := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
						ctx := b.Context()
						constraint := "n.key IS UNIQUE"
						properties := "key:key"
						if arity == 2 {
							constraint = "(n.tenant,n.key) IS UNIQUE"
							properties = "tenant:7,key:key"
						}
						_, err := setup.Execute(ctx, "CREATE CONSTRAINT v155_key FOR (n:V155Merge) REQUIRE "+constraint, nil)
						require.NoError(b, err)
						keys := make([]interface{}, population)
						for i := range keys {
							keys[i] = strings.Repeat("x", width-8) + fmt.Sprintf("%08d", i)
						}
						_, err = setup.Execute(ctx, "UNWIND $keys AS key CREATE (:V155Merge {"+properties+", counter:0})", map[string]interface{}{"keys": keys})
						require.NoError(b, err)
						// Prebuild request slices/maps outside timing, equally for all modes.
						requests := make([]map[string]interface{}, population)
						for i := range requests {
							values := make([]interface{}, batch)
							for j := range values {
								values[j] = keys[(i+j)%population]
								if create {
									values[j] = "y" + values[j].(string)[1:]
								}
							}
							requests[i] = map[string]interface{}{"keys": values}
						}
						query := "UNWIND $keys AS key MERGE (n:V155Merge {" + properties + "})"
						if mode.write {
							query += " ON MATCH SET n.counter = n.counter + 1"
						}
						query += " RETURN n.key"
						sessions := make([]*StorageExecutor, mode.workers)
						check := func(exec *StorageExecutor, params map[string]interface{}) error {
							if create {
								if _, beginErr := exec.Execute(ctx, "BEGIN", nil); beginErr != nil {
									return beginErr
								}
							}
							result, runErr := exec.Execute(ctx, query, params)
							if create {
								_, rollbackErr := exec.Execute(ctx, "ROLLBACK", nil)
								if runErr == nil {
									runErr = rollbackErr
								}
							}
							if runErr != nil {
								return runErr
							}
							expected := params["keys"].([]interface{})
							if create && (result.Stats == nil || result.Stats.NodesCreated != len(expected)) {
								return fmt.Errorf("create became match: stats=%+v want created=%d", result.Stats, len(expected))
							}
							if len(result.Rows) != len(expected) || len(result.Columns) != 1 {
								return fmt.Errorf("unexpected result shape: %v/%d", result.Columns, len(result.Rows))
							}
							for j, row := range result.Rows {
								if len(row) != 1 || row[0] != expected[j] {
									return fmt.Errorf("row %d: got %v want %v", j, row, expected[j])
								}
							}
							return nil
						}
						verifyPopulation := func(calls int) {
							nodes, readErr := store.GetNodesByLabel(ctx, "V155Merge")
							require.NoError(b, readErr)
							require.Len(b, nodes, population)
							seen := make(map[interface{}]bool, population)
							for _, n := range nodes {
								key := n.Properties["key"]
								require.False(b, seen[key])
								if arity == 2 {
									require.Equal(b, int64(7), n.Properties["tenant"])
								}
								seen[key] = true
								expected := int64(0)
								if mode.write {
									for j := 0; j < batch; j++ {
										if key == keys[j] {
											expected = int64(calls)
											break
										}
									}
								}
								require.Equal(b, expected, n.Properties["counter"], "key %v", key)
							}
							for _, key := range keys {
								require.True(b, seen[key])
							}
						}
						for i := range sessions {
							sessions[i] = NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
							require.NoError(b, check(sessions[i], requests[0]))
						}
						verifyPopulation(mode.workers)
						errs := make([]error, mode.workers)
						start := make(chan struct{})
						var done sync.WaitGroup
						done.Add(mode.workers)
						for w, exec := range sessions {
							go func(w int, exec *StorageExecutor) {
								defer done.Done()
								<-start
								for i := w; i < b.N; i += mode.workers {
									index := i % population
									if mode.hot {
										index = 0
									}
									if runErr := check(exec, requests[index]); runErr != nil {
										errs[w] = runErr
										return
									}
								}
							}(w, exec)
						}
						b.ReportAllocs()
						b.ResetTimer()
						close(start)
						done.Wait()
						b.StopTimer()
						for _, runErr := range errs {
							require.NoError(b, runErr)
						}
						verifyPopulation(mode.workers + b.N)
						b.ReportMetric(float64(batch), "keys/op")
					})
				}
			}
		}
	}
}
