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
func BenchmarkV155MergeFixedMatrix(b *testing.B) {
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
				b.Run(fmt.Sprintf("bytes%d/batch%d/%s", width, batch, mode.name), func(b *testing.B) {
					const population = 1000
					store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "test")
					setup := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
					ctx := b.Context()
					_, err := setup.Execute(ctx, "CREATE CONSTRAINT v155_key FOR (n:V155Merge) REQUIRE n.key IS UNIQUE", nil)
					require.NoError(b, err)
					keys := make([]interface{}, population)
					for i := range keys {
						keys[i] = strings.Repeat("x", width-8) + fmt.Sprintf("%08d", i)
					}
					_, err = setup.Execute(ctx, "UNWIND $keys AS key CREATE (:V155Merge {key:key, counter:0})", map[string]interface{}{"keys": keys})
					require.NoError(b, err)
					// Prebuild request slices/maps outside timing, equally for all modes.
					requests := make([]map[string]interface{}, population)
					for i := range requests {
						values := make([]interface{}, batch)
						for j := range values {
							values[j] = keys[(i+j)%population]
						}
						requests[i] = map[string]interface{}{"keys": values}
					}
					query := "UNWIND $keys AS key MERGE (n:V155Merge {key:key})"
					if mode.write {
						query += " ON MATCH SET n.counter = n.counter + 1"
					}
					query += " RETURN n.key"
					sessions := make([]*StorageExecutor, mode.workers)
					check := func(exec *StorageExecutor, params map[string]interface{}) error {
						result, runErr := exec.Execute(ctx, query, params)
						if runErr != nil {
							return runErr
						}
						expected := params["keys"].([]interface{})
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
