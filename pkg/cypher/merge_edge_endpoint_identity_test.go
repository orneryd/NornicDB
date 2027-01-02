package cypher

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// The undirected control matches one stored relationship in both orientations.
// Count distinct relationship identities to detect duplicate storage.
var mergeIdentityShapes = []struct{ match, pattern string }{
	{"MATCH ()-[a:A]->(), ()-[b:B]->() ", "[a]-[r:Race {k: $k}]->[b]"},
	{"MATCH (x:X), ()-[b:B]->() ", "(x)-[r:Race {k: $k}]->[b]"},
	{"MATCH ()-[a:A]->(), (y:Y) ", "[a]-[r:Race {k: $k}]->(y)"},
	{"MATCH (x:X), (y:Y) ", "(x)-[r:Race {k: $k}]->(y)"},
	{"MATCH ()-[a:A]->(), ()-[b:B]->() ", "[b]<-[r:Race {k: $k}]-[a]"},
	{"MATCH ()-[a:A]->(), ()-[b:B]->() ", "[a]-[r:Race {k: $k}]-[b]"},
}

func TestMergeEdgeEndpointIdentityWaits(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		for _, shape := range mergeIdentityShapes {
			t.Run(shape.pattern, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				store := edgeConflictTestEngine(t)
				first, second := NewStorageExecutor(store), NewStorageExecutor(store)
				_, err := first.Execute(ctx, "CREATE (:X)-[:A]->(), ()-[:B]->(:Y)", nil)
				require.NoError(t, err)
				for _, e := range []*StorageExecutor{first, second} {
					_, err = e.Execute(ctx, "BEGIN", nil)
					require.NoError(t, err)
					defer e.Execute(context.Background(), "ROLLBACK", nil)
				}
				query := shape.match + "MERGE " + shape.pattern
				params := map[string]any{"k": int64(42)}
				created, err := first.Execute(ctx, query, params)
				require.NoError(t, err)
				require.EqualValues(t, 1, created.Stats.RelationshipsCreated)
				commitWaitingRelationshipMerge(t, ctx, first, second, query, params)
				require.Equal(t, int64(1), mustCountRows(t, first, ctx, "MATCH "+shape.pattern+" RETURN count(DISTINCT r)", params))
			})
		}
	})
}

// Exercise the concurrent auto-commit route as well as the deterministic
// two-transaction lock test above, including unflushed write-behind data.
func TestMergeEdgeEndpointIdentityAutoCommit(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		for _, buffered := range []bool{false, true} {
			t.Run(fmt.Sprintf("buffered=%t", buffered), func(t *testing.T) {
				_, exec := openHiddenRelationshipStorage(t, buffered)
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				_, err := exec.Execute(ctx, "CREATE (:X)-[:A]->(), ()-[:B]->(:Y)", nil)
				require.NoError(t, err)
				for i, shape := range mergeIdentityShapes {
					query := shape.match + "MERGE " + shape.pattern
					params := map[string]any{"k": int64(i)}
					start := make(chan struct{})
					var wg sync.WaitGroup
					var created [8]int
					var errs [8]error
					for client := range created {
						writer := NewStorageExecutor(exec.storage)
						wg.Go(func() {
							<-start
							result, err := writer.Execute(ctx, query, params)
							errs[client] = err
							if err == nil {
								created[client] = result.Stats.RelationshipsCreated
							}
						})
					}
					close(start)
					wg.Wait()
					creators := 0
					for client, err := range errs {
						require.NoError(t, err, query)
						creators += created[client]
					}
					require.Equal(t, 1, creators, query)
					require.Equal(t, int64(1), mustCountRows(t, exec, ctx, "MATCH "+shape.pattern+" RETURN count(DISTINCT r)", params), query)
				}
			})
		}
	})
}
