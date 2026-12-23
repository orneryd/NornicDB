package cypher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	testfixture "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// N152-1062: a computed SET can equal the newly committed image after waiting
// for its writer. The omitted physical update must not omit source validation.
func TestImplicitNoopSetValidatesMutationSources(t *testing.T) {
	forms := []struct{ name, body string }{
		{"alias", "WITH x, x.n AS v SET x.n = v + 1"},
		{"coalesce", "WITH x, coalesce(x.n,0) AS v SET x.n = v + 1"},
		{"properties", "WITH x, properties(x) AS p SET x.n = p.n + 1"},
		{"collect", "WITH x, collect(x.n) AS vs UNWIND vs AS v SET x.n = v + 1"},
		{"sum", "WITH x, sum(x.n) AS v SET x.n = v + 1"},
		{"foreach", "WITH x, x.n AS v FOREACH (i IN [1] | SET x.n = v + 1)"},
	}
	for _, edge := range []bool{false, true} {
		kind := "node"
		seed, match := "CREATE (:Doc {id:'c', n:0})", "MATCH (x:Doc {id:'c'}) "
		if edge {
			kind = "relationship"
			seed = "CREATE (:Doc {id:'a'})-[:COUNT {n:0}]->(:Doc {id:'b'})"
			match = "MATCH (:Doc {id:'a'})-[x:COUNT]->() "
		}
		for _, form := range forms {
			t.Run(kind+"/"+form.name, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				store, setup := newMergeRaceStore(t)
				_, err := setup.Execute(ctx, seed, nil)
				require.NoError(t, err)
				holder := beginTransactionForStaleWriteTest(t, ctx, store, "holder")
				_, err = holder.Execute(ctx, match+"SET x.n=x.n+1", nil)
				require.NoError(t, err)
				waits := testfixture.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 1)
				done := make(chan error, 1)
				go func() { _, err := NewStorageExecutor(store).Execute(ctx, match+form.body, nil); done <- err }()
				select {
				case <-waits:
				case err := <-done:
					t.Fatalf("autocommit did not wait for holder: %v", err)
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				_, err = holder.Execute(ctx, "COMMIT", nil)
				require.NoError(t, err)
				select {
				case err = <-done:
					require.ErrorIs(t, err, storage.ErrConflict, "a skipped physical write still depends on its stale expression source")
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				result, err := setup.Execute(ctx, match+"RETURN x.n", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
				// A fresh single-statement retry consumes the committed image and increments once.
				_, err = NewStorageExecutor(store).Execute(ctx, match+form.body, nil)
				require.NoError(t, err)
				result, err = setup.Execute(ctx, match+"RETURN x.n", nil)
				require.NoError(t, err)
				require.Equal(t, [][]interface{}{{int64(2)}}, result.Rows)
			})
		}
	}
}

// Successful replies must account for every increment under real contention;
// transient conflicts retry the whole statement with a fresh snapshot.
func TestImplicitAliasedCounterAcknowledgementsMatchStoredWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	store, setup := newMergeRaceStore(t)
	_, err := setup.Execute(ctx, "UNWIND range(0,19) AS id CREATE (:Doc {id:id,n:0})", nil)
	require.NoError(t, err)
	const clients, calls = 8, 25
	failures := make(chan error, clients)
	var workers sync.WaitGroup
	for client := 0; client < clients; client++ {
		workers.Add(1)
		go func(client int) {
			defer workers.Done()
			for call := 0; call < calls; call++ {
				for {
					_, err := NewStorageExecutor(store).Execute(ctx, "MATCH (x:Doc {id:$id}) WITH x,x.n AS v SET x.n=v+1", map[string]any{"id": int64((client*calls + call) % 20)})
					if err == nil {
						break
					}
					if errors.Is(err, storage.ErrConflict) && ctx.Err() == nil {
						continue
					}
					failures <- fmt.Errorf("client %d call %d: %w", client, call, err)
					return
				}
			}
		}(client)
	}
	workers.Wait()
	close(failures)
	for err := range failures {
		require.NoError(t, err)
	}
	observed, err := setup.Execute(ctx, "MATCH (x:Doc) RETURN sum(x.n),count(x)", nil)
	require.NoError(t, err)
	require.Equal(t, [][]any{{int64(clients * calls), int64(20)}}, observed.Rows, "each successful single statement must contribute its acknowledged increment")
}
