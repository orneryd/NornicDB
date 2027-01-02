package cypher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

type f4CurrentClientResult struct {
	client int
	err    error
}

// Each round pins all explicit clients before allowing the original write
// statements. There are exactly eight attempts and no conflict retries. All
// workers are canceled and joined before this round can leave, including Fatal.
func f4CurrentHarmlessRound(t *testing.T, parent context.Context, store storage.Engine, statements []string, single bool, iteration int) []f4CurrentClientResult {
	t.Helper()
	ctx, cancel := context.WithCancel(parent)
	ready := make(chan struct{}, 8)
	start := make(chan struct{})
	results := make(chan f4CurrentClientResult, 8)
	joined := make(chan struct{})
	var workers sync.WaitGroup
	for client := 0; client < 8; client++ {
		workers.Add(1)
		go func(client int) {
			defer workers.Done()
			exec := NewStorageExecutor(store)
			if !single {
				defer f4CurrentRollback(exec)
			}
			params := map[string]any{"own": fmt.Sprintf("own-%d", client), "i": int64(iteration)}
			var err error
			if !single {
				for _, q := range []string{"BEGIN", "MATCH (n:Doc {id:'n'}) RETURN n.x"} {
					if _, err = exec.Execute(ctx, q, nil); err != nil {
						break
					}
				}
			}
			ready <- struct{}{}
			if err == nil {
				select {
				case <-start:
				case <-ctx.Done():
					err = ctx.Err()
				}
			}
			if err == nil {
				for _, q := range statements {
					if _, err = exec.Execute(ctx, q, params); err != nil {
						break
					}
				}
			}
			if err == nil && !single {
				_, err = exec.Execute(ctx, "COMMIT", nil)
			}
			results <- f4CurrentClientResult{client, err}
		}(client)
	}
	go func() { workers.Wait(); close(results); close(joined) }()
	defer func() {
		cancel()
		select {
		case <-joined:
		case <-time.After(10 * time.Second):
			t.Error("harmless clients failed to join after cancellation")
		}
	}()
	for client := 0; client < 8; client++ {
		select {
		case <-ready:
		case <-ctx.Done():
			t.Fatalf("clients did not reach start barrier: %v", ctx.Err())
		}
	}
	close(start)
	select {
	case <-joined:
	case <-ctx.Done():
		t.Fatalf("harmless round did not finish: %v", ctx.Err())
	}
	outcomes := make([]f4CurrentClientResult, 0, 8)
	for outcome := range results {
		outcomes = append(outcomes, outcome)
	}
	require.Len(t, outcomes, 8)
	return outcomes
}

func TestF4CurrentHarmlessTransactions(t *testing.T) {
	const merge = "MERGE (t:Doc {id:'key'}) SET t.taken = t.taken + 1"
	const set = "MATCH (t:Doc {id:'key'}) SET t.taken = t.taken + 1"
	const own = "MATCH (o:Doc {id:$own}) SET o.v = $i"
	const other = "CREATE (:Counted {kind:'other', by:$own})"
	const unchanged = "MATCH (o:Doc {id:$own}) SET o.v = COUNT { MATCH (:Counted {kind:'match'}) }"
	for _, kind := range []struct {
		name       string
		statements []string
		single     bool
	}{
		{"MERGE of the same key, nothing else", []string{merge}, false},
		{"MERGE of the same key, then a node of the client", []string{merge, own}, false},
		{"MERGE of the same key, a new node, then a count that does not change", []string{merge, other, unchanged}, false},
		{"MATCH and SET of the same node, nothing else", []string{set}, false},
		{"MATCH and SET of the same node, then a node of the client", []string{set, own}, false},
		{"MATCH and SET of the same node, a new node, then a count that does not change", []string{set, other, unchanged}, false},
		{"single statements: MATCH and SET of the same node", []string{set}, true},
		{"single statements: MATCH and SET of the same node with a count that does not change", []string{"MATCH (t:Doc {id:'key'}) SET t.taken = t.taken + COUNT { MATCH (:Counted {kind:'match'}) }"}, true},
	} {
		t.Run(kind.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			t.Cleanup(cancel)
			store, plain := f4CurrentStore(t, false, "CREATE CONSTRAINT doc_id FOR (n:Doc) REQUIRE n.id IS UNIQUE", "CREATE (:Doc {id:'key', taken:0}), (:Doc {id:'n', x:0}), (:Counted {kind:'match'})", "UNWIND range(0, 7) AS i CREATE (:Doc {id:'own-' + toString(i)})")
			refused, failed := 0, 0
			for iteration := 0; iteration < 60; iteration++ {
				outcomes := f4CurrentHarmlessRound(t, ctx, store, kind.statements, kind.single, iteration)
				for _, outcome := range outcomes {
					if outcome.err != nil {
						t.Logf("round=%d client=%d err=%v", iteration, outcome.client, outcome.err)
						if errors.Is(outcome.err, storage.ErrConflict) {
							refused++
						} else {
							failed++
						}
					}
				}
				// Join every worker and inspect the durable result before assertions.
				taken, err := plain.Execute(ctx, "MATCH (t:Doc {id:'key'}) RETURN t.taken", nil)
				require.NoError(t, err)
				require.Zero(t, failed, "no nonconflict failures")
				require.Zero(t, refused, "report's zero-refusal contract; no retries hide refusals")
				require.Equal(t, [][]any{{int64((iteration + 1) * 8)}}, taken.Rows)
			}
			taken, err := plain.Execute(ctx, "MATCH (t:Doc {id:'key'}) RETURN t.taken", nil)
			require.NoError(t, err)
			require.Equal(t, [][]any{{int64(480)}}, taken.Rows)
			for _, statement := range kind.statements {
				if statement == other {
					result, err := plain.Execute(ctx, "MATCH (n:Counted {kind:'other'}) RETURN count(n)", nil)
					require.NoError(t, err)
					require.Equal(t, [][]any{{int64(480)}}, result.Rows)
				}
				if statement != own && statement != unchanged {
					continue
				}
				expected := int64(59)
				if statement == unchanged {
					expected = 1
				}
				for client := 0; client < 8; client++ {
					result, err := plain.Execute(ctx, "MATCH (o:Doc {id:$own}) RETURN o.v", map[string]any{"own": fmt.Sprintf("own-%d", client)})
					require.NoError(t, err)
					require.Equal(t, [][]any{{expected}}, result.Rows)
				}
			}
		})
	}
}
