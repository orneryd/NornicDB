package cypher

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// rememberedWhere asks evaluate about a node again only when its answer no longer
// holds, as a ranked cursor does.
func rememberedWhere(e *StorageExecutor, ctx context.Context, where string, evaluate func(context.Context, *storage.Node) (bool, error)) func(context.Context, *storage.Node) (bool, error) {
	holds := e.rankedWhereHolds(ctx, where)
	var mu sync.Mutex
	decided := map[storage.NodeID]bool{}
	return func(asking context.Context, node *storage.Node) (bool, error) {
		if err := asking.Err(); err != nil {
			return false, err
		}
		mu.Lock()
		admitted, known := decided[node.ID]
		mu.Unlock()
		if known && holds != nil && holds(asking) {
			return admitted, nil
		}
		admitted, err := evaluate(asking, node)
		if err == nil && holds != nil && holds(asking) {
			mu.Lock()
			decided[node.ID] = admitted
			mu.Unlock()
		}
		return admitted, err
	}
}

func TestRankedWhereMemoBoundaries(t *testing.T) {
	e := newRetainedWhereFixture(t)
	ctx := withRetrievalExecutor(t.Context(), e)
	const where = "EXISTS { MATCH (node)-[:MEMBER_OF]->(:Collection) }"
	candidate := &storage.Node{ID: "src0"}
	for _, initial := range []bool{false, true} {
		t.Run(fmt.Sprint(initial), func(t *testing.T) {
			var calls atomic.Int64
			var answer atomic.Bool
			answer.Store(initial)
			evaluate := func(context.Context, *storage.Node) (bool, error) { calls.Add(1); return answer.Load(), nil }
			read := rememberedWhere(e, ctx, where, evaluate)
			got, err := read(ctx, candidate)
			require.NoError(t, err)
			require.Equal(t, initial, got)
			answer.Store(!initial)
			var wg sync.WaitGroup
			for range 8 {
				wg.Go(func() {
					if got, err := read(ctx, candidate); err != nil || got != initial {
						t.Errorf("same revision got %v, %v", got, err)
					}
				})
			}
			wg.Wait()
			require.EqualValues(t, 1, calls.Load())
			canceled, stop := context.WithCancel(ctx)
			stop()
			_, err = read(canceled, candidate)
			require.ErrorIs(t, err, context.Canceled)
			require.EqualValues(t, 1, calls.Load())
			for _, other := range []context.Context{
				WithRequestIdentity(ctx, &RequestIdentity{User: &AuthenticatedUser{Name: "reader"}}),
				WithTemporalViewport(ctx, AsOfTemporalViewport(time.Unix(123, 0))),
				WithPermissionChecker(ctx, func(string) bool { return false }),
				auth.WithFineGrainedRequest(ctx, &auth.FineGrainedRequest{}),
				withRetrievalExecutor(ctx, NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "other"))),
				t.Context(),
			} {
				got, err = read(other, candidate)
				require.NoError(t, err)
				require.Equal(t, !initial, got)
			}
			_, err = e.Execute(ctx, "CREATE (:RevisionChanged)", nil)
			require.NoError(t, err)
			got, err = read(ctx, candidate)
			require.NoError(t, err)
			require.Equal(t, !initial, got)
		})
	}
	t.Run("plugin overrides a stable function after the first page", func(t *testing.T) {
		lookup := PluginFunctionLookup
		t.Cleanup(func() { PluginFunctionLookup = lookup })
		loaded := false
		PluginFunctionLookup = checkedTestLookup(func(name string) (any, bool) { return nil, loaded && name == "toString" })
		calls := 0
		read := rememberedWhere(e, ctx, where+" AND toString(node.slot) = '1'", func(context.Context, *storage.Node) (bool, error) {
			calls++
			return !loaded, nil
		})
		for range 2 {
			value, err := read(ctx, candidate)
			require.NoError(t, err)
			require.True(t, value)
		}
		require.Equal(t, 1, calls)
		loaded = true
		value, err := read(ctx, candidate)
		require.NoError(t, err)
		require.False(t, value)
		require.Equal(t, 2, calls)
	})
	t.Run("changed search index", func(t *testing.T) {
		calls := 0
		read := rememberedWhere(e, ctx, where, func(context.Context, *storage.Node) (bool, error) {
			calls++
			return calls == 1, nil
		})
		for range 2 {
			ok, err := read(ctx, candidate)
			require.NoError(t, err)
			require.True(t, ok)
		}
		svc := e.search()
		revision := svc.IndexRevision()
		require.NoError(t, svc.IndexNode(&storage.Node{ID: "new", Labels: []string{"Src"}, Properties: map[string]any{"content": "new entry"}}))
		require.NotEqual(t, revision, svc.IndexRevision())
		ok, err := read(ctx, candidate)
		require.NoError(t, err)
		require.False(t, ok)
		require.Equal(t, 2, calls)
	})
	t.Run("names containing keywords", func(t *testing.T) {
		calls := 0
		read := rememberedWhere(e, ctx, where+" AND node.user = 'CALL'", func(context.Context, *storage.Node) (bool, error) {
			calls++
			return true, nil
		})
		for range 2 {
			_, err := read(ctx, candidate)
			require.NoError(t, err)
		}
		require.Equal(t, 1, calls)
	})
	t.Run("errors never cached", func(t *testing.T) {
		sentinel := errors.New("cannot evaluate")
		calls := 0
		read := rememberedWhere(e, ctx, where, func(context.Context, *storage.Node) (bool, error) {
			calls++
			if calls == 1 {
				return false, sentinel
			}
			return true, nil
		})
		_, err := read(ctx, candidate)
		require.ErrorIs(t, err, sentinel)
		got, err := read(ctx, candidate)
		require.NoError(t, err)
		require.True(t, got)
	})
	t.Run("bypass", func(t *testing.T) {
		for _, expr := range []string{where + " AND rand() < 0.5", where + " AND node.n = $n",
			"NOT (EXISTS { USE other MATCH (n) })", "EXISTS { CALL db.labels() YIELD label RETURN label }"} {
			calls := 0
			read := rememberedWhere(e, ctx, expr, func(context.Context, *storage.Node) (bool, error) { calls++; return true, nil })
			for range 2 {
				_, err := read(ctx, candidate)
				require.NoError(t, err)
			}
			require.Equal(t, 2, calls, expr)
		}
	})
}

func TestRankedWhereGraphPages(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		exec := newRetainedWhereFixture(t)
		start, err := exec.Execute(t.Context(), "CALL db.rretrieve({query: 'walrus', types: ['Src'], n: 10, limit: 20, where: $where}) YIELD page RETURN page",
			map[string]any{"where": "NOT EXISTS { (node)-[:MEMBER_OF]->(:Collection {archived: true}) }"})
		require.NoError(t, err)
		requireRetainedWherePages(t, retainedWhereCases[0], retainedWherePageFromMap(t, start.Rows[0][0]), func(qid string) retainedWherePage {
			r, err := exec.Execute(t.Context(), "CALL db.rretrieve({qid: $qid, n: 10}) YIELD page RETURN page", map[string]any{"qid": qid})
			require.NoError(t, err)
			return retainedWherePageFromMap(t, r.Rows[0][0])
		})
	})
}
