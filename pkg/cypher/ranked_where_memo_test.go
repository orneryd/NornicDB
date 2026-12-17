package cypher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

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
			read := e.memoizeRankedWhere(ctx, where, evaluate)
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
		read := e.memoizeRankedWhere(ctx, where+" AND toString(node.slot) = '1'", func(context.Context, *storage.Node) (bool, error) {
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
		read := e.memoizeRankedWhere(ctx, where, func(context.Context, *storage.Node) (bool, error) {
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
	t.Run("key byte limit", func(t *testing.T) {
		calls := 0
		read := e.memoizeRankedWhere(ctx, where, func(context.Context, *storage.Node) (bool, error) {
			calls++
			return true, nil
		})
		const keys = rankedWhereMaxKeyBytes / 256
		for i := range keys {
			node := &storage.Node{ID: storage.NodeID(fmt.Sprintf("%0256d", i))}
			for range 2 {
				_, err := read(ctx, node)
				require.NoError(t, err)
			}
		}
		for range 2 {
			_, err := read(ctx, candidate)
			require.NoError(t, err)
		}
		require.Equal(t, keys+2, calls)
	})
	t.Run("names containing keywords", func(t *testing.T) {
		calls := 0
		read := e.memoizeRankedWhere(ctx, where+" AND node.user = 'CALL'", func(context.Context, *storage.Node) (bool, error) {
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
		read := e.memoizeRankedWhere(ctx, where, func(context.Context, *storage.Node) (bool, error) {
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
		for _, expr := range []string{where + " AND rand() < 0.5", where + " AND node.n = $n", "node.n = 1",
			"NOT (EXISTS { USE other MATCH (n) })", "EXISTS { CALL db.labels() YIELD label RETURN label }"} {
			calls := 0
			read := e.memoizeRankedWhere(ctx, expr, func(context.Context, *storage.Node) (bool, error) { calls++; return true, nil })
			for range 2 {
				_, err := read(ctx, candidate)
				require.NoError(t, err)
			}
			require.Equal(t, 2, calls, expr)
		}
	})
	t.Run("bounded identities", func(t *testing.T) {
		calls := 0
		read := e.memoizeRankedWhere(ctx, where, func(context.Context, *storage.Node) (bool, error) { calls++; return true, nil })
		for i := range rankedWhereMaxIDs {
			_, err := read(ctx, &storage.Node{ID: storage.NodeID(fmt.Sprintf("%d", i))})
			require.NoError(t, err)
		}
		for range 2 {
			_, err := read(ctx, candidate)
			require.NoError(t, err)
			_, err = read(ctx, &storage.Node{ID: storage.NodeID(strings.Repeat("x", 257))})
			require.NoError(t, err)
		}
		require.Equal(t, rankedWhereMaxIDs+4, calls)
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
