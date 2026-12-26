package search

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"weak"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// judgeAll admits every candidate and counts how often each is judged.
func judgeAll(judged *sync.Map) func([]storage.NodeID, func(int, candidateDecision)) error {
	return func(ids []storage.NodeID, settle func(int, candidateDecision)) error {
		for index, id := range ids {
			count, _ := judged.LoadOrStore(id, new(atomic.Int32))
			count.(*atomic.Int32).Add(1)
			settle(index, candidateDecision{exists: true, admitted: true, node: &storage.Node{ID: id}})
		}
		return nil
	}
}

// Rounds side by side that ask about overlapping candidates judge each of them once.
func TestCandidateIsJudgedOnce(t *testing.T) {
	memory := &candidateMemory{}
	var judged sync.Map
	var rounds sync.WaitGroup
	for round := range 8 {
		rounds.Go(func() {
			var ids []storage.NodeID
			for index := range 400 {
				ids = append(ids, storage.NodeID(fmt.Sprint((round*50+index)%500)))
			}
			ids = append(ids, ids[0]) // named twice
			decisions, err := memory.decide(t.Context(), ids, judgeAll(&judged))
			if err != nil || len(decisions) != len(ids) || slices.ContainsFunc(decisions, func(decision *candidateDecision) bool { return !decision.admitted }) {
				t.Errorf("round %d: %d decisions, %v", round, len(decisions), err)
			}
		})
	}
	rounds.Wait()
	total := 0
	judged.Range(func(id, count any) bool {
		total++
		require.EqualValues(t, 1, count.(*atomic.Int32).Load(), "%v", id)
		return true
	})
	require.Equal(t, 500, total)
}

func TestCandidateWaiterCancellationDoesNotCancelTheJudge(t *testing.T) {
	memory := &candidateMemory{}
	entered, release := make(chan struct{}), make(chan struct{})
	judge := make(chan error, 1)
	go func() {
		_, err := memory.decide(t.Context(), []storage.NodeID{"a"}, func(_ []storage.NodeID, settle func(int, candidateDecision)) error {
			close(entered)
			<-release
			settle(0, candidateDecision{exists: true, admitted: true})
			return nil
		})
		judge <- err
	}()
	<-entered
	waiting, cancel := context.WithCancel(t.Context())
	waiter := make(chan error, 1)
	go func() {
		_, err := memory.decide(waiting, []storage.NodeID{"a"}, func([]storage.NodeID, func(int, candidateDecision)) error {
			t.Error("judged twice")
			return nil
		})
		waiter <- err
	}()
	require.Nil(t, memory.admitted("a"), "not decided yet")
	cancel()
	select {
	case err := <-waiter:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(10 * time.Second):
		t.Fatal("canceled waiter did not stop")
	}
	close(release)
	require.NoError(t, <-judge)
	require.NotNil(t, memory.admitted("a"))
	_, err := memory.decide(waiting, []storage.NodeID{"a"}, nil)
	require.ErrorIs(t, err, context.Canceled, "what is known never bypasses the caller's cancellation")
}

// A judge that fails, or panics, decides nothing by it, and nobody waits for it.
func TestCandidateFailureIsEveryAskersError(t *testing.T) {
	cause := errors.New("cannot decide")
	memory := &candidateMemory{}
	fail := func(ids []storage.NodeID, settle func(int, candidateDecision)) error {
		settle(0, candidateDecision{exists: true, admitted: true})
		return cause
	}
	_, err := memory.decide(t.Context(), []storage.NodeID{"a", "b", "c"}, fail)
	require.ErrorIs(t, err, cause)
	never := func([]storage.NodeID, func(int, candidateDecision)) error { panic("judged again") }
	_, err = memory.decide(t.Context(), []storage.NodeID{"a"}, never)
	require.NoError(t, err)
	_, err = memory.decide(t.Context(), []storage.NodeID{"a", "c"}, never)
	require.ErrorIs(t, err, cause, "never a rejection")
	require.Panics(t, func() { _, _ = memory.decide(t.Context(), []storage.NodeID{"d"}, never) })
	_, err = memory.decide(t.Context(), []storage.NodeID{"d"}, nil)
	require.ErrorIs(t, err, errCandidateUndecided)
	next, _ := memory.withoutNodes(maxCursorCandidateBytes)
	var judged sync.Map
	decisions, err := next.decide(t.Context(), []storage.NodeID{"a", "b", "c", "d"}, judgeAll(&judged))
	require.NoError(t, err, "a later step of a cursor asks again")
	require.Nil(t, decisions[0].node, "a cursor keeps no nodes")
	_, again := judged.Load(storage.NodeID("a"))
	require.False(t, again)
}

func TestWherePreservesFailureWhenCancellationAlsoArrives(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	cause := errors.New("predicate failed")
	opts := &SearchOptions{Where: func(context.Context, *storage.Node) (bool, error) { cancel(); return true, cause }}
	ok, err := opts.where(ctx, &storage.Node{ID: "a"})
	require.False(t, ok)
	require.ErrorIs(t, err, cause)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrFilterEvaluation)
}

// A cursor keeps its decisions while the graph is as it was and Where says they hold.
func TestCursorKeepsCandidateDecisions(t *testing.T) {
	stored := fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed))
	engine := storage.NewNamespacedEngine(stored, "test")
	write := func(id string) {
		_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id)})
		require.NoError(t, err)
	}
	write("n")
	holds := true
	opts := &SearchOptions{Where: func(context.Context, *storage.Node) (bool, error) { return true, nil }}
	var cursor candidateMemories
	// remembers reports whether a step still knows what the step before it decided.
	remembers := func() bool {
		memory, end := cursor.step(t.Context(), engine, opts)
		known := memory.admitted("n") != nil
		if !known {
			_, err := memory.decide(t.Context(), []storage.NodeID{"n"}, judgeAll(new(sync.Map)))
			require.NoError(t, err)
			require.NotNil(t, memory.admitted("n").node)
		} else {
			require.Nil(t, memory.admitted("n").node)
		}
		end()
		require.EqualValues(t, candidateDecisionBytes+len("n"), max(cursor.bytes.Load(), candidateDecisionBytes+1))
		return known
	}
	require.False(t, remembers())
	require.False(t, remembers(), "a Where that does not say so is asked again")
	require.Nil(t, cursor.memory, "nothing that cannot be used again is kept")
	require.Zero(t, cursor.bytes.Load())
	opts.WhereHolds = func(context.Context) bool { return holds }
	require.False(t, remembers())
	require.True(t, remembers())
	holds = false
	require.False(t, remembers())
	require.Nil(t, cursor.memory, "decided when Where did not hold")
	holds = true
	require.False(t, remembers())
	require.True(t, remembers())
	write("m")
	require.False(t, remembers(), "the graph changed")
	opts.Where, opts.WhereHolds = nil, nil
	require.True(t, remembers(), "property filters depend on the graph alone")
	stored.SetDecayEnabled(true)
	require.False(t, remembers())
	require.False(t, remembers(), "a node can fade from view without a write")
}

// Between two pages a cursor keeps so many bytes of decisions at most, of the best
// ranked candidates.
func TestCursorKeepsNoMoreDecisionsThanItsBytes(t *testing.T) {
	engine := storage.NewNamespacedEngine(fixtureowner.Own(t, fixtureowner.Track(t, storage.NewMemoryEngine(), storage.ErrStorageClosed)), "test")
	for name, length := range map[string]int{"short": 6, "usual": 40, "long": 20_000} {
		t.Run(name, func(t *testing.T) {
			var cursor candidateMemories
			memory, end := cursor.step(t.Context(), engine, &SearchOptions{})
			ids := make([]storage.NodeID, 20_000)
			whole := strings.Repeat("0", max(0, length-6))
			for index := range ids {
				ids[index] = storage.NodeID(fmt.Sprintf("%06d", index) + whole)
				if length > 1000 && index == 200 {
					ids = ids[:index]
					break
				}
			}
			_, err := memory.decide(t.Context(), ids, judgeAll(new(sync.Map)))
			require.NoError(t, err)
			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			end()
			runtime.GC()
			runtime.ReadMemStats(&after)
			require.LessOrEqual(t, int64(after.HeapAlloc)-int64(before.HeapAlloc), int64(maxCursorCandidateBytes), "with memory itself still in use")
			require.LessOrEqual(t, cursor.bytes.Load(), int64(maxCursorCandidateBytes))
			require.Greater(t, cursor.bytes.Load(), int64(maxCursorCandidateBytes*9/10))
			kept := len(cursor.memory.order[0])
			require.Len(t, cursor.memory.order, 1)
			require.Equal(t, ids[:kept], cursor.memory.order[0])
			require.Len(t, cursor.memory.decisions, kept)
			runtime.KeepAlive(memory)
		})
	}
}

// A step of a cursor ends with every node it read released, whichever way it ends.
func TestIdleCursorHoldsNoNode(t *testing.T) {
	for name, one := range map[string]struct {
		holds bool
		last  func(cancel context.CancelFunc) (bool, error)
	}{
		"a page":                   {holds: true},
		"a page, asked again":      {},
		"an error":                 {holds: true, last: func(context.CancelFunc) (bool, error) { return false, errTestHitRead }},
		"an error, asked again":    {last: func(context.CancelFunc) (bool, error) { return false, errTestHitRead }},
		"a cancellation":           {holds: true, last: func(cancel context.CancelFunc) (bool, error) { cancel(); return true, nil }},
		"a panic in the predicate": {holds: true, last: func(context.CancelFunc) (bool, error) { panic("predicate") }},
	} {
		t.Run(name, func(t *testing.T) {
			service, spy := newHitReadService(t)
			var mu sync.Mutex
			var seen []weak.Pointer[storage.Node]
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			asked := 0
			ending := false
			options := hitReadOptions(func(o *SearchOptions) {
				o.Limit = 4
				o.Where = func(_ context.Context, node *storage.Node) (bool, error) {
					mu.Lock()
					defer mu.Unlock()
					seen = append(seen, weak.Make(node))
					asked++
					if ending && one.last != nil && asked > 1 {
						return one.last(cancel)
					}
					return node.Properties["group"] != "3", nil
				}
				if one.holds {
					o.WhereHolds = func(context.Context) bool { return true }
				}
			})
			// alive is how many of the nodes read somebody still holds.
			alive := func() (count int) {
				runtime.GC()
				for _, node := range seen {
					if node.Value() != nil {
						count++
					}
				}
				return count
			}
			request := SearchContinuationRequest{Owner: "reader", N: 4}
			page, err := service.SearchTextContinuation(ctx, "common", options, request, nil, nil, service.Search, ChunkedSearchErrorPolicy{})
			require.NoError(t, err)
			require.True(t, page.HasMore)
			request.QID = page.QID
			page = nil
			require.NotEmpty(t, seen)
			require.Zero(t, alive())
			if one.last != nil {
				// The next step reads every candidate again.
				_, err = spy.NamespacedEngine.CreateNode(t.Context(), &storage.Node{ID: "another"})
				require.NoError(t, err)
				options.WhereHolds = nil
			}
			seen, asked, ending = nil, 0, true
			next := func() (err error) {
				defer func() {
					if failure := recover(); failure != nil {
						err = fmt.Errorf("panic: %v", failure)
					}
				}()
				_, err = service.SearchTextContinuation(ctx, "", nil, request, nil, nil, service.Search, ChunkedSearchErrorPolicy{})
				return err
			}
			if err = next(); one.last == nil {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
			require.Equal(t, one.holds && one.last == nil, len(seen) == 0, "what is decided is not asked again")
			require.Zero(t, alive())
		})
	}
}

// Every search is a question of its own: one asked by the filter of another neither
// waits for the decisions of that one nor makes any for it.
func TestSearchAskedByAFilterIsItsOwnQuestion(t *testing.T) {
	vector := []float32{1, 1}
	embed := func(context.Context, string) ([]float32, error) { return vector, nil }
	search := func(change func(*SearchOptions)) func(context.Context, *Service, *SearchOptions) (int, error) {
		return func(ctx context.Context, service *Service, options *SearchOptions) (int, error) {
			change(options)
			response, err := service.Search(ctx, "common", vector, options)
			if err != nil {
				return 0, err
			}
			return len(response.Results), nil
		}
	}
	questions := map[string]func(context.Context, *Service, *SearchOptions) (int, error){
		"search":          search(func(*SearchOptions) {}),
		"graph":           search(func(o *SearchOptions) { o.Graph = true }),
		"graph, reranker": search(func(o *SearchOptions) { o.Graph, o.RerankEnabled = true, true }),
		"candidates": func(ctx context.Context, service *Service, options *SearchOptions) (int, error) {
			hits, err := service.VectorSearchCandidates(ctx, vector, options)
			return len(hits), err
		},
		"vector query": func(ctx context.Context, service *Service, options *SearchOptions) (int, error) {
			hits, err := service.VectorQueryNodesWithOptions(ctx, vector, VectorQuerySpec{Limit: 10}, options)
			return len(hits), err
		},
		"chunks": func(ctx context.Context, service *Service, options *SearchOptions) (int, error) {
			response, err := SearchTextChunks(ctx, "common", options,
				func(context.Context, string) ([]string, error) { return []string{"common", "other"}, nil }, embed, service.Search)
			if err != nil {
				return 0, err
			}
			return len(response.Results), nil
		},
		"cursor, reranker": func(ctx context.Context, service *Service, options *SearchOptions) (int, error) {
			options.RerankEnabled = true
			page, err := service.SearchTextContinuation(ctx, "common", options, SearchContinuationRequest{Owner: "reader", N: 10}, nil, embed, service.Search, ChunkedSearchErrorPolicy{})
			if err != nil {
				return 0, err
			}
			return len(page.Results), nil
		},
	}
	for _, outer := range []string{"search", "candidates", "cursor, reranker"} {
		for inner, askInside := range questions {
			for name, filter := range map[string]func(context.Context, *storage.Node) (bool, error){
				inner: nil, inner + " with a filter": func(context.Context, *storage.Node) (bool, error) { return true, nil },
			} {
				t.Run(outer+", in its filter "+name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
					defer cancel()
					_, service := newHitReads(t, false, 1)
					options := &SearchOptions{Limit: 10, SkipMatches: true}
					options.Where = func(ctx context.Context, node *storage.Node) (bool, error) {
						found, err := askInside(ctx, service, &SearchOptions{Limit: 10, SkipMatches: true, Where: filter})
						if err != nil {
							return false, err
						}
						for index := range hitReadNodes {
							if id := storage.NodeID(fmt.Sprintf("n%d", index)); candidatesOf(ctx).admitted(id) != nil {
								return false, fmt.Errorf("the search inside decided %s", id)
							}
						}
						return found == hitReadNodes && node.ID != "n1", nil
					}
					_, err := questions[outer](ctx, service, options)
					require.NoError(t, err)
				})
			}
		}
	}
}
