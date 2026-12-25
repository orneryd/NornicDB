package search

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// TestOnePlaceDecidesWhichRelationshipVectorsCount: only useWorkingModel changes the
// model in use, and whoever reads the vectors of an entry gets them from vectorsOf. The
// functions named here handle vectors without comparing them. Only setLocked writes
// entries.
func TestOnePlaceDecidesWhichRelationshipVectorsCount(t *testing.T) {
	handles := map[string]string{
		"vectorsOf":                  "decides",
		"completeLocked":             "compares with vectorsOf",
		"useWorkingModel":            "takes saved ones of the model",
		"embedPendingRelationships":  "receives new ones",
		"indexRelationship":          "takes saved ones of a service without a model",
		"encodeRelationshipSnapshot": "writes the file",
		"DecodeMsgpack":              "reads the file",
	}
	files, err := filepath.Glob("relationship_*.go")
	require.NoError(t, err)
	for _, name := range files {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(token.NewFileSet(), name, nil, 0)
		require.NoError(t, err)
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				if sel, ok := n.(*ast.SelectorExpr); ok && sel.Sel.Name == "Vectors" {
					require.Contains(t, handles, fn.Name.Name, "%s reads vectors: take them from vectorsOf", fn.Name.Name)
				}
				if assign, ok := n.(*ast.AssignStmt); ok {
					for _, left := range assign.Lhs {
						if index, ok := left.(*ast.IndexExpr); ok {
							if sel, ok := index.X.(*ast.SelectorExpr); ok && sel.Sel.Name == "entries" {
								require.Equal(t, "setLocked", fn.Name.Name, "an entry written elsewhere can miss its place in pending")
							}
						}
						if sel, ok := left.(*ast.SelectorExpr); ok && sel.Sel.Name == "model" {
							if owner, ok := sel.X.(*ast.Ident); ok && owner.Name == "rs" {
								require.Equal(t, "useWorkingModel", fn.Name.Name)
							}
						}
					}
				}
				return true
			})
		}
	}
}

// TestNoRelationshipIsLostWhenTheModelChangesBetweenSteps: a search adopts another model
// at each step between embedding a relationship and publishing its vector. The vector of
// the old model is never compared, and the relationship is embedded by the new one
// without a write or a restart.
func TestNoRelationshipIsLostWhenTheModelChangesBetweenSteps(t *testing.T) {
	const steps = 4
	for _, step := range []string{"while it is embedded", "after it is embedded", "before its save", "after its save", "after a save that failed"} {
		t.Run(step, func(t *testing.T) {
			engine := relationshipTestEngine(t)
			svc := NewService(engine, 3, nil)
			t.Cleanup(func() { _ = svc.Close() })
			svc.SetPersistenceEnabled(true)
			svc.SetFulltextIndexPath(filepath.Join(t.TempDir(), "bm25"))
			vectors := map[string][]float32{"A": {1, 0, 0}, "B": {0, 1, 0}}
			var current atomic.Pointer[string]
			use := func(name string) { current.Store(&name) }
			use("A")
			search := func() (similarity float64, found int) {
				everything := -1.0
				response, err := svc.SearchRelationships(context.Background(), "", vectors[*current.Load()], &SearchOptions{Limit: 10, MinSimilarity: &everything})
				require.NoError(t, err)
				similarity = 1
				for _, hit := range response.Results {
					similarity = min(similarity, hit.Similarity)
				}
				return similarity, len(response.Results)
			}
			var once sync.Once
			change := func(at string) {
				if at != step {
					return
				}
				once.Do(func() {
					use("B")
					similarity, _ := search()
					require.Equal(t, 1.0, similarity)
				})
			}
			calls := 0
			svc.EnableRelationshipSearch(func(context.Context, *storage.Edge) (RelationshipEmbedding, error) {
				name := *current.Load()
				calls++
				change("while it is embedded")
				return RelationshipEmbedding{Vectors: [][]float32{vectors[name]}, Model: name}, nil
			})
			svc.SetRelationshipModel(func(load bool) (string, error) {
				if load && calls > 0 {
					change("after it is embedded") // the worker asks again before it saves
				}
				return *current.Load(), nil
			})
			rs := svc.relationshipSearch()
			rs.loaded.Do(func() error { return nil }) // the index is empty, and its worker is this test
			rs.beforeSave = func() { change("before its save") }
			syncDirectory := rs.syncDirectory
			rs.syncDirectory = func(dir string) error {
				change("after its save")
				if step == "after a save that failed" && *current.Load() == "A" {
					once.Do(func() { defer use("B") })
					return context.DeadlineExceeded
				}
				return syncDirectory(dir)
			}
			for _, id := range []storage.EdgeID{"r1", "r2"} {
				edge, err := engine.GetEdge(t.Context(), id)
				require.NoError(t, err)
				svc.IndexRelationship(edge)
			}
			// The worker's loop, without its delay: it runs while something wakes it.
			for round := 0; ; round++ {
				require.Less(t, round, 3*steps, "the worker does not come to rest")
				select {
				case <-rs.wake:
				default:
					if rs.saveErr == nil {
						similarity, found := search()
						require.Equal(t, 1.0, similarity, "vectors of two models were compared")
						require.Equal(t, 2, found, "a relationship is missing for good")
						require.Empty(t, rs.pending)
						require.Empty(t, rs.staged)
						require.Equal(t, "B", *current.Load())
						return
					}
				}
				svc.embedPendingRelationships(context.Background(), rs)
				similarity, _ := search()
				require.Equal(t, 1.0, similarity, "vectors of two models were compared")
			}
		})
	}
}

// TestModelChangesBesideARunningWorker lets the model change at any moment, with the real
// worker, writes and searches beside it.
func TestModelChangesBesideARunningWorker(t *testing.T) {
	engine := relationshipTestEngine(t)
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	svc.SetPersistenceEnabled(true)
	svc.SetFulltextIndexPath(filepath.Join(t.TempDir(), "bm25"))
	vectors := map[string][]float32{"A": {1, 0, 0}, "B": {0, 1, 0}}
	var current atomic.Pointer[string]
	use := func(name string) { current.Store(&name) }
	use("A")
	svc.EnableRelationshipSearch(func(context.Context, *storage.Edge) (RelationshipEmbedding, error) {
		name := *current.Load()
		return RelationshipEmbedding{Vectors: [][]float32{vectors[name]}, Model: name}, nil
	})
	svc.SetRelationshipModel(func(bool) (string, error) { return *current.Load(), nil })
	svc.StartRelationshipIndex()
	edge, err := engine.GetEdge(t.Context(), "r1")
	require.NoError(t, err)
	for round := range 300 {
		use([]string{"A", "B"}[round%2])
		if round%3 == 0 {
			svc.IndexRelationship(storage.CopyEdge(edge))
		}
		if round%5 == 0 {
			time.Sleep(time.Millisecond)
		}
		_, err := svc.SearchRelationships(t.Context(), "", vectors["A"], &SearchOptions{Limit: 10})
		require.NoError(t, err)
	}
	last := *current.Load()
	everything := -1.0
	require.Eventually(t, func() bool {
		response, err := svc.SearchRelationships(t.Context(), "", vectors[last], &SearchOptions{Limit: 10, MinSimilarity: &everything})
		require.NoError(t, err)
		for _, hit := range response.Results {
			require.Equal(t, 1.0, hit.Similarity)
		}
		return len(response.Results) == 2
	}, 20*time.Second, time.Millisecond, "a relationship is missing for good")
}

// TestModelAdoptedBySearchDuringASave: the worker is parked in a save while a search adopts
// another model. The worker embeds both relationships again when it goes on.
func TestModelAdoptedBySearchDuringASave(t *testing.T) {
	engine := relationshipTestEngine(t)
	s := ownVectorService(t, engine, 3)
	s.SetPersistenceEnabled(true)
	s.SetFulltextIndexPath(filepath.Join(t.TempDir(), "bm25"))
	var next atomic.Bool
	var bCalls, polls atomic.Int64
	s.EnableRelationshipSearch(func(ctx context.Context, e *storage.Edge) (RelationshipEmbedding, error) {
		if next.Load() {
			bCalls.Add(1)
			return RelationshipEmbedding{Model: "B", Vectors: [][]float32{{0, 1, 0}}}, nil
		}
		return RelationshipEmbedding{Model: "A", Vectors: [][]float32{{1, 0, 0}}}, nil
	})
	s.SetRelationshipModel(func(bool) (string, error) {
		if next.Load() {
			polls.Add(1)
			return "B", nil
		}
		return "A", nil
	})
	rs := s.relationshipSearch()
	parked, release := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	defer resume()
	rs.beforeSave = sync.OnceFunc(func() { close(parked); <-release })
	s.StartRelationshipIndex()
	select {
	case <-parked:
	case <-time.After(5 * time.Second):
		t.Fatal("save never reached")
	}
	next.Store(true)
	s.WakeRelationshipEmbedding()
	ask := func() int {
		out, err := s.SearchRelationships(t.Context(), "", []float32{0, 1, 0}, &SearchOptions{Limit: 2, Relationships: true})
		require.NoError(t, err)
		return len(out.Results)
	}
	require.Zero(t, ask())
	resume()
	require.Eventually(t, func() bool { return polls.Load() >= 3 }, 5*time.Second, time.Millisecond)
	s.WakeRelationshipEmbedding()
	require.Eventually(t, func() bool { return polls.Load() >= 5 }, 5*time.Second, time.Millisecond)
	rs.embedMu.Lock()
	rs.mu.RLock()
	t.Logf("after two worker wakes: B calls=%d model=%d r1.model=%d pending=%d staged=%d", bCalls.Load(), rs.model, rs.entries["r1"].model, len(rs.pending), len(rs.staged))
	rs.mu.RUnlock()
	rs.embedMu.Unlock()
	t.Logf("vector count=%d hits=%d", s.RelationshipEmbeddingCount(), ask())
	require.Equal(t, 2, ask(), "after the new model is adopted both relationships must be re-embedded")
}

// TestModelsAreComparedOnlyIfBothSidesNameThem: a service whose embed function or whose
// owner names no model embeds each relationship once, finds it, uses its saved vector
// after a restart, and its worker comes to rest.
func TestModelsAreComparedOnlyIfBothSidesNameThem(t *testing.T) {
	for name, names := range map[string]struct {
		made    string
		working func(bool) (string, error)
	}{
		"nobody names one":              {},
		"only the embed function does":  {made: "A"},
		"only the owner does":           {working: func(bool) (string, error) { return "A", nil }},
		"the owner gives an empty name": {made: "A", working: func(bool) (string, error) { return "", nil }},
		"both name the same":            {made: "A", working: func(bool) (string, error) { return "A", nil }},
	} {
		t.Run(name, func(t *testing.T) {
			engine := relationshipTestEngine(t)
			path := filepath.Join(t.TempDir(), "bm25")
			var calls atomic.Int64
			for _, start := range []string{"first start", "restart"} {
				svc := NewService(engine, 3, nil)
				t.Cleanup(func() { _ = svc.Close() })
				svc.SetPersistenceEnabled(true)
				svc.SetFulltextIndexPath(path)
				svc.EnableRelationshipSearch(func(context.Context, *storage.Edge) (RelationshipEmbedding, error) {
					calls.Add(1)
					return RelationshipEmbedding{Vectors: [][]float32{{1, 0, 0}}, Model: names.made}, nil
				})
				if names.working != nil {
					svc.SetRelationshipModel(names.working)
				}
				svc.StartRelationshipIndex()
				waitRelationshipVectors(t, svc, 2)
				response, err := svc.SearchRelationships(t.Context(), "", []float32{1, 0, 0}, &SearchOptions{Limit: 10})
				require.NoError(t, err)
				require.Len(t, response.Results, 2, start)
				require.Never(t, func() bool { return calls.Load() != 2 }, 200*time.Millisecond, 10*time.Millisecond, "%s: each relationship is embedded once", start)
				rs := svc.relationshipSearch()
				rs.mu.RLock()
				require.Empty(t, rs.pending, start)
				rs.mu.RUnlock()
				require.Empty(t, rs.wake, "%s: the worker rests", start)
				require.NoError(t, svc.Close())
			}
		})
	}
}

// TestRejectedVectorOfAnUnreadableWriteIsMadeAgain: a write is reported before storage
// shows it, and the model changes before its vector is saved. The reported copy is still
// there to embed.
func TestRejectedVectorOfAnUnreadableWriteIsMadeAgain(t *testing.T) {
	svc := NewService(relationshipTestEngine(t), 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	svc.SetPersistenceEnabled(true)
	svc.SetFulltextIndexPath(filepath.Join(t.TempDir(), "bm25"))
	model := "A"
	svc.EnableRelationshipSearch(func(context.Context, *storage.Edge) (RelationshipEmbedding, error) {
		return RelationshipEmbedding{Vectors: [][]float32{{1, 0, 0}}, Model: model}, nil
	})
	svc.SetRelationshipModel(func(bool) (string, error) { return model, nil })
	rs := svc.relationshipSearch()
	rs.beforeSave = sync.OnceFunc(func() {
		model = "B"
		require.NoError(t, rs.useWorkingModel(false))
	})
	svc.IndexRelationship(&storage.Edge{ID: "unseen", StartNode: "a", EndNode: "b", Type: "CITES", Properties: map[string]any{"reason": "zephyrine bridge"}})
	svc.embedPendingRelationships(t.Context(), rs)
	require.Zero(t, svc.RelationshipEmbeddingCount())
	require.NotEmpty(t, rs.wake)
	svc.embedPendingRelationships(t.Context(), rs)
	require.Equal(t, 1, svc.RelationshipEmbeddingCount())
}

// TestRelationshipNotVisibleYetIsTriedAgain: the model changes while storage does not show
// a reported relationship. The read that finds nothing is retried after the delay, and the
// next report wakes the worker at once, although the text is the same.
func TestRelationshipNotVisibleYetIsTriedAgain(t *testing.T) {
	engine := relationshipTestEngine(t)
	svc := NewService(engine, 3, nil)
	t.Cleanup(func() { _ = svc.Close() })
	model := "A"
	svc.EnableRelationshipSearch(func(context.Context, *storage.Edge) (RelationshipEmbedding, error) {
		return RelationshipEmbedding{Model: model, Vectors: [][]float32{{1, 0, 0}}}, nil
	})
	svc.SetRelationshipModel(func(bool) (string, error) { return model, nil })
	rs := svc.relationshipSearch()
	rs.loaded.Do(func() error { return nil }) // this test drives the worker
	edge := &storage.Edge{ID: "late", StartNode: "a", EndNode: "b", Type: "CITES", Properties: map[string]any{"reason": "zephyrine"}}
	svc.IndexRelationship(edge)
	<-rs.wake
	_, failed := svc.embedPendingRelationships(t.Context(), rs)
	require.False(t, failed)
	require.Equal(t, 1, svc.RelationshipEmbeddingCount())

	model = "B"
	require.NoError(t, rs.useWorkingModel(false))
	<-rs.wake
	_, err := engine.GetEdge(t.Context(), edge.ID)
	require.ErrorIs(t, err, storage.ErrNotFound)
	_, failed = svc.embedPendingRelationships(t.Context(), rs)
	require.True(t, failed, "it is tried again after the delay")
	require.Empty(t, rs.wake)

	require.NoError(t, engine.CreateEdge(t.Context(), edge))
	svc.IndexRelationship(edge)
	select {
	case <-rs.wake:
	default:
		t.Fatal("the same report again does not wake the worker")
	}
	_, failed = svc.embedPendingRelationships(t.Context(), rs)
	require.False(t, failed)
	require.Equal(t, 1, svc.RelationshipEmbeddingCount())
	svc.IndexRelationship(edge)
	require.Empty(t, rs.wake, "nothing is left to do")
}
