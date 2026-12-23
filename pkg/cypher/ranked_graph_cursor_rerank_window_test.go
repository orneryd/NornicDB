package cypher

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/auth"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// A graph cursor must admit later candidates to the reranker instead of
// repeatedly submitting its first TopK results on every pull.
type graphCursorWindowReranker struct {
	mu     sync.Mutex
	calls  [][]string
	texts  [][]string
	failAt int
}

// graphCursorFaultStore makes the later rerank read of one already admitted
// relationship fail. Admission must have projected it before this read.
type graphCursorFaultStore struct {
	storage.Engine
	mu       sync.Mutex
	enabled  bool
	reads    map[storage.EdgeID]int
	failures int
}

func (s *graphCursorFaultStore) GetInnerEngine() storage.Engine { return s.Engine }

func (s *graphCursorFaultStore) GetEdge(ctx context.Context, id storage.EdgeID) (*storage.Edge, error) {
	s.mu.Lock()
	if s.enabled && strings.HasSuffix(string(id), "link1") {
		s.reads[id]++
		if s.reads[id] == 3 {
			s.failures++
			s.mu.Unlock()
			return nil, storage.ErrNotFound
		}
	}
	s.mu.Unlock()
	return s.Engine.GetEdge(ctx, id)
}

func graphCursorScopedReader(t *testing.T, ctx context.Context) context.Context {
	t.Helper()
	policy, err := auth.CompileFineGrainedPolicy(auth.GraphFineGrainedActions(), auth.FineGrainedCatalog{
		Definitions: []auth.FineGrainedEntitlement{
			{ID: "database", Action: "database.access", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "procedure", Action: "database.procedure.execute", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedDatabase}},
			{ID: "nodes", Action: "graph.node.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode}},
			{ID: "node-content", Action: "graph.node.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedNode, Properties: []string{"id", "content", "search_text"}}},
			{ID: "relationships", Action: "graph.relationship.traverse", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship}},
			{ID: "relationship-reason", Action: "graph.relationship.property.read", Scope: auth.FineGrainedScope{Kind: auth.FineGrainedRelationship, Properties: []string{"reason"}}},
		},
		Assignments: map[string][]string{"reader": {"database", "procedure", "nodes", "node-content", "relationships", "relationship-reason"}},
	})
	require.NoError(t, err)
	return auth.WithFineGrainedRequest(ctx, &auth.FineGrainedRequest{
		Access: policy.ForRoles([]string{"reader"}), Fingerprint: "graph-window-reader",
		DatabaseID: func(name string) string {
			if name == "test" {
				return "test-id"
			}
			return ""
		},
	})
}

func (*graphCursorWindowReranker) Name() string                     { return "graph-cursor-window" }
func (*graphCursorWindowReranker) Enabled() bool                    { return true }
func (*graphCursorWindowReranker) IsAvailable(context.Context) bool { return true }
func (r *graphCursorWindowReranker) Rerank(_ context.Context, _ string, candidates []search.RerankCandidate) ([]search.RerankResult, error) {
	ids := make([]string, len(candidates))
	texts := make([]string, len(candidates))
	for i, candidate := range candidates {
		ids[i] = candidate.ID
		texts[i] = candidate.Content
	}
	r.mu.Lock()
	r.calls = append(r.calls, ids)
	r.texts = append(r.texts, texts)
	call := len(r.calls)
	r.mu.Unlock()
	if call == r.failAt {
		return nil, errors.New("injected graph reranker failure")
	}
	results := make([]search.RerankResult, len(candidates))
	for i, candidate := range candidates {
		results[i] = search.RerankResult{
			ID: candidate.ID, OriginalRank: i + 1, NewRank: i + 1,
			FinalScore: 1 - float64(i)/float64(len(candidates)+1),
		}
	}
	return results, nil
}

func TestRankedGraphCursorPastRerankWindow(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ctx := t.Context()
		store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
		exec := NewStorageExecutor(store)
		svc := search.NewService(store, 2, nil)
		t.Cleanup(func() { require.NoError(t, svc.Close()) })
		svc.EnableRelationshipSearch(nil)
		exec.SetSearchService(svc)
		// One index build supplies the report's 101, 260 and 1,000-node
		// populations, plus a distinct mixed 130-node/129-edge query.
		for i := 0; i < 1000; i++ {
			words := []string{"allgroup"}
			if i < 260 {
				words = append(words, "mediumgroup")
			}
			if i < 130 {
				words = append(words, "mixedgroup")
			}
			if i < 101 {
				words = append(words, "smallgroup")
			}
			content := strings.Join(words, " ")
			id := storage.NodeID(fmt.Sprintf("source%d", i))
			_, err := store.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"PDSearchSource"}, Properties: map[string]any{"id": string(id), "content": content, "search_text": content, "secret": "classifiedtoken"}})
			require.NoError(t, err)
		}
		for i := 1; i < 130; i++ {
			require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: storage.EdgeID(fmt.Sprintf("link%d", i)), StartNode: "source0", EndNode: storage.NodeID(fmt.Sprintf("source%d", i)), Type: "PD_RELATION", Properties: map[string]any{"reason": "mixedgroup", "secret": "classifiedtoken"}}))
		}
		svc.StartRelationshipIndex()
		require.NoError(t, svc.BuildIndexes(ctx))

		pageAll := func(t *testing.T, readCtx context.Context, query string, reranker *graphCursorWindowReranker, maxResults int64, want, wantNodes, wantRelationships int) {
			t.Helper()
			exec.SetEmbedder(rerankTruthfulnessEmbedder{chunks: []string{query}})
			svc.SetReranker(reranker)
			request := map[string]any{"query": query, "n": int64(50), "limit": int64(50), "rerankTopK": int64(100), "minRRFScore": float64(0)}
			if maxResults > 0 {
				request["maxResults"] = maxResults
			}
			seen := make(map[string]bool, want)
			delivered := make([]string, 0, want)
			nodes, relationships := 0, 0
			var terminal map[string]any
			fallback := false
			for pull := 0; pull < 25; pull++ {
				result, err := exec.Execute(readCtx, "CALL db.rretrieveGraph($request) YIELD page RETURN page", map[string]any{"request": request})
				require.NoError(t, err)
				require.Len(t, result.Rows, 1)
				page := result.Rows[0][0].(map[string]any)
				for _, value := range page["results"].([]any) {
					hit := value.(map[string]any)
					key := ""
					if hit["kind"] == "relationship" {
						key = "\x00r" + string(hit["relationship"].(*storage.Edge).ID)
						relationships++
					} else {
						key = string(hit["node"].(*storage.Node).ID)
						nodes++
					}
					require.False(t, seen[key], "duplicate graph hit %s", key)
					seen[key] = true
					delivered = append(delivered, key)
				}
				if page["fallback_reason"] == string(search.SearchFallbackRerankFailed) {
					fallback = true
				}
				if !page["has_more"].(bool) {
					terminal = page
					break
				}
				request = map[string]any{"qid": page["qid"], "n": int64(50)}
			}
			require.NotNil(t, terminal, "graph cursor did not terminate")
			reranker.mu.Lock()
			providerInputs := 0
			for _, call := range reranker.calls {
				providerInputs += len(call)
			}
			reranker.mu.Unlock()
			t.Logf("query=%s delivered=%d provider_inputs=%d", query, len(seen), providerInputs)
			require.Len(t, seen, want, "graph cursor silently stopped at the first rerank window")
			if wantNodes >= 0 {
				require.Equal(t, wantNodes, nodes)
				require.Equal(t, wantRelationships, relationships)
			}
			if maxResults > 0 {
				require.Equal(t, search.SearchContinuationMaxResultsComplete, terminal["completion"])
			}
			if reranker.failAt > 0 {
				require.True(t, fallback, "provider failure must be reported with fused-order fallback")
			}
			reranker.mu.Lock()
			defer reranker.mu.Unlock()
			if reranker.failAt > 0 {
				require.GreaterOrEqual(t, len(reranker.calls), reranker.failAt)
				position := make(map[string]int, len(delivered))
				for i, id := range delivered {
					position[id] = i
				}
				failedWindow := reranker.calls[reranker.failAt-1]
				for i := 1; i < len(failedWindow); i++ {
					require.Less(t, position[failedWindow[i-1]], position[failedWindow[i]], "failed window must retain fused order")
				}
			}
			submitted := make(map[string]bool, want)
			for _, call := range reranker.calls {
				require.LessOrEqual(t, len(call), 100, "rerankTopK bounds one provider window")
				for _, id := range call {
					require.False(t, submitted[id], "candidate sent to reranker twice: %s", id)
					submitted[id] = true
				}
			}
			for _, id := range delivered {
				require.True(t, submitted[id], "delivered hit did not enter a rerank window: %s", id)
			}
			if maxResults == 0 {
				require.Len(t, submitted, want, "every eligible hit must enter one rerank window")
			}
		}

		for _, size := range []struct {
			query string
			want  int
		}{{"smallgroup", 101}, {"mediumgroup", 260}, {"allgroup", 1000}} {
			t.Run(fmt.Sprintf("%d nodes", size.want), func(t *testing.T) {
				pageAll(t, ctx, size.query, &graphCursorWindowReranker{}, 0, size.want, size.want, 0)
			})
		}
		require.Eventually(t, func() bool {
			result, err := exec.Execute(ctx, "CALL db.retrieveRelationships({query:'mixedgroup',limit:150})", nil)
			return err == nil && len(result.Rows) == 129
		}, 10*time.Second, 20*time.Millisecond)
		t.Run("mixed nodes and relationships", func(t *testing.T) {
			pageAll(t, ctx, "mixedgroup", &graphCursorWindowReranker{}, 0, 259, 130, 129)
		})
		t.Run("provider fails in later window", func(t *testing.T) {
			pageAll(t, ctx, "mixedgroup", &graphCursorWindowReranker{failAt: 2}, 0, 259, 130, 129)
		})
		t.Run("caller ceiling", func(t *testing.T) {
			pageAll(t, ctx, "mixedgroup", &graphCursorWindowReranker{}, 75, 75, -1, -1)
		})
		t.Run("restricted fields stay out of later rerank windows", func(t *testing.T) {
			scoped := graphCursorScopedReader(t, ctx)
			reranker := &graphCursorWindowReranker{}
			pageAll(t, scoped, "mixedgroup", reranker, 0, 259, 130, 129)
			reranker.mu.Lock()
			defer reranker.mu.Unlock()
			require.Greater(t, len(reranker.texts), 1, "test must reach later rerank windows")
			require.Contains(t, strings.Join(reranker.texts[1], " "), "mixedgroup", "later windows must retain authorized searchable text")
			for _, texts := range reranker.texts {
				for _, candidateText := range texts {
					require.NotContains(t, candidateText, "classifiedtoken", "restricted property reached reranker")
				}
			}
		})
	})
}

func TestRankedGraphCursorScopedRerankReadFailure(t *testing.T) {
	forEachParser(t, func(t *testing.T) {
		ctx := t.Context()
		fault := &graphCursorFaultStore{Engine: newTestMemoryEngine(t), reads: make(map[storage.EdgeID]int)}
		store := storage.NewNamespacedEngine(fault, "test")
		exec := NewStorageExecutor(store)
		svc := search.NewService(store, 2, nil)
		t.Cleanup(func() { require.NoError(t, svc.Close()) })
		svc.EnableRelationshipSearch(nil)
		exec.SetSearchService(svc)
		exec.SetEmbedder(rerankTruthfulnessEmbedder{chunks: []string{"mixedgroup"}})
		for i := 0; i < 2; i++ {
			id := storage.NodeID(fmt.Sprintf("source%d", i))
			_, err := store.CreateNode(ctx, &storage.Node{ID: id, Labels: []string{"PDSearchSource"}, Properties: map[string]any{
				"content": "mixedgroup", "search_text": "mixedgroup", "secret": "classifiedtoken",
			}})
			require.NoError(t, err)
		}
		require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "link1", StartNode: "source0", EndNode: "source1", Type: "PD_RELATION", Properties: map[string]any{
			"reason": "mixedgroup", "secret": "classifiedtoken",
		}}))
		// The fault wrapper deliberately exposes only Engine; build the
		// relationship index from its completed fixture before enabling reads.
		svc.StartRelationshipIndex()
		require.NoError(t, svc.BuildIndexes(ctx))
		var indexedRows int
		var indexedErr error
		require.Eventually(t, func() bool {
			result, err := exec.Execute(ctx, "CALL db.retrieveRelationships({query:'mixedgroup',limit:3})", nil)
			indexedErr = err
			if err == nil {
				indexedRows = len(result.Rows)
			}
			return err == nil && indexedRows == 1
		}, 10*time.Second, 20*time.Millisecond, "relationship index did not expose the fixture: rows=%d err=%v", indexedRows, indexedErr)

		reranker := &graphCursorWindowReranker{}
		svc.SetReranker(reranker)
		fault.mu.Lock()
		fault.enabled = true
		fault.reads = make(map[storage.EdgeID]int)
		fault.mu.Unlock()
		result, err := exec.Execute(graphCursorScopedReader(t, ctx), "CALL db.rretrieveGraph({query:'mixedgroup',n:3,limit:3,rerankTopK:3,minRRFScore:0}) YIELD page RETURN page", nil)
		require.NoError(t, err)
		require.Len(t, result.Rows, 1)
		page := result.Rows[0][0].(map[string]any)
		require.Len(t, page["results"], 3)
		fault.mu.Lock()
		failures := fault.failures
		fault.mu.Unlock()
		require.Equal(t, 1, failures, "fixture must fail the rerank read after scoped admission")
		reranker.mu.Lock()
		defer reranker.mu.Unlock()
		var relationshipText string
		for call, ids := range reranker.calls {
			for i, id := range ids {
				text := reranker.texts[call][i]
				require.NotContains(t, text, "classifiedtoken", "restricted property reached reranker after read failure")
				if id == "\x00rlink1" {
					relationshipText = text
				}
			}
		}
		require.Contains(t, relationshipText, "mixedgroup", "authorized relationship text should survive the failed reread")
	})
}
