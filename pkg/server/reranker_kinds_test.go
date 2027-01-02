package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"

	gen "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/voyage"
	"github.com/stretchr/testify/require"
)

// kindSaid is what a stand-in answers about the documents it was given, by the word in each: it
// answers from the last document to the first, or, for an order, by the scores from the highest
// down and of equal ones the last first.
type kindSaid struct{ scores map[string]float64 }

type indexedScore struct {
	index int
	score float64
}

func (s *kindSaid) about(documents []string) (said []indexedScore) {
	for index := len(documents) - 1; index >= 0; index-- {
		for word, score := range s.scores {
			if strings.Contains(documents[index], word) {
				said = append(said, indexedScore{index, score})
			}
		}
	}
	return said
}

func (s *kindSaid) Score(_ context.Context, _, document string) (float32, error) {
	for word, score := range s.scores {
		if strings.Contains(document, word) {
			return float32(score), nil
		}
	}
	return 0, nil
}

func (s *kindSaid) http(t *testing.T, field string) string {
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var request struct{ Documents []string }
		_ = json.NewDecoder(r.Body).Decode(&request)
		results := []map[string]any{}
		for _, one := range s.about(request.Documents) {
			results = append(results, map[string]any{"index": one.index, "relevance_score": one.score})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{field: results})
	}))
	t.Cleanup(provider.Close)
	return provider.URL
}

var promptDocument = regexp.MustCompile(`(?s)\d+\) id=[^\n]*\n(.*?)\n---`)

// model answers a prompt with scores or with an order only.
func (s *kindSaid) model(orderOnly bool) search.LLMFunc {
	return func(_ context.Context, prompt string) (string, error) {
		var documents []string
		for _, match := range promptDocument.FindAllStringSubmatch(prompt, -1) {
			documents = append(documents, match[1])
		}
		said := s.about(documents)
		if orderOnly {
			sort.SliceStable(said, func(i, j int) bool { return said[i].score > said[j].score })
			order := []int{}
			for _, one := range said {
				order = append(order, one.index)
			}
			answer, err := json.Marshal(map[string]any{"order": order})
			return string(answer), err
		}
		ranked := []map[string]any{}
		for _, one := range said {
			ranked = append(ranked, map[string]any{"index": one.index, "score": one.score})
		}
		answer, err := json.Marshal(map[string]any{"ranked": ranked})
		return string(answer), err
	}
}

// ownReranker is a provider of one's own: it names the candidates by ID alone. The table uses a
// new pointer each time: the cache keeps its answers for a reranker that is equal to the last one.
type ownReranker struct {
	*kindSaid
	minimum float64
}

func (ownReranker) Name() string                     { return "own" }
func (ownReranker) Enabled() bool                    { return true }
func (ownReranker) IsAvailable(context.Context) bool { return true }
func (r ownReranker) MinimumScore() float64          { return r.minimum }
func (r ownReranker) Rerank(_ context.Context, _ string, candidates []search.RerankCandidate) ([]search.RerankAnswer, error) {
	documents := make([]string, len(candidates))
	for index, candidate := range candidates {
		documents[index] = candidate.Content
	}
	var answers []search.RerankAnswer
	for _, one := range r.about(documents) {
		answers = append(answers, search.RerankAnswer{ID: candidates[one.index].ID, Verdict: search.RerankScored(one.score)})
	}
	return answers, nil
}

// rerankerKinds makes every kind of reranker, with a configured minimum.
func rerankerKinds(t *testing.T, said *kindSaid) map[string]func(minimum float64) search.Reranker {
	admit := func(ctx context.Context) (context.Context, func(), error) { return ctx, func() {}, nil }
	httpURL, voyageURL := said.http(t, "results"), said.http(t, "data")
	model := func(orderOnly bool) func(float64) search.Reranker {
		return func(minimum float64) search.Reranker {
			return search.NewLLMReranker(&search.LLMRerankerConfig{Enabled: true, Timeout: 5 * time.Second, MinScore: minimum}, said.model(orderOnly))
		}
	}
	return map[string]func(float64) search.Reranker{
		"HTTP": func(minimum float64) search.Reranker {
			return search.NewCrossEncoder(&search.CrossEncoderConfig{Enabled: true, APIURL: httpURL + "/rerank", Model: "stand-in", Timeout: 5 * time.Second, MinScore: minimum})
		},
		"local": func(minimum float64) search.Reranker {
			return search.NewLocalReranker(said, &search.LocalRerankerConfig{Enabled: true, Timeout: 5 * time.Second, MinScore: minimum}, admit)
		},
		"model with scores": model(false),
		orderKind:           model(true),
		"Voyage": func(minimum float64) search.Reranker {
			reranker, err := voyage.NewReranker(&voyage.RerankerConfig{Enabled: true, APIURL: voyageURL, APIKey: "test", Timeout: 5 * time.Second, MinScore: minimum})
			require.NoError(t, err)
			return reranker
		},
		"own": func(minimum float64) search.Reranker { return &ownReranker{said, minimum} },
	}
}

const orderKind = "model with an order only"

// An adapter passes on what the provider said and nothing else: it doesn't sort, leave out what
// is below its minimum, or make up scores for an order.
func TestAdaptersOnlyReport(t *testing.T) {
	said := &kindSaid{map[string]float64{"first": .4, "second": .9, "third": -.2}}
	candidates := []search.RerankCandidate{{ID: "1", Content: "first", Score: 3}, {ID: "2", Content: "second", Score: 2}, {ID: "3", Content: "third", Score: 1}, {ID: "4", Content: "never", Score: 1}}
	for kind, configure := range rerankerKinds(t, said) {
		t.Run(kind, func(t *testing.T) {
			reranker := configure(.5)
			answers, err := reranker.Rerank(t.Context(), "query", candidates)
			require.NoError(t, err)
			answer := func(rank int, verdict search.RerankVerdict) search.RerankAnswer {
				return search.RerankAnswer{ID: fmt.Sprint(rank), OriginalRank: rank, Verdict: verdict}
			}
			want := []search.RerankAnswer{answer(3, search.RerankScored(-.2)), answer(2, search.RerankScored(.9)), answer(1, search.RerankScored(.4))}
			switch kind {
			case orderKind:
				want = []search.RerankAnswer{answer(2, search.RerankPlaced(1)), answer(1, search.RerankPlaced(2)), answer(3, search.RerankPlaced(3))}
			case "local": // it scores every candidate, in float32
				want = nil
				for rank, score := range []float32{.4, .9, -.2, 0} {
					want = append(want, answer(rank+1, search.RerankScored(float64(score))))
				}
			case "own": // names its candidates by ID alone
				for index := range want {
					want[index].OriginalRank = 0
				}
			}
			require.Equal(t, want, answers)
			require.Equal(t, .5, reranker.(search.RerankMinimum).MinimumScore())
		})
	}
}

// chunkedEmbedder splits a query at " / ".
type chunkedEmbedder struct{ fixedSearchEmbedder }

func (chunkedEmbedder) ChunkText(text string, _, _ int) ([]string, error) {
	return strings.Split(text, " / "), nil
}

// Every kind of reranker gives the same answer to the same scores, however it is asked: the same
// hits, in the same order, with the reranker's score and the same reason. An answer that is only
// an order gives that order, no score, and says that a minimum wasn't applied.
func TestEveryRerankerInEveryWay(t *testing.T) {
	ways := newRerankWays(t)
	ways.server.db.SetEmbedder(chunkedEmbedder{})
	ways.service.SetSearchResultCachePolicy(1000, time.Hour) // the cache gives the same answers
	said := &kindSaid{}
	const alike, unchecked = "rerank_scores_flat", "rerank_min_score_not_applied"
	type list = []string
	first, second, both, reversed := list{"first"}, list{"second"}, list{"first", "second"}, list{"second", "first"}
	kinds := rerankerKinds(t, said)
	for _, c := range []struct {
		name          string
		label         string
		first, second any // the scores, nil for a candidate left out
		configured    float64
		rows, checked list   // db.rerank, and with rerankMinScore 0.6
		hits, left    list   // the searches, and with rerankMinScore 0.6
		reason        string // of the searches
		order         list   // the order that an answer without scores gives
	}{
		{"one candidate", "One", .01, nil, 0, first, nil, first, nil, "", first},
		{"equal", "Two", .7, .7, 0, both, both, both, both, alike, reversed},
		{"alike", "Two", .60, .64, 0, reversed, reversed, both, both, alike, reversed},
		{"alike below", "Two", .55, .59, 0, reversed, nil, both, nil, alike, reversed},
		{"exactly 0.05 apart", "Two", .55, .60, 0, reversed, second, reversed, second, "", reversed},
		{"negative", "Two", -.3, -.1, 0, reversed, nil, reversed, nil, "", reversed},
		{"just below", "Two", .59, .9, 0, reversed, second, reversed, second, "", reversed},
		{"at the minimum", "Two", .6, .9, 0, reversed, reversed, reversed, reversed, "", reversed},
		{"just above", "Two", .61, .9, 0, reversed, reversed, reversed, reversed, "", reversed},
		{"one left out", "Two", nil, .7, 0, reversed, reversed, reversed, second, "", reversed},
		{"below the configured minimum", "Two", .3, .9, .5, second, second, second, second, "", reversed},
		{"at the configured minimum", "Two", .5, .9, .5, reversed, second, reversed, second, "", reversed},
		{"all below the configured minimum", "Two", .1, .2, .5, nil, nil, nil, nil, "", reversed},
	} {
		scores := map[string]float64{}
		for word, score := range map[string]any{"first": c.first, "second": c.second} {
			if score != nil {
				scores[word] = score.(float64)
			}
		}
		for kind, configure := range kinds {
			if kind == "local" && len(scores) == 1 && c.label == "Two" {
				continue // it scores every candidate
			}
			t.Run(c.name+"/"+kind, func(t *testing.T) {
				ways.t, said.scores = t, scores
				ways.set(configure(c.configured))
				candidates := rerankWaysCandidates
				if c.label == "One" {
					candidates = strings.SplitAfter(candidates, "}")[0]
				}
				given := map[string]float64{"first": 1, "second": .9}
				orderOnly := kind == orderKind
				rows, checked, hits, left, reason, reasonChecked := c.rows, c.checked, c.hits, c.left, c.reason, c.reason
				if orderOnly {
					rows, checked, hits, left, reason, reasonChecked = c.order, c.order, c.order, c.order, "", unchecked
				}
				for minimum, want := range map[string]list{"": rows, ", rerankMinScore: 0.6": checked} {
					_, got := ways.cypher("CALL db.rerank({query: 'alpha', candidates: [" + candidates + "]" + minimum + "}) YIELD id, new_rank, bi_score, cross_score, final_score, final_score_source RETURN id, new_rank, bi_score, cross_score, final_score, final_score_source")
					require.Equal(t, want, firstTexts(got), "db.rerank%s", minimum)
					for index, id := range want {
						expected := []any{id, float64(index + 1), given[id], nil, given[id], "candidate"}
						if score, scored := scores[id]; scored && orderOnly {
							expected[5] = "reranker_order"
						} else if scored {
							require.InDelta(t, score, got[index][3], 1e-7)
							expected[3], expected[4], expected[5] = got[index][3], got[index][3], "reranker"
						}
						require.Equal(t, expected, got[index])
					}
				}

				// hit is the text or ID of a hit, its score, rrf_score and rerank_score.
				check := func(way string, minimum bool, method, why string, got [][]any) {
					t.Helper()
					want, wantReason := hits, reason
					if minimum {
						want, wantReason = left, reasonChecked
					}
					ids := list(nil)
					for _, hit := range got {
						words := strings.Fields(hit[0].(string))
						ids = append(ids, words[len(words)-1])
					}
					require.Equal(t, want, ids, way)
					if len(got) > 0 || method != "" {
						require.Equal(t, wantReason, why, way)
						require.Equal(t, wantReason != alike, strings.HasSuffix(method, "+rerank"), "%s: %s", way, method)
					}
					for index, id := range ids {
						score, fused := got[index][1].(float64), got[index][2].(float64)
						verdict, scored := scores[id]
						if !scored || orderOnly {
							require.Nil(t, got[index][3], way)
						} else {
							require.InDelta(t, verdict, got[index][3], 1e-6, way)
						}
						if scored && !orderOnly && wantReason != alike && !strings.HasPrefix(method, "chunked") {
							require.InDelta(t, verdict, score, 1e-6, way)
						} else {
							require.InDelta(t, fused, score, 1e-6, way)
						}
					}
				}
				for _, minimum := range []bool{false, true} {
					settings := ", types: ['" + c.label + "']"
					if minimum {
						settings += ", rerankMinScore: 0.6"
					}
					for _, procedure := range []string{"db.rretrieve", "db.rretrieveGraph"} {
						for _, query := range []string{"alpha", "alpha / document"} {
							for _, more := range []string{"", ", failClosed: true"} {
								way := procedure + " " + query + settings + more
								_, got := ways.cypher("CALL " + procedure + "({query: '" + query + "', limit: 5" + settings + more + "}) YIELD node, score, rrf_score, rerank_score, search_method, fallback_reason RETURN node.content, score, rrf_score, rerank_score, search_method, fallback_reason")
								method, why := "", ""
								if len(got) > 0 {
									method, why = got[0][4].(string), got[0][5].(string)
								}
								check(way, minimum, method, why, got)
							}
							for _, mode := range []string{"ranked", "ranked_then_id"} {
								if mode != "ranked" && procedure == "db.rretrieveGraph" {
									continue // its pages have only the one mode
								}
								method, why, got := ways.pages(procedure, "{query: '"+query+"', n: 1, limit: 5, mode: '"+mode+"'"+settings+"}")
								// Pages rerank once, after the fusion of the chunks: score is the reranker's.
								check(procedure+" "+query+settings+", "+mode, minimum, strings.TrimPrefix(method, "chunked_"), why, got)
							}
						}
					}
				}
				body, header := ways.http(c.label)
				var got [][]any
				for _, hit := range body {
					value, there := hit["rerank_score"]
					require.True(t, there, "null, not left out")
					got = append(got, []any{hit["node"].(map[string]any)["id"], hit["score"], hit["rrf_score"], value})
				}
				check("HTTP", false, header.Get("X-NornicDB-Search-Method"), header.Get("X-NornicDB-Search-Fallback-Reason"), got)
				answer, err := gen.NewNornicSearchClient(ways.connection).SearchText(t.Context(), &gen.SearchTextRequest{Query: "alpha", Limit: 5, Labels: []string{c.label}})
				require.NoError(t, err)
				got = nil
				for _, hit := range answer.Hits {
					var verdict any
					if hit.RerankScore != nil {
						verdict = hit.GetRerankScore()
					}
					got = append(got, []any{hit.NodeId, float64(hit.Score), float64(hit.RrfScore), verdict})
				}
				check("gRPC", false, answer.SearchMethod, answer.FallbackReason, got)
			})
		}
	}
}

// pages asks for the first page and pulls all later ones.
func (w *rerankWays) pages(procedure, request string) (method, reason string, hits [][]any) {
	w.t.Helper()
	for pulls := 0; ; pulls++ {
		require.Less(w.t, pulls, 10)
		_, rows := w.cypher("CALL " + procedure + "(" + request + ") YIELD page RETURN page.search_method, page.fallback_reason, [r IN page.results | [r.node.content, r.score, r.rrf_score, r.rerank_score]], page.has_more, page.qid")
		method, reason = rows[0][0].(string), rows[0][1].(string)
		for _, hit := range rows[0][2].([]any) {
			hits = append(hits, hit.([]any))
		}
		if rows[0][3] != true {
			return method, reason, hits
		}
		request = "{qid: '" + rows[0][4].(string) + "', n: 1}"
	}
}

// failingReranker is there, or not, and fails when it is asked.
type failingReranker struct {
	ownReranker
	available bool
}

func (r failingReranker) IsAvailable(context.Context) bool { return r.available }
func (failingReranker) Rerank(context.Context, string, []search.RerankCandidate) ([]search.RerankAnswer, error) {
	return nil, errors.New("down")
}

// failClosed doesn't cover the reranker: a minimum that couldn't be compared leaves the hits in,
// with the reason, and a hit that the reranker left out is compared by its own score.
func TestFailClosedDoesNotCoverTheReranker(t *testing.T) {
	ways := newRerankWays(t)
	said := &kindSaid{map[string]float64{"second": .7}}
	kinds := rerankerKinds(t, said)
	for name, c := range map[string]struct {
		reranker search.Reranker
		minimum  string
		want     []string
		reason   string
		scored   bool // the second is
	}{
		"fails":                             {failingReranker{available: true}, "0.6", []string{"first", "second"}, "rerank_failed", false},
		"unavailable":                       {failingReranker{}, "0.6", []string{"first", "second"}, "rerank_failed", false},
		"none configured":                   {nil, "0.6", []string{"first", "second"}, "", false},
		"only an order":                     {kinds[orderKind](0), "0.6", []string{"second", "first"}, "rerank_min_score_not_applied", false},
		"left out, own score is enough":     {kinds["HTTP"](0), "0.01", []string{"second", "first"}, "", true},
		"left out, own score is not enough": {kinds["HTTP"](0), "0.6", []string{"second"}, "", true},
	} {
		t.Run(name, func(t *testing.T) {
			ways.t = t
			ways.set(c.reranker)
			for _, failClosed := range []string{"false", "true"} {
				for _, procedure := range []string{"db.rretrieve", "db.rretrieveGraph"} {
					_, rows := ways.cypher("CALL " + procedure + "({query: 'alpha', limit: 5, types: ['Two'], rerankMinScore: " + c.minimum + ", failClosed: " + failClosed + "}) YIELD node, fallback_reason, rerank_score RETURN node.content, fallback_reason, rerank_score")
					require.Len(t, rows, len(c.want))
					for index, id := range c.want {
						require.Contains(t, rows[index][0], id)
						require.Equal(t, c.reason, rows[index][1])
						require.Equal(t, c.scored && id == "second", rows[index][2] != nil)
					}
				}
			}
		})
	}
}
