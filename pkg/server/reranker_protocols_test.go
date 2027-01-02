package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/neo4j/neo4j-go-driver/v5/neo4j"
	"github.com/orneryd/nornicdb/pkg/bolt"
	gen "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// shownHit is a hit as a client sees it; Rerank is nil for none.
type shownHit struct {
	ID         string
	Score, RRF float64
	Rerank     any
}

// shownAnswer is an answer as a client sees it: of pages, all hits and the last page's method and
// reason.
type shownAnswer struct {
	Hits           []shownHit
	Method, Reason string
	Pages          [][2]string // method and reason of each page
}

// statedReranker says what the test states about each document, by the word in it.
type statedReranker struct {
	verdicts map[string]search.RerankVerdict
	fails    bool
	works    int // that many times, and then it fails; 0 for always
	calls    int
}

func (*statedReranker) Name() string                     { return "stated" }
func (*statedReranker) Enabled() bool                    { return true }
func (*statedReranker) IsAvailable(context.Context) bool { return true }
func (r *statedReranker) Rerank(_ context.Context, _ string, candidates []search.RerankCandidate) ([]search.RerankAnswer, error) {
	if r.calls++; r.fails || r.works > 0 && r.calls > r.works {
		return nil, errors.New("down")
	}
	var answers []search.RerankAnswer
	for index, candidate := range candidates {
		for word, verdict := range r.verdicts {
			if strings.HasSuffix(candidate.Content, word) {
				answers = append(answers, search.RerankAnswer{ID: candidate.ID, OriginalRank: index + 1, Verdict: verdict})
			}
		}
	}
	return answers, nil
}

// Every protocol gives exactly what the search service decided: the same hits in the same order,
// every score, method and reason. The rerankers make each mistake on the way visible: an order
// that no score shows, scores against the order of the fusion, hits below a minimum, hits without
// a score, scores that are alike, and a failure.
func TestEveryProtocolGivesWhatWasDecided(t *testing.T) {
	ways := newRerankWays(t, "third")
	ways.server.db.SetEmbedder(chunkedEmbedder{})
	openBolt(ways)
	scored, placed := search.RerankScored, search.RerankPlaced
	type verdicts = map[string]search.RerankVerdict
	for _, c := range []struct {
		name     string
		reranker search.Reranker
		order    string // of the hits by hand: f(irst), s(econd), t(hird), and with the minimum 0.5
		checked  string
		rerank   bool
		reason   string
		unscored string // the reason with the minimum, if it is another
	}{
		{"places without scores", &statedReranker{verdicts: verdicts{"first": placed(2), "second": placed(3), "third": placed(1)}}, "tfs", "tfs", true, "", "rerank_min_score_not_applied"},
		{"scores against the fusion", &statedReranker{verdicts: verdicts{"first": scored(.1), "second": scored(.5), "third": scored(.9)}}, "tsf", "ts", true, "", ""},
		{"two left out", &statedReranker{verdicts: verdicts{"third": scored(.9)}}, "tfs", "t", true, "", ""},
		{"scores alike", &statedReranker{verdicts: verdicts{"first": scored(.49), "second": scored(.50), "third": scored(.51)}}, "fst", "st", false, "rerank_scores_flat", "rerank_scores_flat"},
		{"zero beside none", &statedReranker{verdicts: verdicts{"first": scored(-.25), "second": scored(0)}}, "sft", "", true, "", ""},
		{"above 1 and below 0", &statedReranker{verdicts: verdicts{"first": scored(-2), "second": scored(1.5), "third": scored(.25)}}, "stf", "s", true, "", ""},
		{"all low", &statedReranker{verdicts: verdicts{"first": scored(.01), "second": scored(-3), "third": scored(.2)}}, "tfs", "", true, "", ""},
		{"fails", &statedReranker{fails: true}, "fst", "fst", false, "rerank_failed", "rerank_failed"},
		{"none", nil, "fst", "fst", false, "", ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			ways.t = t
			ways.set(c.reranker)
			decided := &decidedAnswers{rerankWays: ways}
			words := map[byte]string{'f': "first", 's': "second", 't': "third"}
			// The service itself is held against the table, and each protocol against the service.
			byHand := func(way string, minimum bool, got shownAnswer, fusedLast bool) {
				t.Helper()
				want, reason := c.order, c.reason
				if minimum {
					want, reason = c.checked, c.unscored
				}
				ids := ""
				for _, hit := range got.Hits {
					ids += hit.ID[:1]
				}
				require.Equal(t, want, ids, way)
				require.Equal(t, reason, got.Reason, way)
				require.Equal(t, c.rerank, strings.HasSuffix(got.Method, "+rerank"), "%s: %s", way, got.Method)
				require.LessOrEqual(t, strings.Count(got.Method, "+rerank"), 1, way)
				for index, hit := range got.Hits {
					var said any
					if stated, is := c.reranker.(*statedReranker); is && !stated.fails && stated.verdicts[words[want[index]]].Score.Given {
						said = stated.verdicts[words[want[index]]].Score.Value
					}
					require.Equal(t, said, hit.Rerank, "%s: %s", way, hit.ID)
					if said != nil && c.rerank && !fusedLast {
						require.Equal(t, said, hit.Score, way)
					} else {
						require.Equal(t, hit.RRF, hit.Score, way)
					}
				}
			}

			for _, minimum := range []bool{false, true} {
				settings, least := "", 0.0
				if minimum {
					settings, least = ", rerankMinScore: 0.5", .5
				}
				for procedure, graph := range map[string]bool{"db.rretrieve": false, "db.rretrieveGraph": true} {
					options := func(query string) *search.SearchOptions {
						options := search.GetAdaptiveRRFConfig(query)
						options.Limit, options.Types, options.RerankMinScore, options.Graph = 5, []string{"Three"}, least, graph
						return options
					}
					for _, query := range []string{"alpha", "alpha / document"} {
						way := fmt.Sprintf("%s %q%s", procedure, query, settings)
						want := decided.oneShot(query, options(query))
						byHand("the service, "+way, minimum, want, strings.Contains(query, "/"))
						request := "{query: '" + query + "', limit: 5, types: ['Three']" + settings + "}"
						require.Equal(t, want, ways.rows(ways.cypherRows, procedure, request, want), "Cypher over HTTP, "+way)
						require.Equal(t, want, ways.rows(ways.boltRows, procedure, request, want), "Bolt, "+way)
						for _, mode := range []string{"ranked", "ranked_then_id"} {
							if graph && mode != "ranked" {
								continue
							}
							want := decided.pages(query, options(query), mode)
							byHand("the service, "+way+", "+mode, minimum, want, false)
							request := strings.TrimSuffix(request, "}") + ", n: 1, mode: '" + mode + "'}"
							require.Equal(t, want, ways.pageRows(ways.cypherRows, procedure, request), "Cypher over HTTP, "+way+", "+mode)
							require.Equal(t, want, ways.pageRows(ways.boltRows, procedure, request), "Bolt, "+way+", "+mode)
						}
					}
				}

				// db.rerank
				candidates := []search.RerankCandidate{{ID: "first", Content: "alpha first", Score: 3}, {ID: "second", Content: "alpha second", Score: 2}, {ID: "third", Content: "alpha third", Score: 1}}
				var texts []string
				for _, candidate := range candidates {
					texts = append(texts, fmt.Sprintf("{id: '%s', content: '%s', score: %.1f}", candidate.ID, candidate.Content, candidate.Score))
				}
				const columns = "id, original_rank, new_rank, bi_score, cross_score, final_score, final_score_source"
				statement := "CALL db.rerank({query: 'alpha', candidates: [" + strings.Join(texts, ", ") + "]" + settings + "}) YIELD " + columns + " RETURN " + columns
				ranked, err := ways.service.RerankCandidates(t.Context(), "alpha", candidates, &search.SearchOptions{RerankMinScore: least})
				if stated, is := c.reranker.(*statedReranker); is && stated.fails {
					require.Error(t, err)
					continue
				}
				require.NoError(t, err)
				var want [][]any
				for _, row := range ranked {
					shown := []any{row.ID, float64(row.OriginalRank), float64(row.NewRank), row.BiScore, nil, row.FinalScore, "candidate"}
					if row.Scored {
						shown[4], shown[6] = row.CrossScore, "reranker"
					} else if row.Placed {
						shown[6] = "reranker_order"
					}
					want = append(want, shown)
				}
				require.Equal(t, want, ways.cypherRows(statement), "db.rerank over HTTP")
				require.Equal(t, want, ways.boltRows(statement), "db.rerank over Bolt")
			}

			// HTTP and gRPC have no minimum of their own.
			httpOptions := func() *search.SearchOptions {
				options := search.GetAdaptiveRRFConfig("alpha")
				options.Limit, options.Types = 5, []string{"Three"}
				return options
			}
			grpcOptions := func() *search.SearchOptions {
				options := search.DefaultSearchOptions()
				options.Limit, options.Types = 5, []string{"Three"}
				return options
			}
			require.Equal(t, decided.oneShot("alpha", httpOptions()), ways.httpAnswer(""), "HTTP")
			require.Equal(t, narrowed(decided.oneShot("alpha", grpcOptions())), ways.grpcAnswer(""), "gRPC")
			for _, mode := range []string{"ranked", "ranked_then_id"} {
				require.Equal(t, decided.pages("alpha", httpOptions(), mode), ways.httpAnswer(mode), "HTTP, "+mode)
				require.Equal(t, narrowed(decided.pages("alpha", grpcOptions(), mode)), ways.grpcAnswer(mode), "gRPC, "+mode)
			}
		})
	}
}

// Method and reason of each page are those of the steps so far: here the second step's rerank fails.
func TestEveryPageSaysWhatItsStepsDecided(t *testing.T) {
	ways := newRerankWays(t, "third")
	openBolt(ways)
	ways.steps = 1
	reranker := &statedReranker{verdicts: map[string]search.RerankVerdict{"first": search.RerankScored(.9), "second": search.RerankScored(.8), "third": search.RerankScored(.7)}, works: 1}
	ways.set(reranker)
	decided := &decidedAnswers{rerankWays: ways}
	options := func(options *search.SearchOptions) *search.SearchOptions {
		options.Limit, options.Types = 1, []string{"Three"}
		return options
	}
	const request = "{query: 'alpha', limit: 1, n: 1, mode: 'ranked', types: ['Three']}"
	fresh := func(ask func() shownAnswer) shownAnswer {
		reranker.calls = 0
		return ask()
	}
	want := fresh(func() shownAnswer {
		return decided.pages("alpha", options(search.GetAdaptiveRRFConfig("alpha")), "ranked")
	})
	require.Len(t, want.Hits, 3)
	require.Equal(t, [2]string{"rrf_hybrid+rerank", ""}, want.Pages[0])
	require.Equal(t, [2]string{"rrf_hybrid+rerank", "rerank_failed"}, want.Pages[1])
	require.Equal(t, want, fresh(func() shownAnswer { return ways.httpAnswer("ranked") }), "HTTP")
	require.Equal(t, want, fresh(func() shownAnswer { return ways.pageRows(ways.cypherRows, "db.rretrieve", request) }), "Cypher over HTTP")
	require.Equal(t, want, fresh(func() shownAnswer { return ways.pageRows(ways.boltRows, "db.rretrieve", request) }), "Bolt")
	want = fresh(func() shownAnswer { return decided.pages("alpha", options(search.DefaultSearchOptions()), "ranked") })
	require.Equal(t, narrowed(want), fresh(func() shownAnswer { return ways.grpcAnswer("ranked") }), "gRPC")
}

// decidedAnswers asks the search service itself.
type decidedAnswers struct{ *rerankWays }

func (d *decidedAnswers) split(_ context.Context, query string) ([]string, error) {
	return strings.Split(query, " / "), nil
}

func (d *decidedAnswers) embed(context.Context, string) ([]float32, error) {
	vector, err := chunkedEmbedder{}.Embed(context.Background(), "alpha")
	return vector, err
}

func (d *decidedAnswers) oneShot(query string, options *search.SearchOptions) shownAnswer {
	d.t.Helper()
	options.RerankEnabled = true
	response, err := search.SearchTextChunks(d.t.Context(), query, options, d.split, d.embed, d.service.Search)
	require.NoError(d.t, err)
	return shownBy(response.Results, response.SearchMethod, string(response.FallbackReason))
}

func (d *decidedAnswers) pages(query string, options *search.SearchOptions, mode string) (shown shownAnswer) {
	d.t.Helper()
	options.RerankEnabled = true
	request := search.SearchContinuationRequest{Owner: "decided", Database: d.database, Mode: search.SearchContinuationMode(mode), N: 1}
	if options.Graph {
		request.Procedure = "db.rretrieveGraph" // a cursor belongs to its procedure
	}
	page, err := d.service.SearchTextContinuation(d.t.Context(), query, options, request, d.split, d.embed, d.service.Search, search.ChunkedSearchErrorPolicy{})
	for {
		require.NoError(d.t, err)
		part := shownBy(page.Results, page.SearchMethod, string(page.FallbackReason))
		part.Hits, part.Pages = append(shown.Hits, part.Hits...), append(shown.Pages, [2]string{part.Method, part.Reason})
		if shown = part; !page.HasMore {
			return shown
		}
		request.QID = page.QID
		page, err = d.service.SearchTextContinuation(d.t.Context(), "", nil, request, nil, nil, nil, search.ChunkedSearchErrorPolicy{})
	}
}

func shownBy(results []search.SearchResult, method, reason string) shownAnswer {
	shown := shownAnswer{Method: method, Reason: reason}
	for _, hit := range results {
		shown.Hits = append(shown.Hits, shownHit{hit.ID, hit.Score, hit.RRFScore, hit.RerankScore.Any()})
	}
	return shown
}

// narrowed is an answer with the precision of gRPC, whose score and rrf_score are floats.
func narrowed(shown shownAnswer) shownAnswer {
	for index := range shown.Hits {
		shown.Hits[index].Score, shown.Hits[index].RRF = float64(float32(shown.Hits[index].Score)), float64(float32(shown.Hits[index].RRF))
	}
	return shown
}

// rows are a procedure's hits. An answer without any says nothing about method and reason, so
// they are taken from what it is compared with.
func (w *rerankWays) rows(ask func(string) [][]any, procedure, request string, empty shownAnswer) (shown shownAnswer) {
	w.t.Helper()
	for _, row := range ask("CALL " + procedure + "(" + request + ") YIELD node, score, rrf_score, rerank_score, search_method, fallback_reason RETURN node.content, score, rrf_score, rerank_score, search_method, fallback_reason") {
		shown.Hits = append(shown.Hits, shownCypher(row))
		shown.Method, shown.Reason = row[4].(string), row[5].(string)
	}
	if len(shown.Hits) == 0 {
		shown.Method, shown.Reason = empty.Method, empty.Reason
	}
	return shown
}

func (w *rerankWays) pageRows(ask func(string) [][]any, procedure, request string) (shown shownAnswer) {
	w.t.Helper()
	for {
		page := ask("CALL " + procedure + "(" + request + ") YIELD page RETURN page.search_method, page.fallback_reason, [r IN page.results | [r.node.content, r.score, r.rrf_score, r.rerank_score]], page.has_more, page.qid")[0]
		shown.Method, shown.Reason = page[0].(string), page[1].(string)
		shown.Pages = append(shown.Pages, [2]string{shown.Method, shown.Reason})
		for _, hit := range page[2].([]any) {
			shown.Hits = append(shown.Hits, shownCypher(hit.([]any)))
		}
		if page[3] != true {
			return shown
		}
		request = "{qid: '" + page[4].(string) + "', n: 1}"
	}
}

func shownCypher(row []any) shownHit {
	words := strings.Fields(row[0].(string))
	return shownHit{words[len(words)-1], row[1].(float64), row[2].(float64), row[3]}
}

func (w *rerankWays) cypherRows(statement string) [][]any {
	w.t.Helper()
	_, rows := w.cypher(statement)
	return rows
}

func (w *rerankWays) boltRows(statement string) (rows [][]any) {
	w.t.Helper()
	w.asked++
	session := w.bolt.NewSession(w.t.Context(), neo4j.SessionConfig{DatabaseName: w.database})
	defer session.Close(context.Background())
	result, err := session.Run(w.t.Context(), fmt.Sprintf("%s, %d AS call", statement, w.asked), nil)
	require.NoError(w.t, err, statement)
	records, err := result.Collect(w.t.Context())
	require.NoError(w.t, err, statement)
	for _, record := range records {
		row := record.Values[:len(record.Values)-1]
		for index := range row {
			if number, is := row[index].(int64); is {
				row[index] = float64(number) // as JSON gives it
			}
		}
		rows = append(rows, row)
	}
	return rows
}

// limit is what httpAnswer and grpcAnswer ask for.
func (w *rerankWays) limit() int {
	if w.steps > 0 {
		return w.steps
	}
	return 5
}

// httpAnswer asks POST /nornicdb/search, for all pages if there is a mode.
func (w *rerankWays) httpAnswer(mode string) (shown shownAnswer) {
	w.t.Helper()
	request := map[string]any{"query": "alpha", "limit": w.limit(), "labels": []string{"Three"}}
	if mode != "" {
		request["mode"], request["n"] = mode, 1
	}
	type hit struct {
		Node  struct{ ID string }
		Score float64
		RRF   float64 `json:"rrf_score"`
		Said  any     `json:"rerank_score"`
	}
	for {
		response := makeRequest(w.t, w.server, http.MethodPost, "/nornicdb/search", request, w.token)
		require.Equal(w.t, http.StatusOK, response.Code, response.Body.String())
		var page struct {
			Results []hit
			QID     string
			More    bool   `json:"has_more"`
			Method  string `json:"search_method"`
			Reason  string `json:"fallback_reason"`
		}
		if mode == "" {
			require.NoError(w.t, json.Unmarshal(response.Body.Bytes(), &page.Results))
			page.Method, page.Reason = response.Header().Get("X-NornicDB-Search-Method"), response.Header().Get("X-NornicDB-Search-Fallback-Reason")
		} else {
			require.NoError(w.t, json.Unmarshal(response.Body.Bytes(), &page))
		}
		for _, hit := range page.Results {
			shown.Hits = append(shown.Hits, shownHit{hit.Node.ID, hit.Score, hit.RRF, hit.Said})
		}
		if mode != "" {
			shown.Pages = append(shown.Pages, [2]string{page.Method, page.Reason})
		}
		if shown.Method, shown.Reason = page.Method, page.Reason; !page.More {
			return shown
		}
		request = map[string]any{"qid": page.QID, "n": 1}
	}
}

func (w *rerankWays) grpcAnswer(mode string) (shown shownAnswer) {
	w.t.Helper()
	request := &gen.SearchTextRequest{Query: "alpha", Limit: uint32(w.limit()), Labels: []string{"Three"}, Mode: mode}
	if mode != "" {
		request.N = 1
	}
	for {
		answer, err := gen.NewNornicSearchClient(w.connection).SearchText(w.t.Context(), request)
		require.NoError(w.t, err)
		for _, hit := range answer.Hits {
			var said any
			if hit.RerankScore != nil {
				said = hit.GetRerankScore()
			}
			shown.Hits = append(shown.Hits, shownHit{hit.NodeId, float64(hit.Score), float64(hit.RrfScore), said})
		}
		if mode != "" {
			shown.Pages = append(shown.Pages, [2]string{answer.SearchMethod, answer.FallbackReason})
		}
		if shown.Method, shown.Reason = answer.SearchMethod, answer.FallbackReason; !answer.HasMore {
			return shown
		}
		request = &gen.SearchTextRequest{Qid: answer.Qid, N: 1}
	}
}

// openBolt adds a Bolt server over the same databases, and a driver to it.
func openBolt(ways *rerankWays) {
	t := ways.t
	t.Helper()
	config := bolt.DefaultConfig()
	config.DatabaseExecutorOptions = ways.server.DatabaseScopedExecutorOptions
	peer := bolt.NewWithDatabaseManager(config, nil, ways.server.GetDatabaseManager())
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	done := make(chan error, 1)
	go func() { done <- peer.Serve(listener) }()
	t.Cleanup(func() { _ = peer.Close(); <-done })
	ways.bolt, err = neo4j.NewDriverWithContext("bolt://"+listener.Addr().String(), neo4j.NoAuth())
	require.NoError(t, err)
	t.Cleanup(func() { _ = ways.bolt.Close(context.Background()) })
}

// addThree adds another document with the label Three.
func addThree(t *testing.T, engine storage.Engine, id string, y float32) {
	t.Helper()
	_, err := engine.CreateNode(t.Context(), &storage.Node{ID: storage.NodeID(id), Labels: []string{"Three"},
		Properties: map[string]any{"content": "alpha document, longer and so a worse match, the " + id}, ChunkEmbeddings: [][]float32{{1, y}}})
	require.NoError(t, err)
}
