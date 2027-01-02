package server

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/search"
	"github.com/stretchr/testify/require"
)

// An answer that rests on an outage of the reranker isn't kept, whether its health address is down or
// the call fails: the same statement asks again, and then the minimum applies. An answer without a
// failure is kept. The health address is asked by each query chunk while it is up, and once in all when it
// is down.
func TestAnAnswerFromAnOutageIsNotKept(t *testing.T) {
	ways := newRerankWays(t)
	ways.server.db.SetEmbedder(chunkedEmbedder{})
	var down, unreachable atomic.Bool
	var asked, health atomic.Int32
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasSuffix(r.URL.Path, "/rerank") {
			health.Add(1)
			if unreachable.Load() {
				w.WriteHeader(http.StatusServiceUnavailable)
			}
			return
		}
		asked.Add(1)
		if down.Load() {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		var request struct{ Documents []string }
		_ = json.NewDecoder(r.Body).Decode(&request)
		results := []map[string]any{}
		for index, document := range request.Documents {
			score := 0.1
			if strings.Contains(document, "second") {
				score = 0.9
			}
			results = append(results, map[string]any{"index": index, "relevance_score": score})
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"results": results})
	}))
	t.Cleanup(provider.Close)
	encoder := func() search.Reranker {
		return search.NewCrossEncoder(&search.CrossEncoderConfig{Enabled: true, APIURL: provider.URL + "/rerank", Model: "stand-in", Timeout: 5 * time.Second})
	}
	ways.set(encoder())
	for outage, c := range map[string]struct {
		out   *atomic.Bool
		calls int32
	}{"the call fails": {&down, 1}, "the health address is down": {&unreachable, 0}} {
		for _, procedure := range []string{"db.rretrieve", "db.rretrieveGraph"} {
			for chunks, query := range map[int32]string{1: "alpha", 3: "alpha / document / second"} {
				for _, columns := range []string{"node", "node, fallback_reason"} {
					t.Run(fmt.Sprint(outage, " ", procedure, " ", chunks, " ", columns), func(t *testing.T) {
						ways.t = t
						statement := "CALL " + procedure + "({query: '" + query + "', limit: 5, types: ['Two'], rerankMinScore: 0.5}) YIELD " + columns + " RETURN " + strings.Replace(columns, "node", "node.content", 1) + ", '" + outage + "'"
						ask := func(rows int, calls, healths int32) [][]any {
							t.Helper()
							asked.Store(0)
							health.Store(0)
							_, got := ways.same(statement)
							require.Len(t, got, rows)
							require.Equal(t, calls, asked.Load(), "calls")
							require.Equal(t, healths, health.Load(), "health")
							return got
						}
						c.out.Store(true)
						healths := int32(1)
						if c.calls > 0 {
							healths = chunks
						}
						unfiltered := ask(2, c.calls*chunks, healths)
						c.out.Store(false)
						if strings.Contains(columns, "reason") {
							require.Equal(t, "rerank_failed", unfiltered[0][1])
						}
						// It is back and has to be asked. Then the answer is kept as long as the index is
						// the same: the first searches start to build the vector graph, and when that is
						// there, a kept answer doesn't hold any more.
						for revision := ways.service.IndexRevision() + 1; revision != ways.service.IndexRevision(); {
							revision = ways.service.IndexRevision()
							_, rows := ways.same(statement)
							require.Len(t, rows, 1)
							require.Contains(t, rows[0][0], "second")
							asked.Store(0)
							_, again := ways.same(statement)
							require.Equal(t, rows, again)
							if changed := ways.service.IndexRevision() != revision; asked.Load() != 0 {
								require.True(t, changed, "asked again although the index is the same")
								t.Log("the index changed in between")
							}
						}
						ways.service.SetReranker(encoder())
						ask(1, chunks, chunks) // a change like that one
					})
				}
			}
		}
	}
}
