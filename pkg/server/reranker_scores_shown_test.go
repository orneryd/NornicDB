package server

import (
	"strings"
	"testing"

	gen "github.com/orneryd/nornicdb/pkg/nornicgrpc/gen"
	"github.com/stretchr/testify/require"
)

// Every way of reranking shows what the reranker said, as it said it, also where the order of
// the search was kept; and a minimum is compared with it.
func TestRerankerScoresAreShown(t *testing.T) {
	ways := newRerankWays(t)
	const kept, applied, alike = "rrf_hybrid", "rrf_hybrid+rerank", "rerank_scores_flat"
	type list = []string
	for _, c := range []struct {
		name, label string
		scores      map[string]float64
		// db.rerank: the rows, and those left with rerankMinScore 0.6
		rows, checked list
		// the searches: the hits, those left with rerankMinScore 0.6, method and reason
		hits, checkedHits list
		method, reason    string
	}{
		{"one candidate", "One", map[string]float64{"first": .01}, list{"first"}, nil, list{"first"}, nil, applied, ""},
		{"0.50 and 0.54", "Two", map[string]float64{"first": .50, "second": .54}, list{"second", "first"}, nil, list{"first", "second"}, nil, kept, alike},
		{"0.20 and 0.90", "Two", map[string]float64{"first": .20, "second": .90}, list{"second", "first"}, list{"second"}, list{"second", "first"}, list{"second"}, applied, ""},
		{"both 0.01", "Two", map[string]float64{"first": .01, "second": .01}, list{"first", "second"}, nil, list{"first", "second"}, nil, kept, alike},
		{"both 0.99", "Two", map[string]float64{"first": .99, "second": .99}, list{"first", "second"}, list{"first", "second"}, list{"first", "second"}, list{"first", "second"}, kept, alike},
		{"0.001 and 0.045", "Two", map[string]float64{"first": .001, "second": .045}, list{"second", "first"}, nil, list{"first", "second"}, nil, kept, alike},
		{"only the second", "Two", map[string]float64{"second": .30}, list{"second", "first"}, list{"first"}, list{"second", "first"}, nil, applied, ""},
		{"no reranker", "Two", nil, list{"first", "second"}, list{"first", "second"}, list{"first", "second"}, list{"first", "second"}, kept, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			ways.t, ways.scores = t, c.scores
			ways.set(ways.reranker)
			if c.scores == nil {
				ways.set(nil)
			}
			candidates := rerankWaysCandidates
			if c.label == "One" {
				candidates = strings.SplitAfter(candidates, "}")[0]
			}
			given := map[string]float64{"first": 1, "second": .9}

			// db.rerank
			_, rows := ways.cypher("CALL db.rerank({query: 'alpha', candidates: [" + candidates + "]}) YIELD id, bi_score, cross_score, final_score, final_score_source RETURN id, bi_score, cross_score, final_score, final_score_source")
			require.Len(t, rows, len(c.rows))
			for index, id := range c.rows {
				want := []any{id, given[id], nil, given[id], "candidate"}
				if score, scored := c.scores[id]; scored {
					want = []any{id, given[id], score, score, "reranker"}
				}
				require.Equal(t, want, rows[index])
			}
			_, rows = ways.cypher("CALL db.rerank({query: 'alpha', rerankMinScore: 0.6, candidates: [" + candidates + "]}) YIELD id RETURN id")
			require.Equal(t, c.checked, firstTexts(rows))

			// The searches. hit is the ID or text of a hit with score, rrf_score and rerank_score.
			check := func(way, method, reason string, hits [][]any) {
				t.Helper()
				require.Truef(t, strings.HasSuffix(method, "+rerank") == (c.method == applied), "%s: %s", way, method)
				require.Equal(t, c.reason, reason, way)
				require.Len(t, hits, len(c.hits), way)
				for index, id := range c.hits {
					require.Contains(t, hits[index][0], id, way)
					score, fused := hits[index][1].(float64), hits[index][2].(float64)
					require.Greater(t, fused, 0.0, way)
					require.Less(t, fused, 0.05, "%s: rrf_score is the score of the fusion", way)
					verdict, scored := c.scores[id]
					if !scored {
						require.Nil(t, hits[index][3], way)
						require.InDelta(t, fused, score, 1e-6, way)
						continue
					}
					require.InDelta(t, verdict, hits[index][3], 1e-6, way)
					if c.method == applied {
						require.InDelta(t, verdict, score, 1e-6, way)
					} else {
						require.InDelta(t, fused, score, 1e-6, way)
					}
				}
			}
			request := "{query: 'alpha', limit: 5, types: ['" + c.label + "']}"
			const returned = " YIELD node, score, rrf_score, rerank_score, search_method, fallback_reason RETURN node.content, score, rrf_score, rerank_score, search_method, fallback_reason"
			for _, procedure := range []string{"db.rretrieve", "db.rretrieveGraph"} {
				_, rows = ways.cypher("CALL " + procedure + "(" + request + ")" + returned)
				require.NotEmpty(t, rows)
				check(procedure, rows[0][4].(string), rows[0][5].(string), rows)
				_, rows = ways.cypher("CALL " + procedure + "({query: 'alpha', limit: 5, rerankMinScore: 0.6, types: ['" + c.label + "']}) YIELD node RETURN node.content")
				require.Len(t, rows, len(c.checkedHits), procedure)
				_, rows = ways.cypher("CALL " + procedure + "({query: 'alpha', n: 5, mode: 'ranked', types: ['" + c.label + "']}) YIELD page RETURN page.search_method, page.fallback_reason, [r IN page.results | [r.node.content, r.score, r.rrf_score, r.rerank_score]]")
				var hits [][]any
				for _, hit := range rows[0][2].([]any) {
					hits = append(hits, hit.([]any))
				}
				check(procedure+", page", rows[0][0].(string), rows[0][1].(string), hits)
			}
			body, header := ways.http(c.label)
			var hits [][]any
			for _, hit := range body {
				value, there := hit["rerank_score"]
				require.True(t, there, "null, not left out")
				hits = append(hits, []any{hit["node"].(map[string]any)["id"], hit["score"], hit["rrf_score"], value})
			}
			check("HTTP", header.Get("X-NornicDB-Search-Method"), header.Get("X-NornicDB-Search-Fallback-Reason"), hits)
			answer, err := gen.NewNornicSearchClient(ways.connection).SearchText(t.Context(), &gen.SearchTextRequest{Query: "alpha", Limit: 5, Labels: []string{c.label}})
			require.NoError(t, err)
			hits = nil
			for _, hit := range answer.Hits {
				var verdict any
				if hit.RerankScore != nil {
					verdict = hit.GetRerankScore()
				}
				hits = append(hits, []any{hit.NodeId, float64(hit.Score), float64(hit.RrfScore), verdict})
			}
			check("gRPC", answer.SearchMethod, answer.FallbackReason, hits)
		})
	}
}

func firstTexts(rows [][]any) (texts []string) {
	for _, row := range rows {
		texts = append(texts, row[0].(string))
	}
	return texts
}
