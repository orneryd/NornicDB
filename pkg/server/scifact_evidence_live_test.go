package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/multidb"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const sciSeedCount = 24
const sciEvidenceCount = 12
const sciByteBudget = 4096

type sciHTTP struct {
	t               *testing.T
	endpoint, token string
	client          *http.Client
}

func (h sciHTTP) run(database, query string, p map[string]any) [][]any {
	h.t.Helper()
	body, err := json.Marshal(map[string]any{"statements": []any{map[string]any{"statement": query, "parameters": p}}})
	require.NoError(h.t, err)
	req, err := http.NewRequestWithContext(h.t.Context(), "POST", h.endpoint+"/db/"+database+"/tx/commit", bytes.NewReader(body))
	require.NoError(h.t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+h.token)
	res, err := h.client.Do(req)
	require.NoError(h.t, err)
	defer res.Body.Close()
	require.Equal(h.t, http.StatusOK, res.StatusCode)
	var result TransactionResponse
	require.NoError(h.t, json.NewDecoder(res.Body).Decode(&result))
	require.Empty(h.t, result.Errors, query)
	require.Len(h.t, result.Results, 1)
	rows := make([][]any, 0, len(result.Results[0].Data))
	for _, r := range result.Results[0].Data {
		rows = append(rows, r.Row)
	}
	return rows
}

const sciAbstractQuery = `CALL db.retrieve($request) YIELD node, search_method
RETURN node.paper_key, search_method, node.text`
const sciSentenceQuery = `CALL db.retrieve($request) YIELD node, search_method
RETURN node.sentence_key, node.paper_key, search_method, node.text`
const sciSiblingQuery = `UNWIND $papers AS key
MATCH (p:Paper {key:key})-[:HAS_SENTENCE]->(s:EvidenceSentence)
RETURN s.sentence_key, p.key, s.text`
const sciFindingQuery = `UNWIND $papers AS key
MATCH (p:Paper {key:key})-[:HAS_FINDING]->(f:Finding)-[:EVIDENCED_BY]->(s:EvidenceSentence)
RETURN s.sentence_key, p.key, f.time_keys, f.result_cue, s.text`

type sciRetrievalRun struct {
	Claim         string              `json:"claim"`
	AbstractSeeds []string            `json:"abstract_seeds"`
	SentenceSeeds []string            `json:"sentence_seeds"`
	Arms          map[string][]string `json:"arms"`
	Work          map[string]int      `json:"candidates"`
	Millis        map[string]float64  `json:"query_ms"`
}

func TestSciFactEvidenceLive(t *testing.T) {
	root := os.Getenv("NORNIC_SCIFACT_EVIDENCE")
	if root == "" {
		t.Skip("requires frozen source and embedding files")
	}
	smoke := os.Getenv("NORNIC_SCIFACT_SMOKE") == "1"
	queries, retrieve := sciLiveReader(t, root, smoke)
	suffix := "reads.jsonl"
	if smoke {
		suffix = "smoke-reads.jsonl"
		queries = queries[:5]
	}
	f, err := os.Create(filepath.Join(root, suffix))
	require.NoError(t, err)
	defer f.Close()
	writer := json.NewEncoder(f)
	for i, q := range queries {
		if i%30 == 0 {
			t.Logf("Processing claim %d/%d", i+1, len(queries))
		}
		require.NoError(t, writer.Encode(retrieve(i, q)))
	}
}

func sciLiveReader(t *testing.T, root string, smoke bool) ([]sciEvidenceDoc, func(int, sciEvidenceDoc) sciRetrievalRun) {
	t.Setenv("NORNICDB_VECTOR_CPU_BRUTE_MAX_N", "0")
	t.Setenv("NORNICDB_KMEANS_CLUSTERING_ENABLED", "false")
	t.Setenv("NORNICDB_VECTOR_IVF_HNSW_ENABLED", "false")
	t.Setenv("NORNICDB_GPU_BACKEND", "cpu")
	t.Setenv("NORNICDB_HNSW_BUILD_GPU_ENABLED", "false")
	t.Setenv("NORNICDB_VECTOR_ANN_QUALITY", "fast")

	docs := sciReadJSONL[sciEvidenceDoc](t, filepath.Join(root, "..", "corpus.vectors"))
	sentences := sciReadJSONL[sciEvidenceSentence](t, filepath.Join(root, "sentences.jsonl"))
	vectorPath := filepath.Join(root, "sentence_vectors.f32")
	if smoke {
		vectorPath = filepath.Join(root, "smoke_vectors.f32")
	}
	vectors := sciLoadVectors(t, vectorPath)
	queries := sciReadJSONL[sciEvidenceDoc](t, filepath.Join(root, "..", "queries.vectors"))
	require.Len(t, docs, 5183)
	require.Len(t, sentences, 45952)
	require.Len(t, queries, 300)

	server, auth := setupTestServerWithConfig(t, func(config *Config) { config.Address = "127.0.0.1" })
	abstractDB := server.dbManager.DefaultDatabaseName()
	const evidenceDB = "sentence_evidence"
	require.NoError(t, server.dbManager.CreateDatabase(t.Context(), multidb.DatabaseCreateRequest{Name: evidenceDB}))
	evidenceStore, err := server.dbManager.GetStorage(evidenceDB)
	require.NoError(t, err)
	abstractStore, err := server.dbManager.GetStorage(abstractDB)
	require.NoError(t, err)

	titles := make(map[string]string, len(docs))
	abstractText := make(map[string]string, len(docs))
	for _, doc := range docs {
		titles[doc.ID] = doc.Title
		abstractText[doc.ID] = doc.Text
	}
	eligible := make(map[string]bool, len(docs))
	for _, s := range sentences {
		if s.Vector < len(vectors) {
			eligible[s.Paper] = true
		} else {
			require.True(t, smoke)
		}
	}
	var abstractNodes, evidenceNodes []*storage.Node
	var edges []*storage.Edge
	for _, doc := range docs {
		if !eligible[doc.ID] {
			continue
		}
		id := storage.NodeID("paper-" + doc.ID)
		abstractNodes = append(abstractNodes, &storage.Node{ID: id, Labels: []string{"Abstract"}, Properties: map[string]any{"paper_key": doc.ID, "title": doc.Title, "text": doc.Text}, ChunkEmbeddings: [][]float32{doc.Embedding}})
		evidenceNodes = append(evidenceNodes, &storage.Node{ID: id, Labels: []string{"Paper"}, Properties: map[string]any{"key": doc.ID}})
	}
	require.NoError(t, abstractStore.BulkCreateNodes(t.Context(), abstractNodes))

	byKey := make(map[string]sciEvidenceSentence, len(sentences))
	for _, s := range sentences {
		if s.Vector >= len(vectors) {
			continue
		}
		key := s.key()
		byKey[key] = s
		sentenceID := storage.NodeID("sentence-" + key)
		paperID := storage.NodeID("paper-" + s.Paper)
		evidenceNodes = append(evidenceNodes, &storage.Node{ID: sentenceID, Labels: []string{"EvidenceSentence"},
			Properties:      map[string]any{"sentence_key": key, "paper_key": s.Paper, "title": titles[s.Paper], "text": s.Text},
			ChunkEmbeddings: [][]float32{vectors[s.Vector]}})
		// Keep the lexical title input the same as the title-prefixed embedding.
		edges = append(edges, &storage.Edge{ID: storage.EdgeID("sentence-" + key), StartNode: paperID, EndNode: sentenceID, Type: "HAS_SENTENCE"})
		if times, result := sciTimeKeys(s.Text), sciResult.MatchString(s.Text); result || len(times) > 0 {
			findingID := storage.NodeID("finding-" + key)
			evidenceNodes = append(evidenceNodes, &storage.Node{ID: findingID, Labels: []string{"Finding"}, Properties: map[string]any{
				"time_keys": times, "result_cue": result, "negation_cue": sciNegation.MatchString(s.Text),
			}})
			edges = append(edges,
				&storage.Edge{ID: storage.EdgeID("finding-" + key), StartNode: paperID, EndNode: findingID, Type: "HAS_FINDING"},
				&storage.Edge{ID: storage.EdgeID("evidence-" + key), StartNode: findingID, EndNode: sentenceID, Type: "EVIDENCED_BY"})
		}
	}
	t.Logf("Loading %d abstracts, %d evidence sentences, %d findings and %d edges", len(abstractNodes), len(byKey), len(evidenceNodes)-len(byKey)-len(abstractNodes), len(edges))
	for start := 0; start < len(evidenceNodes); start += 512 {
		require.NoError(t, evidenceStore.BulkCreateNodes(t.Context(), evidenceNodes[start:min(start+512, len(evidenceNodes))]))
	}
	for start := 0; start < len(edges); start += 512 {
		require.NoError(t, evidenceStore.BulkCreateEdges(t.Context(), edges[start:min(start+512, len(edges))]))
	}
	require.NoError(t, server.db.BuildSearchIndexes(t.Context()))
	svc, err := server.db.GetOrCreateSearchService(evidenceDB, evidenceStore)
	require.NoError(t, err)
	require.NoError(t, svc.EnsureWarm(t.Context()))
	require.NoError(t, svc.BuildIndexes(t.Context()))
	require.NoError(t, server.Start())
	client := &http.Client{Timeout: 90 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	h := sciHTTP{t: t, endpoint: "http://" + server.Addr(), token: getAuthToken(t, auth, "admin"), client: client}
	h.run(evidenceDB, "CREATE INDEX sci_paper_key IF NOT EXISTS FOR (p:Paper) ON (p.key)", nil)
	t.Logf("Live HTTP server %s", server.Addr())
	return queries, func(i int, q sciEvidenceDoc) sciRetrievalRun {
		request := func(label string) map[string]any {
			return map[string]any{"request": map[string]any{"query": q.Text, "embedding": q.Embedding, "limit": sciSeedCount,
				"types": []string{label}, "min_rrf_score": 0, "fallbackEnabled": false}}
		}
		measure := func(start time.Time) float64 { return float64(time.Since(start)) / float64(time.Millisecond) }
		start := time.Now()
		abstracts := h.run(abstractDB, sciAbstractQuery, request("Abstract"))
		abstractMS := measure(start)
		start = time.Now()
		seedRows := h.run(evidenceDB, sciSentenceQuery, request("EvidenceSentence"))
		sentenceMS := measure(start)
		require.NotEmpty(t, abstracts)
		require.NotEmpty(t, seedRows)
		var attrPapers, sentPapers, seeds []string
		seen := make(map[string]bool)
		for _, row := range abstracts {
			require.Equal(t, "rrf_hybrid", row[1])
			attrPapers = append(attrPapers, row[0].(string))
			require.Equal(t, abstractText[row[0].(string)], row[2])
		}
		for _, row := range seedRows {
			require.Equal(t, "rrf_hybrid", row[2])
			key, paper := row[0].(string), row[1].(string)
			seeds = append(seeds, key)
			require.Equal(t, byKey[key].Text, row[3])
			if !seen[paper] {
				sentPapers = append(sentPapers, paper)
				seen[paper] = true
			}
		}
		times := make(map[string]bool)
		for _, key := range sciTimeKeys(q.Text) {
			times[key] = true
		}
		qvec := vector.Normalize(q.Embedding)
		rank := func(rows [][]any, papers []string, structured bool) []string {
			ranks := make(map[string]int, len(papers))
			for i, p := range papers {
				ranks[p] = i
			}
			type score struct {
				key   string
				value float64
			}
			results := make([]score, 0, len(rows))
			for _, row := range rows {
				key, paper := row[0].(string), row[1].(string)
				s, ok := byKey[key]
				require.True(t, ok, key)
				require.Equal(t, s.Text, row[len(row)-1])
				value := vector.DotProduct(qvec, vectors[s.Vector]) + 0.03/float64(1+ranks[paper])
				if structured {
					if cue, ok := row[3].(bool); ok && cue {
						value += 0.01
					}
					if qualifiers, ok := row[2].([]any); ok {
						for _, key := range qualifiers {
							if times[key.(string)] {
								value += 0.04
								break
							}
						}
					}
				}
				results = append(results, score{key, value})
			}
			sort.Slice(results, func(i, j int) bool {
				if results[i].value == results[j].value {
					return results[i].key < results[j].key
				}
				return results[i].value > results[j].value
			})
			out := make([]string, len(results))
			for i, row := range results {
				out[i] = row.key
			}
			return out
		}
		pack := func(lists ...[]string) []string {
			out := make([]string, 0, sciEvidenceCount)
			used := make(map[string]bool)
			left := sciByteBudget
			for _, list := range lists {
				for _, key := range list {
					if used[key] {
						continue
					}
					s, ok := byKey[key]
					require.True(t, ok, key)
					if len(s.Text) > left {
						continue
					}
					out = append(out, key)
					left -= len(s.Text)
					used[key] = true
					if len(out) == sciEvidenceCount {
						return out
					}
				}
			}
			return out
		}
		start = time.Now()
		a := h.run(evidenceDB, sciSiblingQuery, map[string]any{"papers": attrPapers})
		abstractResult := pack(rank(a, attrPapers, false))
		abstractMS += measure(start)
		if i == 0 {
			require.NotEmpty(t, a, "abstract-to-sentence graph traversal")
		}
		protected := seeds[:min(4, len(seeds))]
		start = time.Now()
		c := h.run(evidenceDB, sciSiblingQuery, map[string]any{"papers": sentPapers})
		controlResult := pack(protected, rank(c, sentPapers, false), seeds)
		controlMS := sentenceMS + measure(start)
		start = time.Now()
		g := h.run(evidenceDB, sciFindingQuery, map[string]any{"papers": sentPapers})
		guidedResult := pack(protected, rank(g, sentPapers, true), seeds)
		guidedMS := sentenceMS + measure(start)
		if i == 0 {
			require.NotEmpty(t, g, "finding graph traversal")
		}
		return sciRetrievalRun{
			Claim: q.ID, AbstractSeeds: attrPapers, SentenceSeeds: seeds,
			Arms:   map[string][]string{"abstract": abstractResult, "sentence": pack(seeds), "guided": guidedResult, "sibling_control": controlResult},
			Work:   map[string]int{"abstract": len(a), "sentence": len(seeds), "guided": len(g), "sibling_control": len(c)},
			Millis: map[string]float64{"abstract": abstractMS, "sentence": sentenceMS, "guided": guidedMS, "sibling_control": controlMS},
		}
	}
}

func TestSciFactTimeFields(t *testing.T) {
	require.Equal(t, []string{"follow_up:364:day"}, sciTimeKeys("No difference at 52 weeks."))
	require.Equal(t, []string{"follow_up:364:day"}, sciTimeKeys("No difference at 364 days."))
	require.Equal(t, []string{"age:14:year"}, sciTimeKeys("By the age of 14 years."))
	require.Equal(t, []string{"offset:3:hour", "order:before"}, sciTimeKeys("Not diagnostic 3 hours before injury."))
	require.Empty(t, sciTimeKeys("1/2000 in UK."))
	require.Equal(t, "paper:2", (sciEvidenceSentence{Paper: "paper", Index: 2}).key())
	require.Equal(t, 24, sciSeedCount)
}
