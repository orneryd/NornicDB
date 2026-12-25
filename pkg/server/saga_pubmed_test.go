//go:build scifact

package server

import (
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// PubMedQA supplies the abstract. Bind each question to its source PMID
// before authentication, and release the packet only on the token hook.
func pubmedReader(t *testing.T, root string, p *scienceProvider) ([]sciEvidenceDoc, func(int, sciEvidenceDoc) sciRetrievalRun) {
	records := sciReadJSONL[struct {
		ID    int
		Claim string
	}](t, root+"/claims.jsonl")
	var queries []sciEvidenceDoc
	bound := map[string]string{}
	for _, r := range records {
		id := strconv.Itoa(r.ID)
		require.NotEmpty(t, r.Claim)
		require.Empty(t, bound[r.Claim])
		bound[r.Claim] = id
		queries = append(queries, sciEvidenceDoc{ID: id, Text: r.Claim})
	}
	server, auth := setupTestServerWithConfig(t, func(c *Config) { c.Address = "127.0.0.1" })
	db := server.dbManager.DefaultDatabaseName()
	store, e := server.dbManager.GetStorage(db)
	require.NoError(t, e)
	packets := map[string][]string{}
	for _, s := range sciReadJSONL[sciEvidenceSentence](t, root+"/sentences.jsonl") {
		require.Equal(t, len(packets[s.Paper]), s.Index)
		packets[s.Paper] = append(packets[s.Paper], s.Text)
	}
	var nodes []*storage.Node
	for _, q := range queries {
		packet := packets[q.ID]
		require.True(t, len(packet) >= 3 && len(packet) <= 12)
		require.LessOrEqual(t, len(strings.Join(packet, "\n")), 4096)
		for j, s := range packet {
			key := q.ID + ":" + strconv.Itoa(j)
			nodes = append(nodes, &storage.Node{ID: storage.NodeID("pubmed-" + key), Labels: []string{"PubMedSentence"}, Properties: map[string]any{"pmid": q.ID, "source_key": key, "body": s}})
		}
	}
	for start := 0; start < len(nodes); start += 512 {
		require.NoError(t, store.BulkCreateNodes(t.Context(), nodes[start:min(start+512, len(nodes))]))
	}
	require.NoError(t, server.Start())
	client := &http.Client{Timeout: 30 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	h := sciHTTP{t: t, endpoint: "http://" + server.Addr(), token: getAuthToken(t, auth, "admin"), client: client}
	h.run(db, "CREATE INDEX pubmed_pmid IF NOT EXISTS FOR (s:PubMedSentence) ON (s.pmid)", nil)
	return queries, func(_ int, q sciEvidenceDoc) sciRetrievalRun {
		require.Equal(t, q.ID, bound[q.Text])
		rows := h.run(db, `MATCH (s:PubMedSentence {pmid:$pmid}) RETURN s.source_key,s.body LIMIT 12`, map[string]any{"pmid": q.ID})
		require.Len(t, rows, len(packets[q.ID]))
		got := map[string]string{}
		for _, row := range rows {
			require.Len(t, row, 2)
			got[row[0].(string)] = row[1].(string)
		}
		var keys []string
		p.sentences = make(map[string]string, len(rows))
		for j, s := range packets[q.ID] {
			key := q.ID + ":" + strconv.Itoa(j)
			require.Equal(t, s, got[key])
			keys = append(keys, key)
			p.sentences[key] = got[key]
		}
		return sciRetrievalRun{Claim: q.ID, Arms: map[string][]string{"guided": keys}}
	}
}
