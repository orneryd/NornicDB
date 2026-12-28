package server

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/stretchr/testify/require"
)

// These requests cross an actual localhost HTTP connection and the authenticated
// router. No recorder, direct executor call, or automatic conflict retry is used.
func TestF4CurrentHTTPWire(t *testing.T) {
	const held = "MERGE (t:Doc {id:'key-b'}) SET t.taken=t.taken+1"
	for _, tc := range []struct {
		name, seed, peer, action string
		fresh                    float64
		harmless, direct         bool
	}{
		{"range", "CREATE (:Counted {score:0})", "MATCH(n:Counted) SET n.score=5", "MATCH(n:Counted) WHERE n.score>2 WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.copy=total", 1, false, false},
		{"filtered", "", "CREATE (:Counted {score:5})", "MATCH(n:Counted) WHERE n.score>10 WITH count(n) AS total MATCH(m:Doc{id:'m'}) SET m.copy=total", 0, true, false},
		{"prelock_count", "", "CREATE (:Counted {score:5})", "MATCH(n:Counted) WITH count(n) AS total " + held + " WITH total MATCH(m:Doc{id:'m'}) SET m.copy=total", 1, false, false},
		{"direct_noop_commit", "CREATE (:Counted {score:15})", "MATCH(n:Counted) SET n.score=16", "MATCH(n:Counted) WITH n.score AS score " + held + " WITH score MATCH(m:Doc{id:'m'}) SET m.copy=score-score", 0, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
			t.Cleanup(cancel)
			server, authenticator := setupTestServer(t)
			host := httptest.NewServer(server.buildRouter())
			t.Cleanup(host.Close)
			client := host.Client()
			client.Timeout = 10 * time.Second
			client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
			token := "Bearer " + getAuthToken(t, authenticator, "admin")
			root := host.URL + "/db/" + server.dbManager.DefaultDatabaseName() + "/tx"
			// Even returned commit locations must remain on this task's local listener.
			local := func(target string) string {
				parsed, err := url.Parse(target)
				require.NoError(t, err)
				origin, err := url.Parse(host.URL)
				require.NoError(t, err)
				require.Equal(t, origin.Scheme, parsed.Scheme)
				require.Equal(t, origin.Host, parsed.Host)
				return target
			}
			request := func(requestCtx context.Context, method, target, query string) (TransactionResponse, int, error) {
				statements := make([]map[string]any, 0, 1)
				if query != "" {
					statements = append(statements, map[string]any{"statement": query})
				}
				body, err := json.Marshal(map[string]any{"statements": statements})
				if err != nil {
					return TransactionResponse{}, 0, err
				}
				req, err := http.NewRequestWithContext(requestCtx, method, target, bytes.NewReader(body))
				if err != nil {
					return TransactionResponse{}, 0, err
				}
				req.Header.Set("Authorization", token)
				req.Header.Set("Content-Type", "application/json")
				response, err := client.Do(req)
				if err != nil {
					return TransactionResponse{}, 0, err
				}
				defer response.Body.Close()
				var payload TransactionResponse
				err = json.NewDecoder(io.LimitReader(response.Body, 1<<20)).Decode(&payload)
				return payload, response.StatusCode, err
			}
			post := func(target, query string) TransactionResponse {
				response, status, err := request(ctx, http.MethodPost, local(target), query)
				require.NoError(t, err)
				require.True(t, status == http.StatusOK || status == http.StatusCreated, "status=%d response=%+v", status, response)
				return response
			}
			run := func(target, query string) TransactionResponse {
				response := post(target, query)
				require.Empty(t, response.Errors, query)
				return response
			}
			begin := func() string {
				response := run(root, "")
				commit := local(response.Commit)
				require.NotEmpty(t, commit)
				endpoint := strings.TrimSuffix(commit, "/commit")
				t.Cleanup(func() {
					cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					// Already committed/retired transactions may return not-found. Cleanup
					// never retries a write or changes the expected test outcome.
					_, _, _ = request(cleanup, http.MethodDelete, endpoint, "")
				})
				return commit
			}
			schema := begin()
			run(strings.TrimSuffix(schema, "/commit"), "CREATE CONSTRAINT doc_id FOR(n:Doc) REQUIRE n.id IS UNIQUE")
			run(schema, "")
			setup := begin()
			for _, query := range []string{"CREATE (:Doc{id:'n',x:0}),(:Doc{id:'m',copy:-1}),(:Doc{id:'key-b',taken:0})", tc.seed} {
				if query != "" {
					run(strings.TrimSuffix(setup, "/commit"), query)
				}
			}
			run(setup, "")
			writer := begin()
			writerEndpoint := strings.TrimSuffix(writer, "/commit")
			pinned := run(writerEndpoint, "MATCH(n:Doc{id:'n'}) RETURN n.x")
			require.Len(t, pinned.Results, 1)
			require.Len(t, pinned.Results[0].Data, 1)
			require.Equal(t, []any{float64(0)}, pinned.Results[0].Data[0].Row)
			peer := begin()
			run(strings.TrimSuffix(peer, "/commit"), held)
			if !tc.direct {
				run(strings.TrimSuffix(peer, "/commit"), tc.peer)
			}
			run(peer, "")
			freshQuery := "MATCH(n:Counted) RETURN count(n)"
			expectedFresh := float64(1)
			if tc.name == "range" {
				freshQuery = "MATCH(n:Counted) WHERE n.score>2 RETURN count(n)"
			}
			if tc.name == "filtered" {
				freshQuery = "MATCH(n:Counted) WHERE n.score>10 RETURN count(n)"
				expectedFresh = 0
			}
			if tc.direct {
				freshQuery = "MATCH(n:Counted) RETURN n.score"
				expectedFresh = 15
			}
			fresh := run(root+"/commit", freshQuery)
			require.Len(t, fresh.Results, 1)
			require.Len(t, fresh.Results[0].Data, 1)
			require.Equal(t, []any{expectedFresh}, fresh.Results[0].Data[0].Row)
			if tc.name == "range" || tc.name == "filtered" {
				run(writerEndpoint, held)
			}
			t.Logf("F4_WIRE_SCENARIO case=%s", tc.name)
			action := post(writerEndpoint, tc.action)
			if tc.direct {
				require.Empty(t, action.Errors, "establish successful action before changing its native source")
				laterPeer := begin()
				run(strings.TrimSuffix(laterPeer, "/commit"), tc.peer) // Never reacquire the writer's key-b.
				run(laterPeer, "")
				changed := run(root+"/commit", "MATCH(n:Counted) RETURN n.score")
				require.Len(t, changed.Results, 1)
				require.Len(t, changed.Results[0].Data, 1)
				require.Equal(t, []any{float64(16)}, changed.Results[0].Data[0].Row)
			}
			// The real endpoint may retire a failed statement's transaction. Still send
			// COMMIT and require refusal rather than assuming the error rolled it back.
			committed, commitStatus, err := request(ctx, http.MethodPost, writer, "")
			require.NoError(t, err)
			observer := run(root+"/commit", "MATCH(m:Doc{id:'m'}),(t:Doc{id:'key-b'}) RETURN m.copy,t.taken")
			require.Len(t, observer.Results, 1)
			require.Len(t, observer.Results[0].Data, 1)
			stored := observer.Results[0].Data[0].Row
			t.Logf("F4_WIRE_OUTCOME case=%s action=%+v commitStatus=%d commit=%+v durable=%v", tc.name, action.Errors, commitStatus, committed.Errors, stored)
			conflict := func(response TransactionResponse) {
				require.Len(t, response.Errors, 1)
				require.Equal(t, nornicerrors.TransientOutdated, response.Errors[0].Code)
			}
			if tc.direct {
				require.Empty(t, action.Errors, "native direct/no-op guard must remain COMMIT-timed")
				require.Equal(t, http.StatusOK, commitStatus)
				conflict(committed)
				require.Equal(t, []any{float64(-1), float64(1)}, stored)
				return
			}
			if tc.harmless {
				require.Empty(t, action.Errors)
				require.Equal(t, http.StatusOK, commitStatus)
				require.Empty(t, committed.Errors)
				require.Equal(t, []any{float64(0), float64(2)}, stored)
				return
			}
			if len(action.Errors) != 0 {
				conflict(action)
				require.Len(t, committed.Errors, 1, "ignored statement failure must not commit")
				require.Equal(t, "Neo.ClientError.Transaction.TransactionNotFound", committed.Errors[0].Code)
				require.Equal(t, http.StatusNotFound, commitStatus)
				require.Equal(t, []any{float64(-1), float64(1)}, stored)
			} else if len(committed.Errors) != 0 {
				require.Equal(t, http.StatusOK, commitStatus)
				conflict(committed)
				require.Equal(t, []any{float64(-1), float64(1)}, stored)
			} else {
				require.Equal(t, http.StatusOK, commitStatus)
				require.Equal(t, []any{tc.fresh, float64(2)}, stored, "successful HTTP commit must not publish stale count")
			}
		})
	}
}
