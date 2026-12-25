// N152-1062 case 1 public HTTP regressions.
//
// An explicit HTTP transaction holds an entity's write lock with a direct
// counter update (MATCH x SET x.n = x.n + 1) through /db/nornic/tx and
// /db/nornic/tx/{id}. A single auto-commit statement posts to
// /db/nornic/tx/commit: it reads the counter into an alias before taking the
// same entity's write lock (MATCH x WITH x, x.n AS v SET x.n = v + 1). The
// holder commits only after the storage layer's entity lock-wait hook reports
// the wait. The waiting auto-commit statement must not report success with the
// stale value n=1: it must either return the retryable conflict
// (Neo.TransientError.Transaction.Outdated) via the HTTP errors array or, if
// execution refreshes the alias, leave the committed counter at 2.
//
// Both sessions share the server's database. Every request goes through the
// server's public HTTP router, and the storage lock-wait hook - not timing -
// orders the two sessions.
package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	fixtureowner "github.com/orneryd/nornicdb/internal/testfixture"
	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

const n152HTTPCounterWaitLimit = 15 * time.Second

// n152HTTPCounterForm is one entity shape and aliasing form the auto-commit
// waiter uses to derive the next value from its snapshot read.
type n152HTTPCounterForm struct {
	name   string
	seed   string
	hold   string
	waiter string
	read   string
}

// n152HTTPCounterForms covers the node and relationship targets with the
// direct alias and the representative aliasing forms (coalesce, properties,
// collect+UNWIND, sum, FOREACH).
func n152HTTPCounterForms() []n152HTTPCounterForm {
	shapes := []struct {
		name   string
		seed   string
		match  string
		hold   string
		read   string
		target string
	}{
		{
			name:   "node",
			seed:   "CREATE (:N1521062Counter {id: $k, n: 0})",
			match:  "MATCH (x:N1521062Counter {id: $k})",
			hold:   "MATCH (x:N1521062Counter {id: $k}) SET x.n = x.n + 1",
			read:   "MATCH (x:N1521062Counter {id: $k}) RETURN x.n",
			target: "x",
		},
		{
			name:   "relationship",
			seed:   "CREATE (:N1521062Source {id: $k})-[:N1521062COUNT {n: 0}]->(:N1521062Target)",
			match:  "MATCH (:N1521062Source {id: $k})-[r:N1521062COUNT]->()",
			hold:   "MATCH (:N1521062Source {id: $k})-[r:N1521062COUNT]->() SET r.n = r.n + 1",
			read:   "MATCH (:N1521062Source {id: $k})-[r:N1521062COUNT]->() RETURN r.n",
			target: "r",
		},
	}
	aliases := []struct {
		name     string
		template string
	}{
		{name: "base", template: "%s WITH %s, %s.n AS v SET %s.n = v + 1"},
		{name: "coalesce", template: "%s WITH %s, coalesce(%s.n, 0) AS v SET %s.n = v + 1"},
		{name: "properties", template: "%s WITH %s, properties(%s).n AS v SET %s.n = v + 1"},
		{name: "collect-unwind", template: "%s WITH %s, collect(%s.n) AS vs UNWIND vs AS v SET %s.n = v + 1"},
		{name: "sum", template: "%s WITH %s, sum(%s.n) AS v SET %s.n = v + 1"},
		{name: "foreach", template: "%s WITH %s, %s.n AS v FOREACH (_ IN [1] | SET %s.n = v + 1)"},
	}
	forms := make([]n152HTTPCounterForm, 0, len(shapes)*len(aliases))
	for _, shape := range shapes {
		for _, alias := range aliases {
			forms = append(forms, n152HTTPCounterForm{
				name:   shape.name + "/" + alias.name,
				seed:   shape.seed,
				hold:   shape.hold,
				waiter: fmt.Sprintf(alias.template, shape.match, shape.target, shape.target, shape.target),
				read:   shape.read,
			})
		}
	}
	return forms
}

// n152HTTPOutcome is one HTTP request's public result: the status code, the
// decoded Neo4j-shaped response, and the raw body for diagnostics. A
// client-side marshal/transport/decode problem is kept in err so it is
// reported rather than mistaken for a server response.
type n152HTTPOutcome struct {
	status  int
	payload TransactionResponse
	raw     string
	err     error
}

func n152HTTPPost(ctx context.Context, router http.Handler, token, endpoint string, body map[string]any) n152HTTPOutcome {
	encoded, err := json.Marshal(body)
	if err != nil {
		return n152HTTPOutcome{err: fmt.Errorf("marshal request: %w", err)}
	}
	request := httptest.NewRequest(http.MethodPost, endpoint, bytes.NewReader(encoded)).WithContext(ctx)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", token)
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return n152HTTPDecodeOutcome(recorder)
}

func n152HTTPDelete(ctx context.Context, router http.Handler, token, endpoint string) n152HTTPOutcome {
	request := httptest.NewRequest(http.MethodDelete, endpoint, nil).WithContext(ctx)
	request.Header.Set("Authorization", token)
	recorder := httptest.NewRecorder()
	router.ServeHTTP(recorder, request)
	return n152HTTPDecodeOutcome(recorder)
}

func n152HTTPDecodeOutcome(recorder *httptest.ResponseRecorder) n152HTTPOutcome {
	outcome := n152HTTPOutcome{status: recorder.Code, raw: recorder.Body.String()}
	if err := json.Unmarshal(recorder.Body.Bytes(), &outcome.payload); err != nil {
		outcome.err = fmt.Errorf("decode response (status %d): %w (body: %s)", recorder.Code, err, outcome.raw)
	}
	return outcome
}

// n152HTTPStatement posts one statement to endpoint with ctx.
func n152HTTPStatement(ctx context.Context, router http.Handler, token, endpoint, query string, params map[string]any) n152HTTPOutcome {
	return n152HTTPPost(ctx, router, token, endpoint, map[string]any{
		"statements": []any{map[string]any{
			"statement":  query,
			"parameters": params,
		}},
	})
}

// n152HTTPEmptyTransactionBody is the empty statement batch an explicit
// transaction open or commit request carries.
func n152HTTPEmptyTransactionBody() map[string]any {
	return map[string]any{"statements": []any{}}
}

// n152HTTPCounterRow runs a one-row read on the auto-commit endpoint and
// returns its row.
func n152HTTPCounterRow(t *testing.T, router http.Handler, token, query string, params map[string]any, what string) []any {
	t.Helper()
	outcome := n152HTTPStatement(t.Context(), router, token, "/db/nornic/tx/commit", query, params)
	require.NoError(t, outcome.err, "%s: read response", what)
	require.Equal(t, http.StatusOK, outcome.status, "%s: read status (body: %s)", what, outcome.raw)
	require.Empty(t, outcome.payload.Errors, "%s: read errors", what)
	require.Len(t, outcome.payload.Results, 1, "%s: read results", what)
	require.Len(t, outcome.payload.Results[0].Data, 1, "%s: read rows", what)
	return outcome.payload.Results[0].Data[0].Row
}

func n152AwaitHTTPCounter(t *testing.T, done <-chan n152HTTPOutcome, abort func(), what string) n152HTTPOutcome {
	t.Helper()
	select {
	case outcome := <-done:
		return outcome
	case <-time.After(n152HTTPCounterWaitLimit):
		abort()
		select {
		case outcome := <-done:
			return outcome
		case <-time.After(n152HTTPCounterWaitLimit):
		}
		t.Fatalf("%s: the auto-commit request did not end after it was aborted", what)
		return n152HTTPOutcome{}
	}
}

// n152RunHTTPCounterCase drives one counter-wait schedule over HTTP: seed n=0,
// open the holder's explicit transaction and take the entity's write lock with
// the direct counter update, start the single-statement auto-commit waiter on
// /db/nornic/tx/commit, wait for the storage lock-wait hook, commit the holder
// through /tx/{id}/commit, then require the waiter's public response and the
// committed counter to be either the retryable conflict (preserving the
// holder's 1) or a refreshed 2 - never a successful 1.
func n152RunHTTPCounterCase(t *testing.T, router http.Handler, token string, waits <-chan struct{}, form n152HTTPCounterForm, writeBehind bool) {
	t.Helper()
	params := map[string]any{"k": form.name}

	seed := n152HTTPStatement(t.Context(), router, token, "/db/nornic/tx/commit", form.seed, params)
	require.NoError(t, seed.err, "%s: seed response", form.name)
	require.Empty(t, seed.payload.Errors, "%s: seed errors", form.name)
	require.Contains(t, []int{http.StatusOK, http.StatusAccepted}, seed.status,
		"%s: seed write status (body: %s)", form.name, seed.raw)
	require.Equal(t, []any{float64(0)},
		n152HTTPCounterRow(t, router, token, form.read, params, form.name+": seeded counter is n=0"))

	opened := n152HTTPPost(t.Context(), router, token, "/db/nornic/tx", n152HTTPEmptyTransactionBody())
	require.NoError(t, opened.err, "%s: open explicit transaction", form.name)
	require.Empty(t, opened.payload.Errors, "%s: open explicit transaction errors", form.name)
	require.Equal(t, http.StatusCreated, opened.status, "%s: open transaction status (body: %s)", form.name, opened.raw)
	require.NotEmpty(t, opened.payload.Commit, "%s: open transaction commit URL", form.name)
	holderEndpoint := strings.TrimSuffix(opened.payload.Commit, "/commit")

	hold := n152HTTPStatement(t.Context(), router, token, holderEndpoint, form.hold, params)
	require.NoError(t, hold.err, "%s: holder statement response", form.name)
	require.Empty(t, hold.payload.Errors, "%s: holder statement errors", form.name)
	require.Equal(t, http.StatusOK, hold.status, "%s: holder statement status (body: %s)", form.name, hold.raw)
	require.Equal(t, []any{float64(0)},
		n152HTTPCounterRow(t, router, token, form.read, params, form.name+": holder's direct increment is uncommitted"))

	waiterCtx, cancelWaiter := context.WithCancel(context.Background())
	done := make(chan n152HTTPOutcome, 1)
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		done <- n152HTTPStatement(waiterCtx, router, token, "/db/nornic/tx/commit", form.waiter, params)
	}()

	holderEnded := false
	var rollbackOnce sync.Once
	rollbackHolder := func() {
		rollbackOnce.Do(func() {
			if holderEnded {
				return
			}
			rollbackCtx, rollbackCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer rollbackCancel()
			_ = n152HTTPDelete(rollbackCtx, router, token, holderEndpoint)
		})
	}
	abort := func() {
		cancelWaiter()
		rollbackHolder()
	}
	// A failed assertion must not strand the waiting request or its
	// goroutine: aborting cancels the request and releases the holder, and
	// cleanup waits for the goroutine before the subtest returns.
	t.Cleanup(func() {
		abort()
		select {
		case <-finished:
		case <-time.After(n152HTTPCounterWaitLimit):
			t.Errorf("%s: the auto-commit waiter goroutine did not end after its request was aborted", form.name)
		}
	})
	fixtureowner.WaitForBarrier(t, waits, n152HTTPCounterWaitLimit, abort,
		form.name+": the auto-commit waiter never waited on the entity write lock")

	committed := n152HTTPPost(t.Context(), router, token, opened.payload.Commit, n152HTTPEmptyTransactionBody())
	require.NoError(t, committed.err, "%s: holder commit response", form.name)
	require.Empty(t, committed.payload.Errors, "%s: holder commit errors", form.name)
	require.Equal(t, http.StatusOK, committed.status, "%s: holder commit status (body: %s)", form.name, committed.raw)
	holderEnded = true

	outcome := n152AwaitHTTPCounter(t, done, abort, form.name)
	require.NoError(t, outcome.err, "%s: auto-commit response", form.name)
	finalRow := n152HTTPCounterRow(t, router, token, form.read, params, form.name+": final counter")
	require.Len(t, finalRow, 1, "%s: final counter row", form.name)
	final, isNumber := finalRow[0].(float64)
	require.True(t, isNumber, "%s: final counter type %T", form.name, finalRow[0])

	if len(outcome.payload.Errors) > 0 {
		require.Len(t, outcome.payload.Errors, 1, "%s: one auto-commit conflict error: %+v", form.name, outcome.payload.Errors)
		require.Equal(t, http.StatusOK, outcome.status,
			"%s: HTTP query errors use 200 OK (body: %s)", form.name, outcome.raw)
		failure := outcome.payload.Errors[0]
		require.Equal(t, nornicerrors.TransientOutdated, failure.Code,
			"%s: retryable conflict code (message: %s)", form.name, failure.Message)
		require.True(t, nornicerrors.IsRetriableStatus(failure.Code),
			"%s: auto-commit conflict is retryable", form.name)
		require.Contains(t, failure.Message, "conflict detected", "%s: conflict message", form.name)
		require.Contains(t, failure.Message, "changed after transaction start", "%s: conflict message", form.name)
		require.Equal(t, float64(1), final,
			"%s: a rejected waiter leaves the holder's committed increment", form.name)
		return
	}
	require.Contains(t, []int{http.StatusOK, http.StatusAccepted}, outcome.status,
		"%s: auto-commit success status (body: %s)", form.name, outcome.raw)
	if outcome.status == http.StatusAccepted {
		require.True(t, writeBehind, "%s: 202 Accepted requires write-behind commits", form.name)
	}
	require.Equal(t, float64(2), final,
		"%s: the auto-commit waiter succeeded with the stale alias and left the counter at %v; N152-1062 requires a retryable conflict or a refreshed 2, never a successful 1",
		form.name, final)
}

// TestN1521062HTTPAutoCommitStaleCounterWait exercises the public HTTP
// transport's auto-commit endpoint against an explicit transaction holder, on
// durable and write-behind database commits, for both entity kinds and the
// representative alias forms.
func TestN1521062HTTPAutoCommitStaleCounterWait(t *testing.T) {
	for _, engineShape := range []struct {
		name        string
		writeBehind bool
	}{
		{name: "durable"},
		{name: "write-behind", writeBehind: true},
	} {
		t.Run(engineShape.name, func(t *testing.T) {
			server, token := nor213HTTPServer(t, engineShape.writeBehind)
			router := server.buildRouter()
			waits := fixtureowner.ObserveHookSignal(t, storage.SetUniqueKeyLockWaitHookForTesting, 64)
			for _, form := range n152HTTPCounterForms() {
				t.Run(form.name, func(t *testing.T) {
					n152RunHTTPCounterCase(t, router, token, waits, form, engineShape.writeBehind)
				})
			}
		})
	}
}
