package saga

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type loopDenyMode struct{}

func (loopDenyMode) CanSeeDatabase(string) bool    { return true }
func (loopDenyMode) CanAccessDatabase(string) bool { return false }

type loopRouter struct {
	h.DatabaseRouter
	reads    int
	dbErr    error
	queryErr error
	rows     []map[string]any
	params   map[string]any
	during   func()
}

func (r *loopRouter) ResolveDatabase(string) (string, error) {
	if r.dbErr != nil {
		return "", r.dbErr
	}
	return "actual", nil
}

func (r *loopRouter) Query(_ context.Context, db, cypher string, params map[string]any) ([]map[string]any, error) {
	r.reads++
	r.params = params
	if r.during != nil {
		r.during()
	}
	if db != "actual" {
		return nil, errors.New("wrong database")
	}
	return r.rows, r.queryErr
}

func loopAuthCtx(allow *bool) context.Context {
	ctx := auth.WithRequestDatabaseAccessMode(context.Background(), auth.FullDatabaseAccessMode)
	return auth.WithRequestResolvedAccessResolver(ctx, func(db string) auth.ResolvedAccess {
		return auth.ResolvedAccess{Read: *allow && db == "actual"}
	})
}

func TestLoopQueryValidation(t *testing.T) {
	for _, q := range []string{
		"",
		"MATCH (n) SET n.value = 1 RETURN n.value AS value",
		"MATCH (n) DELETE n RETURN n.value AS value",
		"MATCH (n) CALL db.labels() RETURN n.value AS value",
		"MATCH (n) RETURN n.value AS value; MATCH (m) RETURN m",
		"MATCH (n) RETURN n.value AS value UNION MATCH (m) RETURN m.value AS value",
		"MATCH (n) DETACH DELETE n RETURN n.value AS value",
		"MATCH (n) RETURN n.value AS value\x00",
		"CREATE (n) RETURN n.value AS value",
		"MATCH (n)",
	} {
		if validLoopQuery(q) {
			t.Fatalf("accepted unsafe loop query %q", q)
		}
	}
	q := "MATCH (n:Knowledge {text:$text}) WHERE n.piece = $piece RETURN n.value AS value LIMIT 4"
	if !validLoopQuery(q) {
		t.Fatal("rejected fixed read-only loop query")
	}
}

func TestLoopLookupAuthorizationAndResults(t *testing.T) {
	allow := true
	r := &loopRouter{rows: []map[string]any{
		{"value": "alpha"},
		{"value": "alpha"},
		{"value": ""},
		{"value": 7},
		{"value": "beta"},
		{"value": "gamma"},
		{"value": "delta"},
		{"value": "epsilon"},
	}}
	p := &Plugin{loopDB: r, loopDatabase: "alias", loopQuery: "MATCH (n) WHERE n.text=$text RETURN n.value AS value LIMIT 4"}
	hook, err := p.loopLookup(t.Context(), "question")
	if err != nil || hook == nil {
		t.Fatal(hook, err)
	}
	// Missing auth context fails closed before any query.
	if _, err := hook(context.Background(), LoopEvent{Piece: "x"}); !errors.Is(err, errRead) || r.reads != 0 {
		t.Fatal(err, r.reads)
	}
	// Database access mode denial fails closed before any query.
	ctx := auth.WithRequestDatabaseAccessMode(loopAuthCtx(&allow), loopDenyMode{})
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); !errors.Is(err, errRead) || r.reads != 0 {
		t.Fatal(err, r.reads)
	}
	// Missing resolver fails closed.
	ctx = auth.WithRequestDatabaseAccessMode(context.Background(), auth.FullDatabaseAccessMode)
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); !errors.Is(err, errRead) || r.reads != 0 {
		t.Fatal(err, r.reads)
	}
	// Read denial fails closed before any query.
	allow = false
	ctx = loopAuthCtx(&allow)
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); !errors.Is(err, errRead) || r.reads != 0 {
		t.Fatal(err, r.reads)
	}
	// Allowed lookup: bounded, de-duplicated, non-string/empty rows skipped.
	allow = true
	d, err := hook(ctx, LoopEvent{Piece: strings.Repeat("é", 100)})
	if err != nil || d.Knowledge != "alpha; beta; gamma; delta" || r.reads != 1 {
		t.Fatal(d, err, r.reads)
	}
	if r.params["text"] != "question" || !utf8.ValidString(r.params["piece"].(string)) || len(r.params["piece"].(string)) > 64 || !utf8.ValidString(r.params["piece"].(string)) {
		t.Fatal(r.params)
	}
	// Permission revoked during the read discards already-fetched rows.
	allow = true
	r.during = func() { allow = false }
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); !errors.Is(err, errRead) {
		t.Fatal("used stale permission", err)
	}
	// Query error is returned, not swallowed.
	allow = true
	r.during = nil
	r.queryErr = errors.New("query failed")
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); !errors.Is(err, r.queryErr) {
		t.Fatal(err)
	}
	// Oversized value fails closed.
	r.queryErr = nil
	r.rows = []map[string]any{{"value": strings.Repeat("a", maxLoopKnowledgeBytes)}}
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); err == nil {
		t.Fatal("accepted oversized loop lookup result")
	}
	// No rows is an empty decision, not an error.
	r.rows = nil
	if d, err := hook(ctx, LoopEvent{Piece: "x"}); err != nil || d.Knowledge != "" || d.Delta != nil || d.Weight != 0 {
		t.Fatal(d, err)
	}
	// Invalid text and absent configuration.
	if _, err := p.loopLookup(t.Context(), string([]byte{0xff})); err == nil {
		t.Fatal("accepted invalid UTF-8 lookup text")
	}
	off := &Plugin{}
	if hook, err := off.loopLookup(t.Context(), "q"); err != nil || hook != nil {
		t.Fatal(hook, err)
	}
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.loopLookup(cancelled, "q"); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	// ResolveDatabase failure fails closed.
	r.dbErr = errors.New("missing")
	if _, err := hook(ctx, LoopEvent{Piece: "x"}); !errors.Is(err, errRead) {
		t.Fatal(err)
	}
}

func TestLatestUserText(t *testing.T) {
	msg := []h.ToolRoundMessage{
		{Role: "user", Content: "first"},
		{Role: "assistant", Content: "reply"},
		{Role: "user", Content: "  " + strings.Repeat("é", 400) + "  "},
		{Role: "tool", Content: "result"},
	}
	got := latestUserText(msg)
	if len(got) > maxLoopKnowledgeBytes || !utf8.ValidString(got) || strings.TrimSpace(got) == "" {
		t.Fatal(len(got), utf8.ValidString(got))
	}
	if latestUserText([]h.ToolRoundMessage{{Role: "user", Content: string([]byte{0xff})}}) != "" {
		t.Fatal("accepted invalid UTF-8 transcript")
	}
	if latestUserText(nil) != "" {
		t.Fatal("nonempty text for empty transcript")
	}
}
