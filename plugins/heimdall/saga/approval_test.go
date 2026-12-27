package saga

import (
	"context"
	"errors"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type approvalRouterFixture struct {
	loopRouter
	current []map[string]any
}

func (r *approvalRouterFixture) Query(ctx context.Context, database, query string, params map[string]any) ([]map[string]any, error) {
	hits, err := r.loopRouter.Query(ctx, database, query, params)
	if err != nil {
		return nil, err
	}
	switch query {
	case approvalDiscovery:
		request := params["request"].(map[string]any)
		if request["query"] == "alder yard approved destination" && request["limit"] == 10 {
			return hits, nil
		}
	case approvalCurrent:
		if params["subject"] == "alder yard" {
			return r.current, nil
		}
	}
	return nil, errors.New("unexpected query or parameters")
}

func TestApprovalReadsOnlyVerifiedCurrentRevision(t *testing.T) {
	q := "What is the approved destination for Alder Yard?"
	r := &approvalRouterFixture{current: []map[string]any{{"status": "approved", "value": "West Annex"}}}
	r.rows = []map[string]any{{"subject": "alder yard", "method": "rrf_hybrid", "fallback": false, "value": "East Annex"}}
	p := &Plugin{approval: approvalLookup{router: r, database: "alias"}}
	allow := true
	ctx := loopAuthCtx(&allow)
	params := h.GenerateParams{}
	got, err := p.Generate(ctx, q, params)
	if err != nil || got != "West Annex" || r.reads != 2 {
		t.Fatalf("current revision: %q, %v, %d reads", got, err, r.reads)
	}
	for _, rows := range [][]map[string]any{
		nil,
		{{"status": "revoked", "value": "West Annex"}},
		{{"status": "approved", "value": "West\nAnnex"}},
		{{"status": "approved", "value": "West Annex"}, {"status": "approved", "value": "East Annex"}},
	} {
		r.current = rows
		if got, err := p.Generate(ctx, q, params); err != nil || got != approvalUnavailable {
			t.Fatalf("unexpected answer for %+v: %q, %v", rows, got, err)
		}
	}
	r.rows[0]["fallback"] = true
	before := r.reads
	if got, err := p.Generate(ctx, q, params); err != nil || got != approvalUnavailable || r.reads != before+1 {
		t.Fatal("unverified retrieval reached the exact read", got, err)
	}
	r.rows[0]["fallback"] = false
	r.current = []map[string]any{{"status": "approved", "value": "West Annex"}}
	before = r.reads
	r.during = func() {
		if r.reads == before+2 {
			allow = false
		}
	}
	if got, err := p.Generate(ctx, q, params); got != "" || !errors.Is(err, errRead) || r.reads != before+2 {
		t.Fatal("revocation during the exact read leaked a value", got, err)
	}
	allow = true
	r.during = func() { allow = false }
	before = r.reads
	if got, err := p.Generate(ctx, q, params); got != "" || !errors.Is(err, errRead) || r.reads != before+1 {
		t.Fatal("revoked principal reached the exact read", got, err)
	}
	if got, err := p.Generate(ctx, q, params); got != "" || !errors.Is(err, errRead) || r.reads != before+1 {
		t.Fatal("denied principal made a read", got, err)
	}
}
