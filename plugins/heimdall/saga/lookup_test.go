package saga

import (
	"context"
	"testing"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type lookupRouter struct {
	h.DatabaseRouter
	reads int
}

func (r *lookupRouter) ResolveDatabase(string) (string, error) { return "actual", nil }
func (r *lookupRouter) Query(_ context.Context, db, _ string, params map[string]any) ([]map[string]any, error) {
	r.reads++
	if db != "actual" || params["subject"] != "Mercury" {
		return nil, errRead
	}
	if params["choice"] == "planet" {
		return []map[string]any{{"answer": "Closest to the Sun"}}, nil
	}
	return []map[string]any{{"choice": "planet"}, {"choice": "element"}}, nil
}

func TestLookupAuthorization(t *testing.T) {
	p := &Plugin{status: h.StatusRunning, clarify: &clarificationHead{}, readingDatabase: "alias"}
	r := &lookupRouter{}
	a := h.ActionContext{Context: t.Context(), Database: r, DatabaseAccessMode: auth.FullDatabaseAccessMode,
		Params: map[string]any{"subject": "Mercury", "detail": ""}}
	enabled := false
	a.ResolvedAccess = func(db string) auth.ResolvedAccess { return auth.ResolvedAccess{Read: enabled && db == "actual"} }
	if v, e := p.lookup(a); e == nil || v != nil || r.reads != 0 {
		t.Fatal("read without permission")
	}
	enabled = true
	v, e := p.lookup(a)
	if e != nil || v.Message != askPrefix+"element or planet?" || r.reads != 1 {
		t.Fatal(v, e, r.reads)
	}
	a.Params["detail"] = "planet"
	v, e = p.lookup(a)
	if e != nil || v.Message != "planet: Closest to the Sun" || r.reads != 3 {
		t.Fatal(v, e, r.reads)
	}
	enabled = false
	if v, e := p.lookup(a); e == nil || v != nil || r.reads != 3 {
		t.Fatal("used stale permission")
	}
}

func TestLookupCorrelation(t *testing.T) {
	_, calls, e := lookupTurn("Mercury", "", nil, []h.MCPTool{{Name: lookupTool}})
	if e != nil || len(calls) != 1 {
		t.Fatal(e)
	}
	rounds := []h.ToolRoundMessage{{Role: "assistant", ToolCalls: calls}, {Role: "tool", ToolCallID: "wrong", Content: `{"success":true,"message":"untrusted"}`}}
	if _, _, e = lookupTurn("Mercury", "", rounds, nil); e == nil {
		t.Fatal("accepted wrong tool ID")
	}
	rounds[1].ToolCallID = calls[0].Id
	if _, _, e = lookupTurn("Venus", "", rounds, nil); e == nil {
		t.Fatal("accepted wrong subject")
	}
}
