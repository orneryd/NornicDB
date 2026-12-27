package saga

import (
	"strings"
	"testing"
)

func TestGlossaryLookup(t *testing.T) {
	allowed := true
	ctx := loopAuthCtx(&allowed)
	row := map[string]any{
		"id": "ops:velmora", "name": "Velmora latch", "scope": "operations",
		"source": "testbook#velmora", "definition": "A paper seal.",
		"terms": []any{"velmora latch", "v latch"},
	}
	router := &loopRouter{rows: []map[string]any{row}}
	index := glossaryIndex{router: router, database: "alias"}

	got, err := index.lookup(ctx, "What does V-latch mean?")
	if err != nil || got.definition != "A paper seal." || router.reads != 1 {
		t.Fatalf("authorized alias lookup: got %+v, %v (reads: %d)", got, err, router.reads)
	}
	allowed = false
	got, err = index.lookup(ctx, "What does V-latch mean?")
	if err != nil || got != (glossaryMatch{}) || router.reads != 1 {
		t.Fatalf("denied lookup: got %+v, %v (reads: %d)", got, err, router.reads)
	}
	allowed = true
	router.during = func() { allowed = false }
	got, err = index.lookup(ctx, "What does V-latch mean?")
	if err != nil || got != (glossaryMatch{}) {
		t.Fatalf("access revoked during lookup: got %+v, %v", got, err)
	}
	allowed = true
	router.during = nil
	router.rows = append(router.rows, map[string]any{"terms": []string{"v latch"}})
	got, err = index.lookup(ctx, "What does V-latch mean?")
	if err != nil || got != (glossaryMatch{}) {
		t.Fatalf("ambiguous lookup: got %+v, %v", got, err)
	}
	got, err = index.lookup(ctx, "What does ev-latch mean?")
	if err != nil || got != (glossaryMatch{}) {
		t.Fatalf("partial word lookup: got %+v, %v", got, err)
	}
	router.rows = []map[string]any{row}
	got, err = index.lookup(ctx, "What is the cost of a V-latch?")
	if err != nil || got.definition != "" || !strings.Contains(got.reference, "A paper seal.") {
		t.Fatalf("broader question must get context only: got %+v, %v", got, err)
	}
}
