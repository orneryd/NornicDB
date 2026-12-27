package saga

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestGlossaryLetterEdits(t *testing.T) {
	for _, tc := range []struct {
		input, term string
		want        bool
	}{
		{"velmroa latch", "velmora latch", true},
		{"talvn paste", "talven paste", true},
		{"talvenn paste", "talven paste", true},
		{"merrow flig", "merrow flag", true},
		{"élégant seal", "élégent seal", true},
		{"merrow flag", "merrow flag", false},
		{"merrow flig", "morrow flag", false},
		{"talv paste", "talven paste", false},
		{"x latch", "v latch", false},
		{"node alpha", "node alpha2", false},
		{"cost of merrow flag", "merrow flag", false},
	} {
		if got := glossaryNear(tc.input, tc.term); got != tc.want {
			t.Errorf("near(%q,%q) = %v", tc.input, tc.term, got)
		}
	}
	for _, term := range []string{"v latch", "a v latch", "merrow 23", "one two three four five six seven", ""} {
		if glossaryTypoTarget(term) != "" {
			t.Errorf("unexpected typo target: %q", term)
		}
	}
}

type typoRouter struct {
	loopRouter
	candidates []map[string]any
	revoke     func()
}

func (r *typoRouter) Query(ctx context.Context, db, query string, params map[string]any) ([]map[string]any, error) {
	if query == glossaryQuery {
		return r.loopRouter.Query(ctx, db, query, params)
	}
	if db != "actual" || query != glossaryTypoQuery || len(params["grams"].([]string)) == 0 {
		return nil, errors.New("unexpected trigram query")
	}
	r.reads++
	if r.revoke != nil {
		r.revoke()
	}
	return r.candidates, nil
}

func TestGlossaryTypoLookup(t *testing.T) {
	allow := true
	ctx := loopAuthCtx(&allow)
	row := map[string]any{"id": "ops:talven", "terms": []string{"talven paste", "talvin paste"},
		"name": "Talven paste", "definition": "A blue adhesive.", "scope": "ops", "source": "manual"}
	r := &typoRouter{candidates: []map[string]any{row}}
	index := glossaryIndex{router: r, database: "alias"}
	check := func(question, want string, reads int) {
		t.Helper()
		r.reads = 0
		got, err := index.lookup(ctx, question)
		if err != nil || got.definition != want || got.reference != "" || r.reads != reads {
			t.Fatalf("%q: %+v, %v, reads=%d", question, got, err, r.reads)
		}
	}
	check("Define Talvn paste.", "If you mean Talven paste: A blue adhesive.", 2)
	check("How much is Talvn paste?", "", 1)
	check("Define Talvn 42.", "I found no definition for that term in the glossary.", 1)
	check("Define Lorwick lamp.", "I found no definition for that term in the glossary.", 2)
	check("What is a Lorwick lamp?", "", 2)
	r.candidates = append(r.candidates, map[string]any{"terms": []any{"talvan paste"}})
	check("Define Talvn paste.", "Several glossary entries are close. Please clarify the term.", 2)
	r.rows = []map[string]any{row}
	check("Define Talven paste.", "A blue adhesive.", 1)
	r.rows = nil
	r.candidates = make([]map[string]any, 65)
	check("Define Talvn paste.", "I couldn't resolve a unique glossary entry. Please clarify the term.", 2)
	r.candidates = []map[string]any{row}
	r.revoke = func() { allow = false }
	check("Define Talvn paste.", "", 2)
}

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
