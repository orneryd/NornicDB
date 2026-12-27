package saga

import (
	"errors"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

func TestQuantityUsesTwoAuthorizedTypedOperands(t *testing.T) {
	const question = `How many crates do "Alder Yard" and "Birch Yard" have in total?`
	row := map[string]any{
		"first_status": "published", "first_unit": "crates", "first_count": int64(17),
		"second_status": "published", "second_unit": "crates", "second_count": int64(26),
	}
	router := &loopRouter{rows: []map[string]any{row}}
	allow := true
	ctx := loopAuthCtx(&allow)
	var expressions []string
	revokeOnSum := false
	p := &Plugin{quantity: quantityLookup{router: router, database: "alias",
		add: func(expression string) (string, bool, error) {
			expressions = append(expressions, expression)
			if revokeOnSum {
				allow = false
			}
			return "43", true, nil
		},
	}}
	params := h.GenerateParams{}
	got, err := p.Generate(ctx, question, params)
	if err != nil || got != "43" || router.reads != 1 || len(expressions) != 1 ||
		expressions[0] != "17 + 26" || router.params["first"] != "alder yard" || router.params["second"] != "birch yard" {
		t.Fatalf("expected one exact read and one checked sum: %q, %v, %v, %v", got, err, expressions, router.params)
	}
	for _, bad := range []map[string]any{
		{"second_status": nil},
		{"second_status": "withdrawn"},
		{"second_unit": "pallets"},
		{"second_count": "26"},
		{"first_count": int64(-1)},
		{"first_count": int64(1_000_001)},
	} {
		for k, v := range bad {
			original := row[k]
			row[k] = v
			answer, err := p.Generate(ctx, question, params)
			row[k] = original
			if err != nil || answer != quantityUnavailable || len(expressions) != 1 {
				t.Fatalf("invalid row reached arithmetic: %v, %q, %v", bad, answer, err)
			}
		}
	}
	before := router.reads
	duplicate := `How many crates do "Alder Yard" and "alder yard" have in total?`
	if answer, err := p.Generate(ctx, duplicate, params); err != nil || answer != quantityUnavailable || router.reads != before {
		t.Fatal("duplicate reference reached the database", answer, err)
	}
	router.during = func() { allow = false }
	if answer, err := p.Generate(ctx, question, params); answer != "" || !errors.Is(err, errRead) || len(expressions) != 1 {
		t.Fatal("revoked read reached arithmetic", answer, err)
	}
	before = router.reads
	if answer, err := p.Generate(ctx, question, params); answer != "" || !errors.Is(err, errRead) || router.reads != before {
		t.Fatal("denied request reached the database", answer, err)
	}
	allow, router.during, revokeOnSum = true, nil, true
	if answer, err := p.Generate(ctx, question, params); answer != "" || !errors.Is(err, errRead) || len(expressions) != 2 {
		t.Fatal("revocation during arithmetic leaked a total", answer, err)
	}
}
