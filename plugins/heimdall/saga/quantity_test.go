package saga

import (
	"context"
	"errors"
	"testing"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

func TestQuantityPlanRequiresAgreementBeforeReads(t *testing.T) {
	const difference = `For "Alder Yard" and "Birch Yard", what is the difference in crate counts?`
	const unsupported = `For "Alder Yard" and "Birch Yard", what is the average number of crates?`
	const multiple = `For "Alder Yard" and "Birch Yard", what is the total crate count or the difference?`
	router := &loopRouter{rows: []map[string]any{{
		"first_status": "published", "first_unit": "crates", "first_count": int64(17),
		"second_status": "published", "second_unit": "crates", "second_count": int64(26),
	}}}
	allow := true
	ctx := loopAuthCtx(&allow)
	prediction := quantitySum
	var plans int
	var expressions []string
	p := &Plugin{quantity: quantityLookup{
		router: router, database: "alias",
		plan: func(_ context.Context, clause string) (quantityOp, error) {
			plans++
			if clause != "what is the difference in crate counts" {
				t.Fatal("planner received unrecognized clause or the operands", clause)
			}
			return prediction, nil
		},
		add: func(expression string) (string, bool, error) {
			expressions = append(expressions, expression)
			return "9", true, nil
		},
	}}
	params := h.GenerateParams{}
	for _, q := range []string{unsupported, multiple, difference} {
		got, err := p.Generate(ctx, q, params)
		if err != nil || got != quantityPlanUnavailable || router.reads != 0 || len(expressions) != 0 {
			t.Fatalf("unsupported or disagreed plan reached read: %q, %v, %d", got, err, router.reads)
		}
	}
	if plans != 1 {
		t.Fatalf("planner called for unsupported operation: %d", plans)
	}
	prediction = quantityDifference
	if got, err := p.Generate(ctx, difference, params); err != nil || got != "9" || router.reads != 1 ||
		len(expressions) != 1 || expressions[0] != "26 - 17" {
		t.Fatalf("valid difference: %q, %v, %v", got, err, expressions)
	}
	allow = false
	if got, err := p.Generate(ctx, difference, params); got != "" || !errors.Is(err, errRead) ||
		plans != 2 || router.reads != 1 {
		t.Fatal("denied request reached planner or read", got, err)
	}
}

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
