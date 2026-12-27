package saga

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type quantityLookup struct {
	router   h.DatabaseRouter
	database string
	add      func(string) (string, bool, error)
	plan     func(context.Context, string) (quantityOp, error)
}

var quantityQuestion = regexp.MustCompile(`(?i)^how many crates do "([a-z][a-z0-9 -]{0,95})" and "([a-z][a-z0-9 -]{0,95})" have in total\?$`)

const quantityUnavailable = "No verified crate total found for both sites."
const quantityCurrent = `
MATCH (a:SagaQuantityCurrent {subject: $first}), (b:SagaQuantityCurrent {subject: $second})
OPTIONAL MATCH (ar:SagaQuantityRevision)
WHERE ar.id = a.revisionId AND ar.subject = a.subject
OPTIONAL MATCH (br:SagaQuantityRevision)
WHERE br.id = b.revisionId AND br.subject = b.subject
RETURN ar.status AS first_status, ar.unit AS first_unit, ar.count AS first_count,
       br.status AS second_status, br.unit AS second_unit, br.count AS second_count LIMIT 2`

func (q quantityLookup) answer(ctx context.Context, question string) (string, bool, error) {
	if q.router == nil {
		return "", false, nil
	}
	match := quantityQuestion.FindStringSubmatch(strings.TrimSpace(question))
	op := quantitySum
	clause := ""
	if match == nil && q.plan != nil {
		match = quantityPlanQuestion.FindStringSubmatch(strings.TrimSpace(question))
		if match != nil {
			clause = glossaryKey(match[3])
			op = requestedQuantityOp(clause)
			if op == quantityUnknown {
				return quantityPlanUnavailable, true, nil
			}
		}
	}
	if match == nil {
		return "", false, nil
	}
	first, second := glossaryKey(match[1]), glossaryKey(match[2])
	if first == second {
		return quantityUnavailable, true, nil
	}
	db, allowed, err := authorizedReading(ctx, q.router, q.database)
	if err != nil {
		return "", true, err
	}
	if clause != "" {
		predicted, err := q.plan(ctx, clause)
		if err != nil || !allowed() {
			return "", true, errRead
		}
		if predicted != op {
			return quantityPlanUnavailable, true, nil
		}
	}
	rows, err := q.router.Query(ctx, db, quantityCurrent, map[string]any{"first": first, "second": second})
	if err != nil || !allowed() {
		return "", true, errRead
	}
	if len(rows) != 1 {
		return quantityUnavailable, true, nil
	}
	row := rows[0]
	if row["first_status"] != "published" || row["second_status"] != "published" ||
		row["first_unit"] != "crates" || row["second_unit"] != "crates" {
		return quantityUnavailable, true, nil
	}
	a, aOK := row["first_count"].(int64)
	b, bOK := row["second_count"].(int64)
	const maxCount = 1_000_000
	if !aOK || !bOK || a < 0 || b < 0 || a > maxCount || b > maxCount {
		return quantityUnavailable, true, nil
	}
	expression := fmt.Sprintf("%d + %d", a, b)
	if op == quantityDifference {
		expression = fmt.Sprintf("%d - %d", max(a, b), min(a, b))
	}
	total, handled, err := q.add(expression)
	if err != nil || !handled || total == "" || !allowed() {
		return "", true, errRead
	}
	return total, true, nil
}
