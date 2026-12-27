package saga

import (
	"context"
	"regexp"
	"strings"

	"github.com/orneryd/nornicdb/pkg/auth"
	h "github.com/orneryd/nornicdb/pkg/heimdall"
)

type approvalLookup struct {
	router   h.DatabaseRouter
	database string
}

var approvalQuestion = regexp.MustCompile(`(?i)^what is the approved destination for ([a-z][a-z0-9 -]{0,95})\?$`)
var approvalValue = regexp.MustCompile(`^[[:alnum:]][[:alnum:] -]{0,95}$`)

const approvalDiscovery = `CALL db.retrieve($request) YIELD node, search_method, fallback_triggered
RETURN node.subject AS subject, search_method AS method, fallback_triggered AS fallback`

// Read the pointer and its immutable revision together. This is the
// answer's snapshot boundary; no text or revision returned by search is used.
const approvalCurrent = `
MATCH (current:SagaApprovalCurrent {subject: $subject})
OPTIONAL MATCH (revision:SagaApprovalRevision)
WHERE revision.id = current.revisionId AND revision.subject = current.subject
RETURN revision.status AS status, revision.value AS value LIMIT 2`

const approvalUnavailable = "No current approved destination found."

func (a approvalLookup) answer(ctx context.Context, question string) (string, bool, error) {
	if a.router == nil {
		return "", false, nil
	}
	match := approvalQuestion.FindStringSubmatch(strings.TrimSpace(question))
	if match == nil {
		return "", false, nil
	}
	subject := glossaryKey(match[1])
	mode := h.DatabaseAccessModeFromContext(ctx)
	resolve := h.ResolvedAccessResolverFromContext(ctx)
	if mode == nil || resolve == nil {
		return "", true, errRead
	}
	db, err := a.router.ResolveDatabase(a.database)
	if err != nil || db == "" {
		return "", true, errRead
	}
	allowed := func() bool {
		see, read := auth.ResolveDatabaseReadAccess(mode, resolve, db)
		return ctx.Err() == nil && see && read
	}
	if !allowed() {
		return "", true, errRead
	}
	hits, err := a.router.Query(ctx, db, approvalDiscovery, map[string]any{"request": map[string]any{
		"query": subject + " approved destination", "types": []string{"SagaApprovalNote"},
		"limit": 10, "minRRFScore": 0, "failClosed": true, "fallbackEnabled": false,
	}})
	if err != nil || !allowed() {
		return "", true, errRead
	}
	found := false
	for _, hit := range hits {
		if hit["method"] == "rrf_hybrid" && hit["fallback"] == false && hit["subject"] == subject {
			found = true
			break
		}
	}
	if !found {
		return approvalUnavailable, true, nil
	}
	rows, err := a.router.Query(ctx, db, approvalCurrent, map[string]any{"subject": subject})
	if err != nil || !allowed() {
		return "", true, errRead
	}
	if len(rows) != 1 || rows[0]["status"] != "approved" {
		return approvalUnavailable, true, nil
	}
	value, ok := rows[0]["value"].(string)
	if !ok || !approvalValue.MatchString(value) || strings.TrimSpace(value) != value {
		return approvalUnavailable, true, nil
	}
	return value, true, nil
}
