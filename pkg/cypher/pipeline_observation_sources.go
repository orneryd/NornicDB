package cypher

import (
	"context"
	"strings"
)

// Every MATCH hands on its rows here, whichever seek, traversal, product or
// materialization made them: they are bound to their names (matchedRowScope), and
// the names of anonymous elements are taken off again.
func (e *StorageExecutor) pipelineMatchAdmissionSource(ctx context.Context, input pipelineRowSource, clause string) pipelineRowSource {
	if !pipelineMutationSourcesEnabled(ctx) {
		return input
	}
	plan := e.patternRowPlanFor(ctx, pipelineMatchPattern(ctx, clause, "MATCH"), nil)
	return func(yield func(pipelineRow) bool) bool {
		bind, end := e.matchedRowScope(ctx, plan)
		defer end()
		return input(func(row pipelineRow) bool {
			bind(row)
			if len(plan.hidden) == 0 {
				return yield(row)
			}
			// The producer can reuse its row: the names come back after it.
			hidden := make([]interface{}, len(plan.hidden))
			for index, element := range plan.hidden {
				hidden[index] = row[element]
				delete(row, element)
			}
			more := yield(row)
			for index, value := range hidden {
				row[plan.hidden[index]] = value
			}
			return more
		})
	}
}

// pipelineAdmitMatchedRows does so for the rows that a MATCH or OPTIONAL MATCH has
// made at once.
func (e *StorageExecutor) pipelineAdmitMatchedRows(ctx context.Context, rows []pipelineRow, clause pipelineClause, keyword string) {
	if !pipelineMutationSourcesEnabled(ctx) {
		return
	}
	plan := e.patternRowPlanFor(ctx, pipelineMatchPattern(ctx, clause.text, keyword), nil)
	bind, end := e.matchedRowScope(ctx, plan)
	for _, row := range rows {
		bind(row)
		for _, element := range plan.hidden {
			delete(row, element)
		}
	}
	end()
}

func pipelineMatchPattern(ctx context.Context, clause, keyword string) string {
	return matchTextsFor(ctx, clause, keyword).pattern
}

// matchTexts are the texts of a MATCH or OPTIONAL MATCH clause as written: its
// pattern, the pattern's parts, and its WHERE.
type matchTexts struct {
	pattern, where string
	parts          []matchTextPart
}

type matchTextPart struct {
	text         string
	relationship bool
}

// matchTextsFor returns the statement's reading of clause.
func matchTextsFor(ctx context.Context, clause, keyword string) *matchTexts {
	return clauseAnalysisFor(ctx, clauseAnalysisMatchTexts, clause, func(clause string) *matchTexts {
		texts := &matchTexts{pattern: pipelineClauseBody(clause, keyword)}
		if where := topLevelKeywordIndex(ctx, texts.pattern, "WHERE"); where >= 0 {
			texts.where = strings.TrimSpace(texts.pattern[where+len("WHERE"):])
			texts.pattern = strings.TrimSpace(texts.pattern[:where])
		}
		for _, part := range splitTopLevelComma(texts.pattern) {
			part = strings.TrimSpace(part)
			texts.parts = append(texts.parts, matchTextPart{text: part, relationship: containsRelationshipPattern(part)})
		}
		return texts
	})
}

// pipelineNamedMatch is a MATCH or OPTIONAL MATCH clause as a statement that
// writes runs it: the anonymous elements of a relationship pattern that admit
// its rows have names, which pipelineMatchAdmissionSource takes off the rows again.
func (e *StorageExecutor) pipelineNamedMatch(ctx context.Context, clause, keyword string) string {
	if !pipelineMutationSourcesEnabled(ctx) {
		return clause
	}
	pattern := pipelineMatchPattern(ctx, clause, keyword)
	plan := e.patternRowPlanFor(ctx, pattern, nil)
	if plan.err != nil || len(plan.hidden) == 0 {
		return clause
	}
	return strings.Replace(clause, pattern, plan.named, 1)
}
