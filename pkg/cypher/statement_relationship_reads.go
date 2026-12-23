package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// relationshipDecisionKey scopes current relationship reads to a scalar graph
// expression inside a mutation. The enclosing MATCH/DELETE traversal keeps its
// ordinary snapshot even when the statement also writes.
type relationshipDecisionKey struct{}

func mutationRelationshipDecisionContext(ctx context.Context) context.Context {
	if _, active := ctx.Value(relationshipDecisionKey{}).(storage.EdgeMatchReadPolicy); active {
		return ctx
	}
	statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	if !ok || statement.guardRelationshipReads != storage.CurrentEdgeMatch {
		return ctx
	}
	return context.WithValue(ctx, relationshipDecisionKey{}, storage.CurrentEdgeMatch)
}

// statementAdjacentRead applies only the active graph-expression decision
// scope. Admission's write effect makes a statement eligible; it does not
// change ordinary MATCH, SET-target or DELETE traversal reads.
func statementAdjacentRead(ctx context.Context, request storage.AdjacentEdgeRead) storage.AdjacentEdgeRead {
	if policy, ok := ctx.Value(relationshipDecisionKey{}).(storage.EdgeMatchReadPolicy); ok {
		request.ReadPolicy = policy
	}
	return request
}

// optionalRelationshipGuardForCreate proves that an OPTIONAL MATCH relationship
// binding feeds a predicate that admits a later CREATE. Only that OPTIONAL
// MATCH needs the write statement's current-relationship decision view; an
// unrelated OPTIONAL MATCH keeps the transaction snapshot.
func optionalRelationshipGuardForCreate(ctx context.Context, optional pipelineClause, tail []pipelineClause) bool {
	statement, ok := ctx.Value(queryEmbeddingStatementKey{}).(*statementExecutionContext)
	if !ok || statement.guardRelationshipReads != storage.CurrentEdgeMatch {
		return false
	}
	hasCreate := false
	for _, clause := range tail {
		if clause.kind == pipelineClauseCreate {
			hasCreate = true
			break
		}
	}
	if !hasCreate {
		return false
	}
	dependent := make(map[string]struct{})
	for _, variable := range extractRelationshipVariables(matchPatternStructure(ctx, optional.text)) {
		dependent[variable] = struct{}{}
	}
	if len(dependent) == 0 {
		return false
	}
	readsDependent := func(expression string, names map[string]struct{}) bool {
		for _, name := range pipelinePredicateReads(expression) {
			if _, found := names[name]; found {
				return true
			}
		}
		return false
	}
	guarded := false
	for _, clause := range tail {
		switch clause.kind {
		case pipelineClauseWith:
			carried := make(map[string]struct{})
			for _, projection := range projectionItemsFromSyntax(clause.syntax) {
				if projection.star {
					for name := range dependent {
						carried[name] = struct{}{}
					}
					continue
				}
				if readsDependent(projection.expression, dependent) {
					name := projection.alias
					if name == "" {
						name = simpleSemanticIdentifier(strings.TrimSpace(projection.expression))
					}
					if name != "" {
						carried[name] = struct{}{}
					}
				}
			}
			dependent = carried
			where := ""
			if index := topLevelKeywordIndex(ctx, clause.text, "WHERE"); index >= 0 {
				where = strings.TrimSpace(clause.text[index+len("WHERE"):])
			}
			if readsDependent(where, dependent) {
				guarded = true
			}
		case pipelineClauseFilter:
			if readsDependent(pipelineFilterExpression(clause.text), dependent) {
				guarded = true
			}
		case pipelineClauseCreate:
			return guarded
		case pipelineClauseReturn, pipelineClauseCall, pipelineClauseCallSubquery, pipelineClauseMerge,
			pipelineClauseMatch, pipelineClauseOptionalMatch, pipelineClauseUnwind, pipelineClauseLoadCSV:
			return false
		default:
			// No modeled dataflow through this clause.
			if strings.TrimSpace(clause.text) != "" {
				return false
			}
		}
	}
	return false
}
