package cypher

import (
	"context"
	"strings"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// A write guard is what admitted the rows a mutation clause writes.
//
// A statement's MATCH, WITH and FILTER clauses decide which rows reach a SET.
// When the SET then takes a written entity's write lock, the lock hands back
// the latest committed image of an entity a peer committed after this
// transaction's snapshot, and the clause applies its change to that image
// (NOR-213). The replacement can invalidate the row's admission: a guarded
// update such as
//
//	MATCH (n:Doc {id: $key}) WHERE n.revision = $r SET n.revision = $r + 1
//
// must not apply once the committed image carries another revision, because a
// statement reading that image admits no such row (S54). A row whose written
// entity was refreshed is therefore re-checked against the admission it
// passed, and dropped when that admission no longer holds, before anything is
// written for it.
//
// The guard of a written variable is the conjunction of the criteria its rows
// passed:
//
//   - the single-node MATCH pattern that bound it, with its labels and its
//     entity-local property values (MATCH (n:Doc {id: $key, revision: $r}));
//   - each MATCH WHERE, WITH WHERE and FILTER predicate that reads the
//     variable (WHERE n.revision = $r).
//
// The re-check turns on when the commit that replaced the row's image was
// published, which entityWriteLockState reports: a commit already published
// when the statement asked for the write lock means the image the statement
// admitted the row from was not the latest committed one, so the admission is
// re-evaluated. A commit a waited-for writer publishes while the statement
// waits for that lock does not: the row was current when the statement read
// it, and the change applies on top of that commit as Neo4j's lock wait does.
// Both writers of a lock wait therefore apply, and only a statement whose read
// predates the commit it writes onto can lose its row.
//
// A guard is never invented: only criteria that the row actually passed are
// collected, and a criterion is re-evaluated only when the variable whose
// image was refreshed is one of the variables it reads. If a WITH has
// dropped another binding the predicate needs, the stale row is refused:
// re-deriving that value would change its meaning, while skipping the guard
// would admit a write the statement can no longer prove is valid.

// pipelineWriteGuardPart is one admission criterion: a binding pattern or a
// row predicate.
type pipelineWriteGuardPart struct {
	// pattern is the single-node MATCH pattern that bound the variable.
	pattern string
	// predicate is a MATCH WHERE, WITH WHERE or FILTER predicate that
	// admitted the row.
	predicate string
	// reads are the variables predicate reads.
	reads []string
}

// pipelineWriteGuards are the admission criteria of the variables one mutation
// clause writes, in clause order.
type pipelineWriteGuards map[string][]pipelineWriteGuardPart

// pipelineWriteGuardsFor derives the guards of targets from the clauses a
// statement ran before the mutation clause. A view that cannot lock an entity
// can never refresh a row image, so it has no guards to derive.
func (e *StorageExecutor) pipelineWriteGuardsFor(ctx context.Context, store storage.Engine, admitted []pipelineClause, targets []string) pipelineWriteGuards {
	if len(admitted) == 0 || len(targets) == 0 || ctx.Err() != nil {
		return nil
	}
	if _, locks := store.(storage.EntityWriteLocker); !locks {
		return nil
	}
	written := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		written[target] = struct{}{}
	}
	guards := make(pipelineWriteGuards, len(targets))
	// addPattern records that pattern bound variable.
	addPattern := func(variable, pattern string) {
		if _, target := written[variable]; !target {
			return
		}
		guards[variable] = append(guards[variable], pipelineWriteGuardPart{pattern: pattern})
	}
	// addPredicate records that predicate admitted the rows of every written
	// variable still carrying its own admission here. A variable the clause
	// binds for the first time cannot appear in the predicate, so the check
	// at re-check time skips it.
	addPredicate := func(predicate string) {
		if strings.TrimSpace(predicate) == "" {
			return
		}
		reads := pipelinePredicateReads(predicate)
		for _, target := range targets {
			guards[target] = append(guards[target], pipelineWriteGuardPart{predicate: predicate, reads: reads})
		}
	}
	reset := func(variable string) {
		delete(guards, variable)
	}
	resetAll := func() {
		for _, target := range targets {
			reset(target)
		}
	}
	for _, clause := range admitted {
		switch clause.kind {
		case pipelineClauseMatch:
			// The clause's patterns and its WHERE admit the rows it produces.
			body := pipelineClauseBody(clause.text, "MATCH")
			where := ""
			if index := topLevelKeywordIndex(ctx, body, "WHERE"); index >= 0 {
				where = strings.TrimSpace(body[index+len("WHERE"):])
				body = body[:index]
			}
			for _, part := range splitTopLevelComma(body) {
				part = strings.TrimSpace(part)
				if part == "" || containsRelationshipPattern(part) {
					// A relationship pattern's node criteria are not read
					// here; its WHERE is, below.
					continue
				}
				template := e.pipelineNodeMatchTemplateFor(ctx, "MATCH "+part)
				if !template.usable || template.labelErr != nil || template.variable == "" {
					continue
				}
				if len(template.labels) == 0 && len(template.properties) == 0 {
					continue
				}
				if !pipelineEntityLocalProperties(template) {
					continue
				}
				addPattern(template.variable, part)
			}
			addPredicate(where)
		case pipelineClauseWith:
			// A WITH replaces the bindings it does not carry, so an earlier
			// guard stops describing the variable then. Its WHERE filters the
			// rows it hands on.
			plan, supported := parsePipelineRowWith(ctx, clause)
			for _, target := range targets {
				if !supported || !(plan.star || pipelineCarriesVariable(plan.projections, target)) {
					reset(target)
				}
			}
			addPredicate(plan.where)
		case pipelineClauseLet, pipelineClauseUnwind:
			// LET and UNWIND bind new values to their aliases.
			if clause.kind == pipelineClauseLet {
				projections, err := parsePipelineLet(clause.text)
				if err != nil {
					resetAll()
					continue
				}
				for _, projection := range projections {
					reset(projection.alias)
				}
				continue
			}
			body, found := splitUnwindBody(ctx, clause.text)
			if !found {
				resetAll()
				continue
			}
			reset(body.variableWritten)
		case pipelineClauseFilter:
			addPredicate(pipelineFilterExpression(clause.text))
		case pipelineClauseCreate, pipelineClauseMerge, pipelineClauseLoadCSV:
			// These bind what their pattern or row defines: the binding is not
			// the one an earlier guard admitted.
			for _, target := range targets {
				if referencesVariable(clause.text, target) {
					reset(target)
				}
			}
		case pipelineClauseSet, pipelineClauseRemove, pipelineClauseDelete, pipelineClauseForeach:
			// These change values or remove entities, not which binding a row
			// carries.
		default:
			// OPTIONAL MATCH filters its own binding, and a CALL or a clause
			// the analysis does not read can replace the row's variables.
			resetAll()
		}
	}
	if len(guards) == 0 {
		return nil
	}
	return guards
}

// pipelineWriteGuardsHold reports whether row still satisfies the guards of
// every variable whose entity image a write lock refreshed. A row that no
// longer does is dropped, as it would be when the statement's own MATCH read
// the image the write is applied to.
func (e *StorageExecutor) pipelineWriteGuardsHold(ctx context.Context, row pipelineRow, refreshed []string, guards pipelineWriteGuards) (bool, error) {
	for _, variable := range refreshed {
		for _, part := range guards[variable] {
			if part.pattern != "" {
				node, isNode := row[variable].(*storage.Node)
				if !isNode || node == nil {
					continue
				}
				template := e.pipelineNodeMatchTemplateFor(ctx, "MATCH "+part.pattern)
				pattern, usable, err := template.node(ctx, e, row)
				if err != nil {
					return false, err
				}
				if usable && !e.pipelineNodeMatchesPattern(ctx, node, pattern) {
					return false, nil
				}
			}
			if part.predicate != "" {
				if !part.readsVariable(variable) {
					continue
				}
				if !pipelineGuardBindingsHeld(row, part.reads) {
					return false, nil
				}
				holds := e.evaluateRowPredicate(ctx, part.predicate, map[string]interface{}(row))
				if err := getExpressionFailure(ctx); err != nil {
					return false, err
				}
				if !holds {
					return false, nil
				}
			}
		}
	}
	return true, nil
}

// readsVariable reports whether the part's predicate reads variable, so the
// committed image of that variable is what decides whether it still holds.
func (part pipelineWriteGuardPart) readsVariable(variable string) bool {
	for _, name := range part.reads {
		if name == variable {
			return true
		}
	}
	return false
}

// pipelineGuardBindingsHeld reports whether every variable the predicate reads
// is bound in the row that reaches the mutation.
func pipelineGuardBindingsHeld(row pipelineRow, reads []string) bool {
	for _, name := range reads {
		if _, bound := row[name]; !bound {
			return false
		}
	}
	return true
}

// pipelinePredicateReads lists the variables a predicate reads, in first
// appearance order, without repeats.
func pipelinePredicateReads(expression string, excluded ...subqueryExpression) []string {
	var reads []string
	seen := make(map[string]struct{})
	forEachSemanticExpressionReference(expression, func(name, _ string, _ bool, at int) bool {
		for _, span := range excluded {
			if at >= span.start && at < span.end {
				return true
			}
		}
		if _, repeated := seen[name]; !repeated {
			seen[name] = struct{}{}
			reads = append(reads, name)
		}
		return true
	})
	return reads
}

// pipelineReadsOnly reports whether every variable expression reads is
// variable; an expression that reads none (a literal or a parameter only) also
// passes.
func pipelineReadsOnly(expression, variable string) bool {
	only := true
	forEachSemanticExpressionReference(expression, func(name, _ string, _ bool, _ int) bool {
		if name != variable {
			only = false
			return false
		}
		return true
	})
	return only
}

// pipelineEntityLocalProperties reports whether a pattern template's property
// values read only the pattern's own variable, parameters included.
func pipelineEntityLocalProperties(template *pipelineNodeMatchTemplate) bool {
	for _, property := range template.properties {
		if !pipelineReadsOnly(property.expr, template.variable) {
			return false
		}
	}
	return true
}

// pipelineCarriesVariable reports whether a WITH clause carries variable
// unchanged (WITH n, or WITH *), rather than rebinding or dropping it.
func pipelineCarriesVariable(projections []pipelineRowProjection, variable string) bool {
	for _, projection := range projections {
		if projection.alias == variable && strings.TrimSpace(projection.expression) == variable {
			return true
		}
	}
	return false
}
