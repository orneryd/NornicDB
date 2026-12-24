package cypher

import (
	"context"
	"maps"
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
// A direct WITH alias carries the entity's admission to the alias: the guard
// records the original criterion names and the row binding each name maps to
// at the mutation clause, so a renamed target re-checks the same pattern and
// predicate against its current locked image.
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
	// variable is the node binding the pattern admitted.
	variable string
	// predicate is a MATCH WHERE, WITH WHERE or FILTER predicate that
	// admitted the row.
	predicate string
	// reads are the variables predicate reads.
	reads []string
	// bindings maps a name used by the criterion (the pattern's variable or
	// one of the predicate's reads) to the row binding that holds its value
	// after direct WITH aliases. Nil means every name is bound unchanged.
	bindings map[string]string
}

func (part pipelineWriteGuardPart) boundName(name string) string {
	if part.bindings != nil {
		if bound, ok := part.bindings[name]; ok {
			return bound
		}
	}
	return name
}

// renamed maps every criterion name currently bound to from onto to. The
// original criterion text stays intact; only the row bindings that evaluate it
// move with the direct WITH alias.
func (part pipelineWriteGuardPart) renamed(renames map[string]string) pipelineWriteGuardPart {
	if len(renames) == 0 {
		return part
	}
	needs := false
	if part.pattern != "" && part.variable != "" {
		if _, ok := renames[part.boundName(part.variable)]; ok {
			needs = true
		}
	}
	for _, read := range part.reads {
		if _, ok := renames[part.boundName(read)]; ok {
			needs = true
			break
		}
	}
	if !needs {
		return part
	}
	bindings := make(map[string]string, len(part.bindings)+len(renames))
	for original, bound := range part.bindings {
		bindings[original] = bound
	}
	if part.pattern != "" && part.variable != "" {
		bound := part.boundName(part.variable)
		if renamed, ok := renames[bound]; ok {
			bindings[part.variable] = renamed
		}
	}
	for _, read := range part.reads {
		bound := part.boundName(read)
		if renamed, ok := renames[bound]; ok {
			bindings[read] = renamed
			continue
		}
	}
	part.bindings = bindings
	return part
}

// readsVariable reports whether the part's predicate reads variable, so the
// committed image of that variable is what decides whether it still holds.
func (part pipelineWriteGuardPart) readsVariable(variable string) bool {
	for _, name := range part.reads {
		if part.boundName(name) == variable {
			return true
		}
	}
	return false
}

// bindingsHeld reports whether every row binding the criterion reads is
// present in the row that reaches the mutation.
func (part pipelineWriteGuardPart) bindingsHeld(row pipelineRow) bool {
	return pipelineGuardBindingsHeld(row, part.reads, part.bindings)
}

// evaluationRow presents the criterion's original variable names bound to the
// row bindings a direct WITH alias moved them to. Non-aliased criteria borrow
// row itself and allocate nothing.
func (part pipelineWriteGuardPart) evaluationRow(row pipelineRow) pipelineRow {
	if len(part.bindings) == 0 {
		return row
	}
	var out pipelineRow
	for original, bound := range part.bindings {
		if original == bound {
			continue
		}
		value, found := row[bound]
		if !found {
			continue
		}
		if out == nil {
			out = make(pipelineRow, len(row)+len(part.bindings))
			for name, existing := range row {
				out[name] = existing
			}
		}
		out[original] = value
	}
	if out == nil {
		return row
	}
	return out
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
	guards := make(pipelineWriteGuards)
	addPattern := func(variable, pattern string, reads []string) {
		if variable == "" {
			return
		}
		guards[variable] = append(guards[variable], pipelineWriteGuardPart{pattern: pattern, variable: variable, reads: reads})
	}
	// addPredicate records that predicate admitted the rows of every written
	// variable still carrying its own admission here, and of every binding
	// the predicate reads so a later direct WITH alias can carry the same
	// criterion to the renamed target. A variable the clause binds for the
	// first time cannot appear in the predicate, so the check at re-check
	// time skips it.
	addPredicate := func(table pipelineWriteGuards, predicate string) {
		if strings.TrimSpace(predicate) == "" {
			return
		}
		reads := pipelinePredicateReads(predicate)
		part := pipelineWriteGuardPart{predicate: predicate, reads: reads}
		seen := make(map[string]struct{}, len(targets)+len(reads))
		for _, target := range targets {
			if _, duplicate := seen[target]; duplicate {
				continue
			}
			seen[target] = struct{}{}
			table[target] = append(table[target], part)
		}
		for _, name := range reads {
			if _, duplicate := seen[name]; duplicate {
				continue
			}
			seen[name] = struct{}{}
			table[name] = append(table[name], part)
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
				addPattern(template.variable, part, pipelinePatternPropertyReads(template))
			}
			addPredicate(guards, where)
		case pipelineClauseWith:
			// A WITH replaces the bindings it does not carry, so an earlier
			// guard stops describing a dropped variable then. A direct alias
			// carries its source binding's criteria to the new name, remapping
			// the criterion names to the row bindings that survive. Its WHERE
			// filters the rows it hands on.
			plan, supported := parsePipelineRowWith(ctx, clause)
			if !supported {
				guards = make(pipelineWriteGuards)
				addPredicate(guards, plan.where)
				continue
			}
			next := make(pipelineWriteGuards, len(guards)+len(plan.projections))
			renames := make(map[string]string, len(plan.projections))
			// A criterion keeps the values it originally read. A computed
			// projection with the same spelling is a new binding, not proof
			// that the original scalar or entity survived the horizon.
			if !plan.star {
				for _, parts := range guards {
					for _, part := range parts {
						for _, read := range part.reads {
							name := part.boundName(read)
							renames[name] = "\x00dropped:" + name
						}
					}
				}
			}
			for _, projection := range plan.projections {
				renames[projection.alias] = "\x00dropped:" + projection.alias
			}
			for _, projection := range plan.projections {
				if source := simpleSemanticIdentifier(projection.expression); source != "" {
					renames[source] = projection.alias
				}
			}
			if plan.star {
				for name, parts := range guards {
					transformed := make([]pipelineWriteGuardPart, len(parts))
					for index, part := range parts {
						transformed[index] = part.renamed(renames)
					}
					next[name] = transformed
				}
			}
			for _, projection := range plan.projections {
				alias := projection.alias
				source := simpleSemanticIdentifier(projection.expression)
				delete(next, alias)
				if source == "" {
					continue
				}
				parts, ok := guards[source]
				if !ok {
					continue
				}
				// One source can survive under several aliases. Its own
				// criterion must resolve through this target alias, regardless
				// of which sibling projection happened to appear last.
				bindingRenames := renames
				if renames[source] != alias {
					bindingRenames = maps.Clone(renames)
					bindingRenames[source] = alias
				}
				transformed := make([]pipelineWriteGuardPart, len(parts))
				for index, part := range parts {
					transformed[index] = part.renamed(bindingRenames)
				}
				next[alias] = transformed
			}
			guards = next
			addPredicate(guards, plan.where)
		case pipelineClauseLet, pipelineClauseUnwind:
			// LET and UNWIND bind new values to their aliases.
			if clause.kind == pipelineClauseLet {
				projections, err := parsePipelineLet(clause.text)
				if err != nil {
					guards = make(pipelineWriteGuards)
					continue
				}
				for _, projection := range projections {
					delete(guards, projection.alias)
				}
				continue
			}
			body, found := splitUnwindBody(ctx, clause.text)
			if !found {
				guards = make(pipelineWriteGuards)
				continue
			}
			delete(guards, body.variableWritten)
		case pipelineClauseFilter:
			addPredicate(guards, pipelineFilterExpression(clause.text))
		case pipelineClauseCreate, pipelineClauseMerge:
			// CREATE and MERGE reuse already-bound entities. They cannot replace
			// those bindings, so their admission survives to a following write.
		case pipelineClauseLoadCSV:
			// These bind what their pattern or row defines: the binding is not
			// the one an earlier guard admitted.
			for name := range guards {
				if referencesVariable(clause.text, name) {
					delete(guards, name)
				}
			}
		case pipelineClauseSet, pipelineClauseRemove, pipelineClauseDelete, pipelineClauseForeach:
			// These change values or remove entities, not which binding a row
			// carries.
		default:
			// OPTIONAL MATCH filters its own binding, and a CALL or a clause
			// the analysis does not read can replace the row's variables.
			guards = make(pipelineWriteGuards)
		}
	}
	result := make(pipelineWriteGuards, len(targets))
	for _, target := range targets {
		if parts := guards[target]; len(parts) != 0 {
			result[target] = parts
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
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
				if !part.bindingsHeld(row) {
					return false, nil
				}
				template := e.pipelineNodeMatchTemplateFor(ctx, "MATCH "+part.pattern)
				pattern, usable, err := template.node(ctx, e, part.evaluationRow(row))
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
				if !part.bindingsHeld(row) {
					return false, nil
				}
				holds := e.evaluateRowPredicate(ctx, part.predicate, map[string]interface{}(part.evaluationRow(row)))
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

// pipelineGuardBindingsHeld reports whether every variable the predicate reads
// is bound in the row that reaches the mutation.
func pipelineGuardBindingsHeld(row pipelineRow, reads []string, mappings ...map[string]string) bool {
	for _, name := range reads {
		if len(mappings) != 0 {
			if bound, mapped := mappings[0][name]; mapped {
				name = bound
			}
		}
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

// pipelinePatternPropertyReads lists the row variables a single-node MATCH
// pattern's property expressions read, in first-appearance order. Parameters
// are not row bindings and do not appear.
func pipelinePatternPropertyReads(template *pipelineNodeMatchTemplate) []string {
	if len(template.properties) == 0 {
		return nil
	}
	var reads []string
	seen := make(map[string]struct{})
	for _, property := range template.properties {
		forEachSemanticExpressionReference(property.expr, func(name, _ string, _ bool, _ int) bool {
			if _, duplicate := seen[name]; !duplicate {
				seen[name] = struct{}{}
				reads = append(reads, name)
			}
			return true
		})
	}
	return reads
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
