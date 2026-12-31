package cypher

import (
	"context"
	"github.com/orneryd/nornicdb/internal/cyphertext"
	"strings"
)

// mergeNodeWrites is what a statement writes to the nodes its MERGE clauses
// match: the variables named by its SET and REMOVE items, by its MERGE ON
// MATCH SET items, by an ON CREATE SET item of a variable the MERGE didn't
// bind itself, and by its DELETE items. A clause the reader can't see into
// (FOREACH, an opaque or writing CALL) writes every variable. A write
// through a possible alias is also conservative.
//
// A MERGE of a node the statement writes takes the node's key lock even when
// the node exists (prepareMergeKeys), so concurrent MERGE writers of one node
// wait for each other as in Neo4j instead of failing at commit because both
// wrote it from the same snapshot (NOR-117). A MERGE of a node the statement
// only reads keeps matching without the lock.
type mergeNodeWrites struct {
	variables map[string]struct{}
	all       bool
}

type mergeNodeWritesKey struct{}

// writes reports whether the statement writes the node variable binds.
func (w *mergeNodeWrites) writes(variable string) bool {
	if w == nil || variable == "" {
		return false
	}
	if w.all {
		return true
	}
	_, found := w.variables[variable]
	return found
}

func (w *mergeNodeWrites) add(variable string, renamed bool) {
	if variable == "" || renamed {
		w.all = true
		return
	}
	if w.variables == nil {
		w.variables = make(map[string]struct{})
	}
	w.variables[variable] = struct{}{}
}

func (w *mergeNodeWrites) addSetItems(items []string, renamed bool, except map[string]struct{}, carried []projectionItemSource) {
	for _, item := range items {
		if strings.TrimSpace(item) == "" {
			continue
		}
		target, _, operator, _ := splitSetAssignment(item)
		if _, own := except[target]; own && target != "" {
			continue
		}
		if operator == "" {
			target = ""
		}
		// WITH r, item AS edge keeps r bound to the same entity. Only a
		// directly projected identifier proves that a SET target did not
		// change identity. Expressions and aliases retain full locking.
		uncertain := renamed
		for _, projection := range carried {
			if projection.as < 0 && projection.expression == target && cyphertext.IsIdentifier(target) {
				uncertain = false
				break
			}
		}
		w.add(target, uncertain)
	}
}

// withMergeNodeWrites returns ctx carrying what clauses write
// merged with what the enclosing statement writes, so a
// MERGE in a subquery or FOREACH body sees the writes around it too.
func withMergeNodeWrites(ctx context.Context, clauses []pipelineClause) context.Context {
	writes := clauseTailFor(ctx, clauses).mergeWrites(ctx)
	if outer := mergeNodeWritesFromContext(ctx); outer != nil {
		own := writes
		writes = &mergeNodeWrites{all: own.all || outer.all}
		for _, some := range [...]*mergeNodeWrites{own, outer} {
			for variable := range some.variables {
				writes.add(variable, false)
			}
		}
	}
	return context.WithValue(ctx, mergeNodeWritesKey{}, writes)
}

// mergeWrites is what the clauses write by themselves, which callers only read.
func (t *clauseTail) mergeWrites(ctx context.Context) *mergeNodeWrites {
	return t.nodeWrites.get(ctx, func() *mergeNodeWrites { return readMergeNodeWrites(ctx, t.clauses) })
}

func readMergeNodeWrites(ctx context.Context, clauses []pipelineClause) *mergeNodeWrites {
	writes := &mergeNodeWrites{}
	renamed := false
	var carried []projectionItemSource
	for _, clause := range clauses {
		if clause.kind != pipelineClauseSet {
			carried = nil
		}
		switch clause.kind {
		case pipelineClauseSet:
			writes.addSetItems(splitSetAssignments(pipelineClauseBody(clause.text, "SET")), renamed, nil, carried)
		case pipelineClauseRemove:
			items, err := parseRemoveItems(expressionPart(pipelineClauseBody(clause.text, "REMOVE")))
			if err != nil {
				writes.all = true
				continue
			}
			for _, item := range items {
				writes.add(item.variable, renamed)
			}
		case pipelineClauseMerge:
			actions := mergeActionsFor(ctx, clause.text)
			bound := make(map[string]struct{})
			eachPatternElement(actions.pattern, func(opener byte, element string) {
				if opener == '(' {
					bound[nodePatternStructure(element[1:len(element)-1]).variable] = struct{}{}
				}
			})
			writes.addSetItems(mergeActionAssignments(actions.onMatch), renamed, nil, nil)
			// The MERGE that creates a node holds its key already.
			writes.addSetItems(mergeActionAssignments(actions.onCreate), renamed, bound, nil)
		case pipelineClauseDelete:
			body := pipelineClauseBody(pipelineClauseBody(clause.text, "DETACH"), "DELETE")
			for _, item := range splitTopLevelComma(body) {
				if item = strings.TrimSpace(item); !cyphertext.IsIdentifier(item) {
					item = ""
				}
				writes.add(item, renamed)
			}
		case pipelineClauseWith:
			// Do not carry proof past another binding or across scopes.
			if !renamed && containsKeywordOutsideStrings(ctx, clause.text, "AS") {
				carried = projectionItemsFromSyntax(clause.syntax)
				renamed = true
			}
		case pipelineClauseLet:
			renamed = true
		case pipelineClauseCallSubquery:
			effects, err := executionClauseEffects(ctx, clause)
			if err != nil || effects.opaqueReads || !effects.writes.empty() {
				writes.all = true
			}
			// A read can return a node under a new name. A later write
			// may therefore still require any of the original locks.
			renamed = true
		case pipelineClauseForeach:
			writes.all = true
		case pipelineClauseCall:
			name, err := extractProcedureName(ctx, clause.text)
			procedure, found := globalProcedureRegistry.Get(name)
			if err != nil || !found || procedure.Spec.writes() {
				writes.all = true
			}
		}
	}
	return writes
}

func mergeNodeWritesFromContext(ctx context.Context) *mergeNodeWrites {
	writes, _ := ctx.Value(mergeNodeWritesKey{}).(*mergeNodeWrites)
	return writes
}
