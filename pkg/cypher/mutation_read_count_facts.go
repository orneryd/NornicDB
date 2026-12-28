package cypher

import (
	"context"
	"strings"
	"unsafe"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	"github.com/orneryd/nornicdb/pkg/storage"
)

// A COUNT/EXISTS actually evaluated by a SET RHS is already a terminal value
// use. No scalar/row identity transfer is needed for this producer. It retains
// the phase before evaluation and uses the same canonical evaluator at the
// statement's comparison cut, including the evaluator's ordinary fast paths.
type mutationDerivedCountRead struct {
	run        *mutationDerivedRun
	phase      *storage.MutationReadPhase
	properties []string
	kind, body string
	input      pipelineRow
	value      any
}

func captureMutationDerivedCount(ctx context.Context, kind, body string, values map[string]interface{}) (*mutationDerivedCountRead, error) {
	run, _ := ctx.Value(mutationDerivedRunKey{}).(*mutationDerivedRun)
	frame, observed := mutationReadUseFrameOf(ctx)
	origin := rowExpressionOrigin(values)
	if run == nil || !observed || frame.owner != run.uses || !origin.had || (kind != "COUNT" && kind != "EXISTS") {
		return nil, nil
	}
	var clause pipelineClause
	found := false
	at := frame.clauseStart + origin.previous
	for _, candidate := range run.clauses {
		start, end := candidate.syntax.Span()
		if start <= at && at < end && frame.containsClause(start, end) && candidate.kind == pipelineClauseSet {
			clause, found = candidate, true
			break
		}
	}
	if !found {
		return nil, nil
	}
	var syntax cypherantlr.SyntaxNode
	clause.syntax.Walk(func(node cypherantlr.SyntaxNode) func() {
		start, _ := node.Span()
		if start == at && ((kind == "COUNT" && node.Rule() == cypherantlr.CypherParserRULE_countSubquery) || (kind == "EXISTS" && node.Rule() == cypherantlr.CypherParserRULE_subqueryExist)) {
			syntax = node
		}
		return nil
	})
	if !syntax.Valid() {
		return nil, nil
	}
	safe := mutationDerivedReadSafe(ctx, syntax)
	if !safe {
		return nil, nil
	}
	first, last := syntax.Span()
	needed := func(name string) bool {
		for _, use := range run.program.uses {
			if use.name != name || use.start < first || use.end > last || use.binding == 0 {
				continue
			}
			for _, binding := range run.program.bindings {
				if binding.id == use.binding && (binding.start < first || binding.end > last) {
					return true
				}
			}
		}
		return false
	}
	bytes := int64(unsafe.Sizeof(mutationDerivedCountRead{})) + valueSlotBytes + mapHeaderBytes + int64(len(body))
	for name, value := range values {
		if !needed(name) {
			continue
		}
		switch value.(type) {
		case nil, bool, int, int64, float64, string:
		default:
			if run.inputOrigin(ctx, name, value, first, last) == nil {
				return nil, nil
			}
		}
		bytes += stringHeaderBytes + valueSlotBytes + mapEntryBytes
		if run.inputOrigin(ctx, name, value, first, last) == nil {
			bytes += estimateValueBytes(value)
		}
	}
	if err := run.memory.grow(bytes); err != nil {
		return nil, err
	}
	input := make(pipelineRow)
	for name, value := range values {
		if needed(name) {
			if origin := run.inputOrigin(ctx, name, value, first, last); origin != nil {
				input[name] = origin
			} else {
				input[name] = value
			}
		}
	}
	phase, properties, err := run.capturePhase(ctx, clause, first, last)
	if err != nil {
		return nil, err
	}
	return &mutationDerivedCountRead{run: run, phase: phase, properties: properties, kind: kind, body: strings.Clone(body), input: input}, nil
}

func (read *mutationDerivedCountRead) finish(value any, handled bool, err error) {
	if err != nil || !handled {
		read.close()
		return
	}
	read.value = value
	read.run.counts = append(read.run.counts, read)
}

func (read *mutationDerivedCountRead) compare(ctx context.Context, run *mutationDerivedRun, comparison *storage.MutationReadComparison) error {
	return run.executor.withMutationReadComparisonPhase(ctx, comparison, read.phase, func(inner context.Context, executor *StorageExecutor) error {
		bytes := mapHeaderBytes + int64(len(read.input))*(stringHeaderBytes+valueSlotBytes+mapEntryBytes)
		if err := run.memory.grow(bytes); err != nil {
			return err
		}
		defer run.memory.give(bytes)
		var bodies int64
		input := make(pipelineRow, len(read.input))
		defer func() { clear(input); run.memory.give(bodies) }()
		for name, value := range read.input {
			value, body, err := run.inputValue(inner, executor, value, read.properties)
			bodies += body
			if err != nil {
				return err
			}
			input[name] = value
		}
		actual, handled, err := executor.rowSubqueryValue(inner, read.kind, read.body, input)
		if err != nil {
			return err
		}
		if !handled {
			return storage.ErrConflict
		}
		if equal, numeric := cypherNumericEquality(actual, read.value); numeric {
			if !equal {
				return storage.ErrConflict
			}
		} else if !cypherValueEquals(actual, read.value) {
			return storage.ErrConflict
		}
		return nil
	})
}

func (read *mutationDerivedCountRead) close() {
	if read.phase != nil {
		read.phase.Close()
		read.phase = nil
	}
	read.run = nil
	read.input, read.properties = nil, nil
	read.value = nil
	read.body = ""
}

// Native read-only storage does not make an external procedure effect-free.
// Reject procedure calls and nested writes by retained grammar identity before
// any expression is admitted for a second evaluation.
func mutationDerivedReadSafe(ctx context.Context, syntax cypherantlr.SyntaxNode) bool {
	safe := true
	syntax.Walk(func(node cypherantlr.SyntaxNode) func() {
		switch node.Rule() {
		case cypherantlr.CypherParserRULE_functionInvocation:
			safe = safe && chainConjunctIsStable(ctx, node.Code())
		case cypherantlr.CypherParserRULE_callSubquery,
			cypherantlr.CypherParserRULE_queryCallSt,
			cypherantlr.CypherParserRULE_standaloneCall,
			cypherantlr.CypherParserRULE_foreachSt,
			cypherantlr.CypherParserRULE_createSt,
			cypherantlr.CypherParserRULE_setSt,
			cypherantlr.CypherParserRULE_mergeSt,
			cypherantlr.CypherParserRULE_deleteSt,
			cypherantlr.CypherParserRULE_removeSt:
			safe = false
		}
		return nil
	})
	return safe
}
