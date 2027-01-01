package cypher

import (
	"context"
	"errors"

	nornicerrors "github.com/orneryd/nornicdb/pkg/errors"
	"github.com/orneryd/nornicdb/pkg/localization"
)

type pipelineDispatchState uint8

const (
	pipelineDispatchNotApplicable pipelineDispatchState = iota
	pipelineDispatchHandled
	pipelineDispatchParseRejected
	pipelineDispatchFailed
	pipelineDispatchHandledObserved
)

type pipelineDispatchOutcome struct {
	state  pipelineDispatchState
	result *ExecuteResult
	err    error
}

func newPipelineDispatchOutcome(result *ExecuteResult, handled bool, err error) pipelineDispatchOutcome {
	if err != nil {
		state := pipelineDispatchFailed
		if nornicerrors.HasNeo4jStatus(err) {
			if code, _ := nornicerrors.Neo4jStatus(err); code == "Neo.ClientError.Statement.SyntaxError" {
				state = pipelineDispatchParseRejected
			}
		}
		return pipelineDispatchOutcome{state: state, result: result, err: err}
	}
	if handled {
		return pipelineDispatchOutcome{state: pipelineDispatchHandled, result: result}
	}
	return pipelineDispatchOutcome{state: pipelineDispatchNotApplicable}
}

func (outcome pipelineDispatchOutcome) terminal() bool {
	return outcome.state != pipelineDispatchNotApplicable
}

// unlessStopped is outcome, or the cancellation of ctx. What the cancellation stops
// has seen a part of the text or of the graph: a reader may find that its part is no
// Cypher, or nothing for the pipeline, and a traversal gives the rows it has. Once ctx
// is done such a finding or answer says nothing. Everything is stopped somewhere, so
// this is asked once, where the pipeline hands on what became of its statement or
// body. An error with another code or with a cause (a value, the store, a procedure)
// stays.
func (outcome pipelineDispatchOutcome) unlessStopped(ctx context.Context) pipelineDispatchOutcome {
	stopped := ctx.Err()
	if stopped == nil || outcome.err != nil && errors.Is(outcome.err, stopped) {
		return outcome
	}
	if outcome.err != nil && !errorOfTheText(outcome.err) {
		return outcome
	}
	return newPipelineDispatchOutcome(nil, true, stopped)
}

// errorOfTheText reports whether err only says that a text is no Cypher: it has no
// status or that of a syntax error, and this package's own errors down to the last,
// with nothing behind it.
func errorOfTheText(err error) bool {
	if nornicerrors.HasNeo4jStatus(err) {
		if code, _ := nornicerrors.Neo4jStatus(err); code != "Neo.ClientError.Statement.SyntaxError" {
			return false
		}
	}
	for {
		switch own := err.(type) {
		case *SemanticError:
			return true
		case *localization.LocalizedError:
			if own.Cause == nil {
				return true
			}
			err = own.Cause
		case *classifiedCypherError:
			err = own.cause
		default:
			return false
		}
	}
}

func (outcome pipelineDispatchOutcome) handled() bool {
	return outcome.state == pipelineDispatchHandled || outcome.state == pipelineDispatchHandledObserved
}

// newCountReductionOutcome constructs the fused scalar result and records only
// the provenance whose complete execution metrics are owned by the reducer.
func newCountReductionOutcome(count int64, column string, reduction countReductionKind) pipelineDispatchOutcome {
	state := pipelineDispatchHandled
	if reduction.fullyObserved() {
		state = pipelineDispatchHandledObserved
	}
	return pipelineDispatchOutcome{state: state, result: &ExecuteResult{
		Columns: []string{column}, Rows: [][]interface{}{{count}}, Stats: &QueryStats{},
	}}
}
