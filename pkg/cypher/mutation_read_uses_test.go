package cypher

import (
	"context"
	"errors"
	"strings"
	"testing"
	"unsafe"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestMutationReadUsesCanonicalWithEvaluation(t *testing.T) {
	for _, cell := range []struct {
		expression string
		names      []string
	}{
		{"coalesce(n.score, m.score) AS answer", []string{"n"}},
		{"n.score AS first, n.score AS second", []string{"n", "n"}},
		{"1 AS answer", nil},
	} {
		t.Run(cell.expression, func(t *testing.T) {
			exec := NewStorageExecutor(newTestMemoryEngine(t))
			query := "MATCH (n), (m) WITH " + cell.expression + " RETURN *"
			clauses, ok := canExecuteAsPipeline(t.Context(), query)
			require.True(t, ok)
			ctx, err := exec.bindPipelineProgram(t.Context(), clauses, nil)
			require.NoError(t, err)
			program := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
			var observed []mutationReadUse
			owner := &mutationReadUseOwner{program: program, receive: func(_ context.Context, use mutationReadUse, _ any) error {
				observed = append(observed, use)
				return nil
			}}
			defer owner.close()
			row := pipelineRow{"n": &storage.Node{Properties: map[string]any{"score": int64(15)}}, "m": &storage.Node{Properties: map[string]any{"score": int64(99)}}}
			for invocation := uint64(1); invocation <= 2; invocation++ {
				observed = nil
				run, err := owner.invocation(ctx, clauses[1])
				require.NoError(t, err)
				rows, handled := exec.pipelineApplyWith(run, []pipelineRow{row}, clauses[1], nil, true)
				require.True(t, handled)
				require.Len(t, rows, 1)
				require.Len(t, observed, len(cell.names))
				for i, use := range observed {
					require.Same(t, program, use.program)
					require.Equal(t, invocation, use.invocation)
					found := false
					for _, compiled := range program.uses {
						if compiled.binding == use.binding && compiled.start == use.start && compiled.end == use.end {
							require.Equal(t, cell.names[i], compiled.name)
							found = true
						}
					}
					require.True(t, found)
					if i > 0 {
						require.NotEqual(t, observed[i-1].start, use.start, "equal expressions keep separate actual source uses")
					}
				}
				_, leaked := row[rowExpressionOriginKey]
				require.False(t, leaked)
			}
		})
	}
}

func TestMutationReadUseOwnerFailureAndClose(t *testing.T) {
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	clauses, ok := canExecuteAsPipeline(t.Context(), "MATCH (n) WITH n.score AS score RETURN score")
	require.True(t, ok)
	ctx, err := exec.bindPipelineProgram(t.Context(), clauses, nil)
	require.NoError(t, err)
	failure := errors.New("use receiver failed")
	calls := 0
	owner := &mutationReadUseOwner{program: ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram), receive: func(context.Context, mutationReadUse, any) error { calls++; return failure }}
	defer owner.close()
	run, err := owner.invocation(ctx, clauses[1])
	require.NoError(t, err)
	row := pipelineRow{"n": &storage.Node{Properties: map[string]any{"score": int64(15)}}}
	_, handled := exec.pipelineApplyWith(run, []pipelineRow{row}, clauses[1], nil, true)
	require.False(t, handled)
	require.Equal(t, 1, calls)
	_, err = owner.invocation(ctx, clauses[1])
	require.ErrorIs(t, err, failure)
	owner.close()
	owner.close()
	require.Nil(t, owner.program)
	require.Nil(t, owner.receive)
	require.Nil(t, owner.programs.programs)
}

func TestMutationReadUsesCanonicalSetEvaluation(t *testing.T) {
	for _, cell := range []struct {
		clause string
		uses   int
	}{
		{"SET n.out = n.score", 1},
		{"SET n.out = n.score, n.other = n.score", 2},
		{"SET n.out = coalesce(n.score, m.score)", 1},
	} {
		t.Run(cell.clause, func(t *testing.T) {
			for _, refuse := range []bool{false, true} {
				label := "accepted"
				if refuse {
					label = "receiver_failure"
				}
				t.Run(label, func(t *testing.T) {
					store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "test")
					exec := NewStorageExecutor(store)
					_, err := store.CreateNode(t.Context(), &storage.Node{ID: "n", Properties: map[string]any{"score": int64(15)}})
					require.NoError(t, err)
					node, err := store.GetNode(t.Context(), "n")
					require.NoError(t, err)
					query := "MATCH (n), (m) " + cell.clause + " RETURN n"
					clauses, ok := canExecuteAsPipeline(t.Context(), query)
					require.True(t, ok)
					ctx, err := exec.bindPipelineProgram(t.Context(), clauses, nil)
					require.NoError(t, err)
					program := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
					failure := errors.New("SET read receiver failed")
					var observed []mutationReadUse
					owner := &mutationReadUseOwner{program: program, receive: func(_ context.Context, use mutationReadUse, value any) error {
						observed = append(observed, use)
						readNode, ok := value.(*storage.Node)
						require.True(t, ok)
						require.Equal(t, node.ID, readNode.ID)
						require.Equal(t, int64(15), readNode.Properties["score"])
						if refuse {
							return failure
						}
						return nil
					}}
					defer owner.close()
					run, err := owner.invocation(ctx, clauses[1])
					require.NoError(t, err)
					row := pipelineRow{"n": node, "m": &storage.Node{Properties: map[string]any{"score": int64(99)}}}
					_, handled, err := exec.pipelineApplySet(run, []pipelineRow{row}, clauses[1].text)
					if refuse {
						require.ErrorIs(t, err, failure)
						require.Len(t, observed, 1)
						_, nextErr := owner.invocation(ctx, clauses[1])
						require.ErrorIs(t, nextErr, failure)
					} else {
						require.NoError(t, err)
						require.True(t, handled)
						require.Len(t, observed, cell.uses)
					}
					for i, use := range observed {
						require.Same(t, program, use.program)
						require.Equal(t, uint64(1), use.invocation)
						matched := false
						for _, compiled := range program.uses {
							if compiled.start == use.start && compiled.end == use.end && compiled.binding == use.binding {
								require.Equal(t, "n", compiled.name)
								matched = true
							}
						}
						require.True(t, matched)
						if i > 0 {
							require.NotEqual(t, observed[i-1].start, use.start)
						}
					}
					stored, err := store.GetNode(t.Context(), "n")
					require.NoError(t, err)
					if refuse {
						require.NotContains(t, stored.Properties, "out", "receiver failure must precede mutation publication")
						require.NotContains(t, stored.Properties, "other")
					} else {
						require.Equal(t, int64(15), stored.Properties["out"])
						if cell.uses == 2 {
							require.Equal(t, int64(15), stored.Properties["other"])
						}
					}
					_, leaked := row[rowExpressionOriginKey]
					require.False(t, leaked)
				})
			}
		})
	}
}

func TestMutationReadSetOriginRequiresAdmittedWindow(t *testing.T) {
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	query := "MATCH (n) SET n.out = n.score RETURN n"
	clauses, ok := canExecuteAsPipeline(t.Context(), query)
	require.True(t, ok)
	ctx, err := exec.bindPipelineProgram(t.Context(), clauses, nil)
	require.NoError(t, err)
	calls := 0
	owner := &mutationReadUseOwner{program: ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram), receive: func(context.Context, mutationReadUse, any) error { calls++; return nil }}
	defer owner.close()
	run, err := owner.invocation(ctx, clauses[1])
	require.NoError(t, err)
	expression := readSetAssignment(pipelineClauseBodyPart(clauses[1].text, "SET")).right
	nodes := map[string]*storage.Node{"n": {Properties: map[string]any{"score": int64(15)}}}
	value, err := exec.evaluateSetExpressionWithContext(run, expression, nodes, nil)
	require.NoError(t, err)
	require.Equal(t, int64(15), value)
	require.Equal(t, 1, calls)
	// Equal text without its place, or with another one, has no provenance. Never
	// search for its contents or make up a read occurrence from the supplied entity.
	for _, start := range []int{unplacedExpression, 0, expression.start - 1, expression.start + 1, len(clauses[1].text), len(clauses[1].text) + 1} {
		_, err = exec.evaluateSetExpressionWithContext(run, expressionFragment{text: expression.text, start: start}, nodes, nil)
		require.Error(t, err, start)
		require.Equal(t, 1, calls)
	}
	owner.close()
	_, err = exec.evaluateSetExpressionWithContext(run, expression, nodes, nil)
	require.Error(t, err)
	require.Equal(t, 1, calls)
}

// The compiler cache and the runtime syntax can retain equal source text in
// different backing allocations. Origins belong to the admitted runtime clause.
func TestMutationReadSetOriginUsesRuntimeClauseBacking(t *testing.T) {
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	query := "MATCH (n) SET n.runtimeBacking = n.score RETURN n"
	clauses, ok := canExecuteAsPipeline(t.Context(), query)
	require.True(t, ok)
	ctx, err := exec.bindPipelineProgram(t.Context(), clauses, nil)
	require.NoError(t, err)
	program := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
	// A second canonical parse at the raw-source admission boundary avoids
	// the accepted-source cache entry without changing source text or spans.
	syntax, err := cypherantlr.ParseSyntax(ctx, strings.Clone(query), cypherantlr.StatementEntry, false, cypherantlr.RawSource)
	require.NoError(t, err)
	require.Equal(t, program.syntax.Source(), syntax.Source())
	require.False(t, unsafe.StringData(program.syntax.Source()) == unsafe.StringData(syntax.Source()))
	body := queryBodyFromSyntax(statementSyntaxQuery(syntax))
	require.Len(t, body.branches, 1)
	require.Len(t, body.branches[0].clauses, 3)
	source := body.branches[0].clauses[1]
	actual := source.pipelineClause
	actual.syntax = source.syntax
	var uses []mutationReadUse
	owner := &mutationReadUseOwner{program: program, receive: func(_ context.Context, use mutationReadUse, _ any) error {
		uses = append(uses, use)
		return nil
	}}
	defer owner.close()
	run, err := owner.invocation(ctx, actual)
	require.NoError(t, err)
	expression := readSetAssignment(pipelineClauseBodyPart(actual.text, "SET")).right
	value, err := exec.evaluateSetExpressionWithContext(run, expression, map[string]*storage.Node{"n": {Properties: map[string]any{"score": int64(19)}}}, nil)
	require.NoError(t, err)
	require.Equal(t, int64(19), value)
	require.Len(t, uses, 1)
	require.Same(t, program, uses[0].program)
	require.Equal(t, uint64(1), uses[0].invocation)
	var matched bool
	for _, use := range program.uses {
		if use.binding == uses[0].binding && use.start == uses[0].start && use.end == uses[0].end {
			require.Equal(t, "n", use.name)
			matched = true
		}
	}
	require.True(t, matched)
}

func TestMutationReadUsesDoNotClaimForeignProgram(t *testing.T) {
	exec := NewStorageExecutor(newTestMemoryEngine(t))
	outer, ok := canExecuteAsPipeline(t.Context(), "MATCH (n) WITH n.score AS score RETURN score")
	require.True(t, ok)
	ctx, err := exec.bindPipelineProgram(t.Context(), outer, nil)
	require.NoError(t, err)
	program := ctx.Value(boundStatementProgramKey{}).(*boundStatementProgram)
	calls := 0
	owner := &mutationReadUseOwner{program: program, receive: func(context.Context, mutationReadUse, any) error { calls++; return nil }}
	defer owner.close()
	run, err := owner.invocation(ctx, outer[1])
	require.NoError(t, err)
	inner, ok := canExecuteAsPipeline(run, "MATCH (n) WITH n.score AS score RETURN 0")
	require.True(t, ok)
	nested, err := exec.bindPipelineProgram(run, inner, nil)
	require.NoError(t, err)
	require.False(t, program == nested.Value(boundStatementProgramKey{}).(*boundStatementProgram))
	outerStart, outerEnd := outer[1].syntax.Span()
	innerStart, innerEnd := inner[1].syntax.Span()
	require.Equal(t, outerStart, innerStart)
	require.Equal(t, outerEnd, innerEnd)
	row := pipelineRow{"n": &storage.Node{Properties: map[string]any{"score": int64(23)}}}
	rows, handled := exec.pipelineApplyWith(nested, []pipelineRow{row}, inner[1], nil, true)
	require.True(t, handled)
	require.Equal(t, int64(23), rows[0]["score"])
	require.Zero(t, calls, "inherited outer frame cannot claim a foreign program's equal-span read")
	rows, handled = exec.pipelineApplyWith(run, []pipelineRow{row}, outer[1], nil, true)
	require.True(t, handled)
	require.Equal(t, int64(23), rows[0]["score"])
	require.Equal(t, 1, calls, "the original invocation remains active")
}
