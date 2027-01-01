package cypher

import (
	"context"
	"fmt"
	"maps"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
)

// A statement that another one runs has readings of its own: here the same text in the
// two versions of the language, whose answers differ.
func TestStatementInsideAStatementReadsItsOwnText(t *testing.T) {
	e := preparationFixture(t, 3)
	const (
		grouping = "WITH {x: 7} AS m RETURN COLLECT { UNWIND [1, 2] AS y RETURN count(*) + m.x AS total } AS totals"
		noRow    = "WITH 1 AS g RETURN COLLECT { UNWIND [] AS y WITH count(*) AS c RETURN c + g AS k } AS totals"
	)
	answers := map[string]interface{}{"CYPHER 25 " + noRow: []interface{}{int64(1)}, "CYPHER 5 " + noRow: []interface{}{}, "CYPHER 25 " + grouping: []interface{}{int64(9)}}
	check := func(ctx context.Context, e *StorageExecutor, answers map[string]interface{}) {
		for range 2 {
			for query, want := range answers {
				result, err := e.Execute(ctx, query, nil)
				if message, fails := want.(string); fails {
					require.ErrorContains(t, err, message, query)
					continue
				}
				require.NoError(t, err, query)
				require.Equal(t, [][]interface{}{{want}}, result.Rows, query)
			}
		}
	}
	check(withPipelineClausePlans(t.Context()), e, answers)
	withError := maps.Clone(answers)
	withError["CYPHER 5 "+grouping] = "implicit grouping"
	check(withPipelineClausePlans(t.Context()), e, withError)
	t.Cleanup(ClearUserProcedures)
	ran := false
	require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "preparation.nested", Signature: "preparation.nested() :: (c :: INTEGER)", Mode: ProcedureModeRead,
		Returns: []ProcedureColumn{{Name: "c", Type: "INTEGER"}}}, func(ctx context.Context, e *StorageExecutor, _ string, _ []interface{}) (*ExecuteResult, error) {
		around := pipelineClausePlansOf(ctx)
		require.NotNil(t, around)
		check(ctx, e, answers)
		require.Same(t, around, pipelineClausePlansOf(ctx), "the statement around goes on with its own")
		ran = true
		return &ExecuteResult{Columns: []string{"c"}, Rows: [][]interface{}{{int64(1)}}}, nil
	}))
	_, err := e.Execute(t.Context(), "CALL preparation.nested() YIELD c RETURN COLLECT { MATCH (f:Stock {n: c}) RETURN f.n } AS l", nil)
	require.NoError(t, err)
	require.True(t, ran)
}

// The readings end with the statement, also where a context of it lives on, and also
// when it fails.
func TestReadingsEndWithTheirStatement(t *testing.T) {
	e := preparationFixture(t, 3)
	var kept context.Context
	t.Cleanup(ClearUserProcedures)
	require.NoError(t, RegisterUserProcedure(ProcedureSpec{Name: "preparation.keeps", Signature: "preparation.keeps() :: (c :: INTEGER)", Mode: ProcedureModeRead,
		Returns: []ProcedureColumn{{Name: "c", Type: "INTEGER"}}}, func(ctx context.Context, _ *StorageExecutor, _ string, _ []interface{}) (*ExecuteResult, error) {
		kept = ctx
		require.NotNil(t, pipelineClausePlansOf(ctx))
		return &ExecuteResult{Columns: []string{"c"}, Rows: [][]interface{}{{int64(0)}}}, nil
	}))
	for statement, fails := range map[string]bool{"RETURN c": false, "RETURN 1 / c AS n": true} {
		_, err := e.Execute(t.Context(), "CALL preparation.keeps() YIELD c "+statement, nil)
		require.Equal(t, fails, err != nil, statement)
		require.Nil(t, pipelineClausePlansOf(kept))
		require.NotNil(t, matchClauseShapeFor(kept, "MATCH (n:Stock)"), "a reader that is late reads for itself")
	}
}

// A reading that the statement keeps stops with the statement, like any other.
func TestKeptReadingsStopWithTheirStatement(t *testing.T) {
	for index, reader := range []string{".readPipelinePatternBindings", ".parseMatchPatternStructure"} {
		e := preparationFixture(t, 3)
		parent, cancel := context.WithCancel(t.Context())
		ctx := &nor293PlanningContext{Context: parent, action: cancel, targetFunction: reader}
		statement := fmt.Sprintf("MATCH (c%[1]d:Stock {n: 1})-[h%[1]d:HAS]->(p%[1]d:Part) WHERE p%[1]d.n = 1 WITH p%[1]d MATCH (d%[1]d:Stock {n: p%[1]d.n}) RETURN d%[1]d.n AS n", index)
		result, err := e.Execute(ctx, statement, nil)
		require.Positive(t, ctx.targetChecks.Load(), "%s never asks whether it goes on", reader)
		require.ErrorIs(t, err, context.Canceled)
		require.Nil(t, result)
		result, err = e.Execute(t.Context(), statement, nil)
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{int64(1)}}, result.Rows)
		cancel()
	}
}

// What a statement keeps of its clauses grows with their number, not with its square:
// the reading of what follows a MATCH refers to the clauses.
func TestReadingsOfALongStatementReferToItsClauses(t *testing.T) {
	e := preparationFixture(t, 3)
	ctx := withPipelineClausePlans(withExpressionFailureSlot(t.Context()))
	prototype, ok := canExecuteAsPipeline(ctx, "MATCH (n:Stock) WHERE n.n = 1 RETURN count(n) AS result")
	require.True(t, ok)
	clauses := make([]pipelineClause, 10001)
	for i := range 10000 {
		clauses[i] = prototype[0]
		clauses[i].text = fmt.Sprintf("MATCH (n%d:Stock) WHERE n%d.n = 1", i, i)
	}
	clauses[10000] = prototype[1]
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for i := range clauseTailLimit + 1 {
		hint := e.pipelineMatchHint(ctx, clauses[i+1:])
		require.Len(t, hint.readTail, 10000-i)
		require.Same(t, &clauses[i+1], &hint.readTail[0])
	}
	runtime.GC()
	runtime.ReadMemStats(&after)
	require.Less(t, int64(after.HeapAlloc)-int64(before.HeapAlloc), int64(1<<20), "v1.5.6 made copies of 163 MB for these, and kept none")
	runtime.KeepAlive(ctx)
	runtime.KeepAlive(clauses)
}
