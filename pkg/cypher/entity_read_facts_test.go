package cypher

import (
	"context"
	"slices"
	"testing"

	cypherantlr "github.com/orneryd/nornicdb/pkg/cypher/antlr"
	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/stretchr/testify/require"
)

// What a function reads of an entity is said in one place, for the scan that loads the
// entity and for the plan of what a write rests on. A function that only one of them
// knows, or of which they say different things, fails here.
func TestScanAndReadPlanAgreeOnWhatAFunctionReads(t *testing.T) {
	ensureBuiltInProceduresRegistered()
	names := cypherfn.RegisteredNames()
	require.Greater(t, len(names), 80)
	for name := range pipelineStructuralReads {
		names = append(names, name)
	}
	for name := range handingOnCalls {
		_, registered := cypherfn.InputImageOf(name)
		require.False(t, registered, "%s is registered: its declaration says what it reads", name)
		names = append(names, name)
	}
	for name := range numberCalls {
		names = append(names, name)
	}
	names = append(names, "count", "exists", "no_such_function")
	slices.Sort(names)
	read := 0
	for _, name := range slices.Compact(names) {
		call := name + "(n)"
		clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), "MATCH (n:N) CREATE (:C {v: "+call+"})")
		if !ok || len(clauses) != 2 || !clauses[0].syntax.Valid() || len(syntaxCallNames(clauses[1].syntax)) != 1 {
			// A name of the engine's own, which no text can have.
			require.Contains(t, []string{dynamicLabelTestFunction, dynamicLabelPredicateFunction, interpolateFunction, mapFromPairsFunction, acyclicPathFunction, pathSelectorFunction, repeatableElementsFunction}, name)
			continue
		}
		read++
		var header nodeHeaderDemand
		loads := parsePipelineNodePredicateProperties(t.Context(), "n", call, nil, &header)
		plan := "nothing"
		for _, read := range mutationReadPlanFor(clauses[0].syntax).reads {
			switch at := read.at; {
			case at < len("MATCH (n:N) "):
			case read.kind == mutationReadWhole:
				plan = "the whole entity"
			case read.kind == mutationReadLabels && plan == "nothing":
				plan = "its labels"
			default:
				t.Errorf("%s: the plan reads %+v", call, read)
			}
		}
		scan := "nothing"
		_, handsOn := handingOnCalls[name]
		_, number := numberCalls[name]
		switch {
		case handsOn, number, name == "exists", callHandsOnArgument(name), structuralReadOf(name) == pipelineStructuralCardinality:
			// The scan loads what is handed on as the value it is. The plan reads it
			// where the text uses it, and what only counts or takes numbers reads nothing.
		case loads == nil, header.keys:
			scan = "the whole entity"
		case header.labels && name != "type":
			scan = "its labels"
		}
		require.Equal(t, scan, plan, "what %s reads, by the scan and by the plan", call)
	}
	require.Greater(t, read, 80)
}

func syntaxCallNames(node cypherantlr.SyntaxNode) (names []string) {
	node.Walk(func(node cypherantlr.SyntaxNode) func() {
		if node.Rule() == cypherantlr.CypherParserRULE_functionInvocation {
			names = append(names, syntaxCallName(node))
		}
		return nil
	})
	return names
}

// A key in brackets names the same property for both.
func TestScanAndReadPlanAgreeOnTheKeyInBrackets(t *testing.T) {
	for key, want := range map[string][]string{"'x'": {"x"}, `"x"`: {"x"}, " 'x' ": {"x"}, "'a b'": {"a b"}, `'it\'s'`: {"it's"}, "$key": nil, "'x' + 'y'": nil} {
		text := "n[" + key + "]"
		require.Equal(t, want, parsePipelineNodePredicateProperties(t.Context(), "n", text, nil), text)
		clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), "MATCH (n) CREATE (:C {v: "+text+"})")
		require.True(t, ok, text)
		var got []string
		whole := false
		for _, read := range mutationReadPlanFor(clauses[0].syntax).reads {
			whole = whole || read.kind == mutationReadWhole
			if read.kind == mutationReadProperty {
				got = append(got, read.name)
			}
		}
		require.Equal(t, want == nil, whole, text)
		require.Equal(t, want, got, text)
	}
}

// A function that is registered again can read something else: the plan of a text that
// was read before is made anew.
func TestReadPlanFollowsTheRegistrationOfAFunction(t *testing.T) {
	const name = "mutation_plan_registration"
	reads := func(image cypherfn.InputImage) (kinds []mutationReadKind) {
		cypherfn.Register(name, func(context.Context, cypherfn.Context, []string) (interface{}, error) { return nil, nil }, cypherfn.OpaqueReads, image)
		clauses, ok := splitPipelineClausesAllowingProcedureCalls(t.Context(), "MATCH (n) CREATE (:C {v: "+name+"(n)})")
		require.True(t, ok)
		for _, read := range mutationReadPlanFor(clauses[0].syntax).reads {
			kinds = append(kinds, read.kind)
		}
		return kinds
	}
	require.Equal(t, []mutationReadKind{mutationReadLabels}, reads(cypherfn.HeaderInputImage))
	require.Equal(t, []mutationReadKind{mutationReadWhole}, reads(cypherfn.ArgumentInputImage))
	require.Equal(t, []mutationReadKind{mutationReadLabels}, reads(cypherfn.HeaderInputImage))
}
