package cypher

import (
	"context"
	"github.com/stretchr/testify/require"
	"testing"
)

func TestGDSFunctionDetectionIgnoresStringLiterals(t *testing.T) {
	for _, q := range []string{
		"RETURN 'gds.graph.project(DISTINCT' AS text",
		"RETURN 1 AS x /* gds.graph.project(DISTINCT */",
		"RETURN {`gds.graph.project`: 1} AS m",
	} {
		t.Run(q, func(t *testing.T) {
			e, _ := newGDSEngineGraph(t, "gdsscan")
			_, err := e.Execute(context.Background(), q, nil)
			require.NoError(t, err)
		})
	}
}

func TestGDSFunctionDetectionReadOnlyValues(t *testing.T) {
	for _, q := range []string{"RETURN 'gds.graph.project' AS text", "RETURN {`gds.graph.project`: 1} AS m", "RETURN 1 AS x /* gds.graph.project */"} {
		t.Run(q, func(t *testing.T) {
			e, _ := newGDSEngineGraph(t, "gdsread")
			ctx := WithPermissionChecker(context.Background(), func(p string) bool { return p == "read" })
			_, err := e.Execute(ctx, q, nil)
			require.NoError(t, err)
		})
	}
}

func TestGDSFunctionDetectionBackquotedCalls(t *testing.T) {
	for _, fn := range []string{"`gds`.`graph`.`project`", "gds.graph.`project`", "gds.`graph`.project", "`gds.graph.project`"} {
		t.Run(fn, func(t *testing.T) {
			gdsFollowUpCatalog(t)
			e, _ := newGDSEngineGraph(t, "gdsescape")
			q := "RETURN " + fn + "('escape',1)"
			ctx := WithPermissionChecker(context.Background(), func(p string) bool { return p == "read" })
			_, err := e.Execute(ctx, q, nil)
			require.Error(t, err)
			_, lookupErr := lookupGraphProjection(t.Context(), "gdsescape", "escape")
			require.Error(t, lookupErr, "a read-only caller cannot create a graph")
		})
	}
}

func TestGDSImportLongToDoubleValidation(t *testing.T) {
	for _, value := range []string{
		"CASE i WHEN 0 THEN [1.5] ELSE [9007199254740993] END",
		"CASE i WHEN 0 THEN 1.5 ELSE 9007199254740993 END",
	} {
		t.Run(value, func(t *testing.T) {
			gdsFollowUpCatalog(t)
			_, run := newGDSEngineGraph(t, "gdslossy")
			q := "UNWIND [0,1] AS i WITH i ORDER BY i RETURN gds.graph.project('lossy',i,null,{sourceNodeProperties:{v:" + value + "},targetNodeProperties:null})"
			_, err := run(q)
			require.Error(t, err, "GDS 2.13.12 refuses lossy Long-to-Double conversion")
		})
	}
}

func TestGDSAggregationRelationshipLongBoundary(t *testing.T) {
	gdsFollowUpCatalog(t)
	_, run := newGDSEngineGraph(t, "gdsrelboundary")
	_, err := run("RETURN gds.graph.project('relboundary',0,1,{relationshipProperties:{w:9007199254740994}})")
	require.Error(t, err, "GDS refuses even exactly representable positive Longs above 2^53")
}

func TestGDSFunctionDetectionCallSpellings(t *testing.T) {
	for _, name := range []string{"gds.graph.project", "GdS.GrApH.PrOjEcT", "`gds`.`graph`.`project`", "gds.graph.`project`", "gds.`graph`.project", "`gds.graph.project`", "gds /* a */ . graph . /* b */ project"} {
		for _, gap := range []string{"", " \n\t", "\u00a0", "/* comment */", "// comment\n"} {
			for _, prefix := range []string{"RETURN ", "CALL ", "CALL /* comment */ "} {
				q := prefix + name + gap + "('g',1)"
				require.True(t, QueryPermissionRequirements(t.Context(), q, RawSource).Write, q)
			}
			require.ErrorContains(t, validateKnownFunctions(t.Context(), "RETURN "+name+gap+"( /* comment */ DISTINCT 'g',1)"), "Invalid use of DISTINCT with function 'project'", name+gap)
			require.NoError(t, validateKnownFunctions(t.Context(), "CALL "+name+gap+"(DISTINCT 'g',1)"))
		}
	}
	for _, q := range []string{"RETURN 'gds.graph.project(DISTINCT'", "RETURN \"gds.graph.project(DISTINCT\"", "RETURN {`gds.graph.project(DISTINCT`:1}", "RETURN 1 /* gds.graph.project(DISTINCT */", "RETURN 1 // gds.graph.project(DISTINCT", "RETURN gds.graph.projectOther AS other", "USE gds.graph.project RETURN 1"} {
		require.False(t, QueryPermissionRequirements(t.Context(), q, RawSource).Write, q)
		require.NoError(t, validateKnownFunctions(t.Context(), q), q)
	}
}

// One list that mixes Longs and Doubles is a Double array before GDS reads it,
// so its Longs round; a relationship value of an aggregation keeps the bound.
func TestGDSAggregationImportRounding(t *testing.T) {
	gdsFollowUpCatalog(t)
	_, run := newGDSEngineGraph(t, "importrounding")
	for list, want := range map[string][]interface{}{
		"[9007199254740993, 1.5]": {9007199254740992.0, 1.5},
		"[1.5, 9007199254740993]": {1.5, 9007199254740992.0},
	} {
		_, err := run("RETURN gds.graph.project('mixed', 0, null, {sourceNodeProperties: {v: " + list + "}, targetNodeProperties: null})")
		require.NoError(t, err, list)
		result, err := run("RETURN gds.util.nodeProperty('mixed', 0, 'v')")
		require.NoError(t, err)
		require.Equal(t, want, result.Rows[0][0], list)
		_, err = run("CALL gds.graph.drop('mixed')")
		require.NoError(t, err)
	}
	_, err := run("UNWIND [1, 2] AS t RETURN gds.graph.project('value', 0, t, {relationshipProperties: {w: 9007199254740993}})")
	require.ErrorContains(t, err, "Cannot safely convert 9007199254740993 into an double value")
}
