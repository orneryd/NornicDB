package cypher

import (
	"context"
	"errors"
	"math"
	"runtime"
	"testing"

	cypherfn "github.com/orneryd/nornicdb/pkg/cypher/fn"
	"github.com/orneryd/nornicdb/pkg/math/vector"
	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

// vector.similarity.cosine / .euclidean return Neo4j's scores and raise its
// errors (#907); every expected value is Neo4j 5.26's and 2026.09's.
func TestVectorSimilarityFunctionsMatchNeo4j(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "vector_similarity"))
	ctx := context.Background()
	for query, want := range map[string]interface{}{
		"RETURN vector.similarity.cosine([1, 2, 3], [4, 5, 7])":                     0.9930066466331482,
		"RETURN vector.similarity.cosine([0.3, 0.7], [0.9, 0.1])":                   0.7465062737464905,
		"RETURN vector.similarity.cosine([1, 0], [-1, 0])":                          0.0,
		"RETURN vector.similarity.cosine([1e40, 1], [1, 2])":                        0.7236068248748779,
		"RETURN vector.similarity.euclidean([1, 2, 3], [4, 5, 7])":                  0.02857142873108387,
		"RETURN vector.similarity.euclidean([0.3, 0.7], [0.9, 0.1])":                0.5813953876495361,
		"RETURN vector.similarity.euclidean([0, 0], [0, 0])":                        1.0,
		"RETURN vector.similarity.cosine([1, 0], null)":                             nil,
		"RETURN vector.similarity.euclidean(null, [1])":                             nil,
		"WITH [1.0, 0.0] AS v RETURN vector.similarity.cosine(v, [0.0, 1.0])":       0.5,
		"WITH [toFloat(1), 2.5] AS v RETURN vector.similarity.euclidean(v, [1, 2])": 0.800000011920929,
	} {
		result, err := exec.Execute(ctx, query+" AS s", nil)
		require.NoError(t, err, query)
		require.Equal(t, [][]interface{}{{want}}, result.Rows, query)
	}
	for query, want := range map[string]string{
		"RETURN vector.similarity.cosine([1, 0], [0, 0])":            "Invalid input for 'vector.similarity.cosine()': Argument b is not a valid vector for this similarity function.",
		"RETURN vector.similarity.cosine([0, 0], [1])":               "Invalid input for 'vector.similarity.cosine()': Argument a is not a valid vector for this similarity function.",
		"RETURN vector.similarity.cosine([1, 0], [1])":               "Invalid input for 'vector.similarity.cosine()': The supplied vectors do not have the same number of dimensions.",
		"RETURN vector.similarity.euclidean([1, 0], ['a', 1])":       "Invalid input for 'vector.similarity.euclidean()': Argument b is not a valid vector for this similarity function.",
		"RETURN vector.similarity.cosine([], [])":                    "Invalid input for 'vector.similarity.cosine()': Argument a is not a valid vector for this similarity function.",
		"RETURN vector.similarity.euclidean([], [])":                 "Invalid input for 'vector.similarity.euclidean()': Argument a is not a valid vector for this similarity function.",
		"RETURN vector.similarity.cosine([1, null], [1, 2])":         "Invalid input for 'vector.similarity.cosine()': Argument a is not a valid vector for this similarity function.",
		"RETURN vector.similarity.euclidean([1e40], [1])":            "Invalid input for 'vector.similarity.euclidean()': Argument a is not a valid vector for this similarity function.",
		"WITH {a: 1} AS m RETURN vector.similarity.cosine(m.a, [1])": "Invalid input for function 'vector.similarity.cosine()': Expected LIST<INTEGER | FLOAT>",
	} {
		_, err := exec.Execute(ctx, query+" AS s", nil)
		require.ErrorContains(t, err, want, query)
	}
	_, err := exec.Execute(ctx, "RETURN vector.similarity.cosine([1, 0], [0, 0]) AS s", nil)
	requireStatusCode(t, err, "Neo.ClientError.Statement.ArgumentError")
	_, err = exec.Execute(ctx, "WITH {a: 1} AS m RETURN vector.similarity.cosine(m.a, [1]) AS s", nil)
	requireStatusCode(t, err, "Neo.ClientError.Statement.TypeError")

	// What the compile-time checks keep a statement from reaching.
	failed := errors.New("evaluation failed")
	call := cypherfn.Context{Eval: func(expr string) (interface{}, error) {
		if expr == "fail" {
			return nil, failed
		}
		return []interface{}{1.0, 2.0}, nil
	}}
	cosine := fnVectorSimilarity("cosine")
	_, err = cosine(context.Background(), call, []string{"a"})
	require.Error(t, err, "one argument")
	_, err = cosine(context.Background(), call, []string{"fail", "b"})
	require.ErrorIs(t, err, failed)
	// Stored coordinates of other Go widths read as numbers.
	coordinates, err := similarityVectorArgument(t.Context(), "cosine", "a", "n.e", []interface{}{float32(1.5), 2, int32(3)})
	require.NoError(t, err)
	require.Equal(t, []float64{1.5, 2, 3}, coordinates.double)
	_, err = similarityVectorArgument(t.Context(), "cosine", "a", "n.e", []interface{}{true})
	require.ErrorContains(t, err, "Argument a is not a valid vector")

	// The fast paths and the index procedure score as the function does.
	for _, statement := range []string{
		"CREATE VECTOR INDEX simIdx FOR (n:Sim) ON (n.e) OPTIONS {indexConfig: {`vector.dimensions`: 3, `vector.similarity_function`: 'cosine'}}",
		"CREATE (:Sim {t: 'A', e: [1.0, 0.0, 0.0]}), (:Sim {t: 'B', e: [0.3, 0.7, 0.2]}), (:Sim {t: 'C', e: [-1.0, 0.1, 0.0]})",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	want := [][]interface{}{{"A", 0.9852474927902222}, {"B", 0.7944376468658447}, {"C", 0.027890443801879883}}
	result, err := exec.Execute(ctx, "MATCH (n:Sim) RETURN n.t AS t, vector.similarity.cosine(n.e, [0.9, 0.2, 0.1]) AS s ORDER BY s DESC LIMIT 3", nil)
	require.NoError(t, err)
	require.Equal(t, want, result.Rows)
	result, err = exec.Execute(ctx, "MATCH (n:Sim) RETURN n.t AS t, vector.similarity.cosine(n.e, $q) AS s ORDER BY s ASC LIMIT 3", map[string]interface{}{"q": []float64{0.9, 0.2, 0.1}})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{want[2], want[1], want[0]}, result.Rows)
	// A relationship whose vector isn't valid for the index's similarity (a
	// zero vector, cosine) is no hit.
	for _, statement := range []string{
		"CREATE VECTOR INDEX simRelIdx FOR ()-[r:SIMREL]-() ON (r.e) OPTIONS {indexConfig: {`vector.dimensions`: 2, `vector.similarity_function`: 'cosine'}}",
		"CREATE (:SimEnd)-[:SIMREL {k: 'zero', e: [0.0, 0.0]}]->(:SimEnd), (:SimEnd)-[:SIMREL {k: 'one', e: [1.0, 0.0]}]->(:SimEnd)",
	} {
		_, err := exec.Execute(ctx, statement, nil)
		require.NoError(t, err)
	}
	result, err = exec.Execute(ctx, "CALL db.index.vector.queryRelationships('simRelIdx', 5, [1.0, 0.0]) YIELD relationship, score RETURN relationship.k AS k, score", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"one", 1.0}}, result.Rows)

	result, err = exec.Execute(ctx, "CALL db.index.vector.queryNodes('simIdx', 3, [0.9, 0.2, 0.1]) YIELD node, score RETURN node.t AS t, score ORDER BY score DESC", nil)
	require.NoError(t, err)
	require.Len(t, result.Rows, 3)
	for i, row := range result.Rows {
		require.Equal(t, want[i][0], row[0])
		require.InDelta(t, want[i][1], row[1], 1e-6, "an index score is on Neo4j's scale")
	}
}

// A comparison makes no copy of a stored vector, and turns the list of a parameter into
// numbers once for a statement. The refusals are the same whatever holds the numbers.
func TestVectorSimilarityMakesNoCopyForEachRow(t *testing.T) {
	const width = 1024
	single, double, boxed := make([]float32, width), make([]float64, width), make([]interface{}, width)
	for i := range single {
		single[i] = float32(i%7) - 2.5
		double[i], boxed[i] = float64(single[i]), float64(single[i])
	}
	holders := map[string]interface{}{"single": single, "double": double, "$list": boxed, "VECTOR": CypherVector{Type: VectorFloat32, Floats: double}}
	for _, function := range []string{"cosine", "euclidean"} {
		compare := fnVectorSimilarity(function)
		want, _ := vector.Neo4jCosineSimilarity(double, double) // a little above 1, by rounding
		if function == "euclidean" {
			want = 1
		}
		for a, first := range holders {
			for b, second := range holders {
				statement := withPipelineClausePlans(t.Context())
				call := cypherfn.Context{Eval: func(expr string) (interface{}, error) {
					if expr == a {
						return first, nil
					}
					return second, nil
				}}
				arguments := []string{a, b}
				bytes := func(rows int) uint64 {
					var before, after runtime.MemStats
					runtime.ReadMemStats(&before)
					for range rows {
						score, err := compare(statement, call, arguments)
						if err != nil || score != want {
							t.Fatalf("%s(%s, %s): %v %v", function, a, b, score, err)
						}
					}
					runtime.ReadMemStats(&after)
					return after.TotalAlloc - before.TotalAlloc
				}
				bytes(1)
				require.Less(t, bytes(1000)/1000, uint64(512), "%s(%s, %s): bytes for each row", function, a, b)
				endPipelineClausePlans(statement)
			}
		}
	}
	for name, tc := range map[string]struct {
		a, b []float32
		want string
	}{
		"a is zero":               {[]float32{0, 0}, []float32{1, 2}, "Argument a is not a valid vector"},
		"b is zero":               {[]float32{1, 2}, []float32{0, 0}, "Argument b is not a valid vector"},
		"both are, of two widths": {[]float32{0}, []float32{0, 0}, "Argument a is not a valid vector"},
		"a is empty":              {[]float32{}, []float32{1}, "Argument a is not a valid vector"},
		"b is not finite":         {[]float32{1}, []float32{float32(math.Inf(1))}, "Argument b is not a valid vector"},
		"two widths":              {[]float32{1}, []float32{1, 2}, "do not have the same number of dimensions"},
	} {
		wide := func(single []float32) interface{} {
			out := make([]float64, len(single))
			for i, x := range single {
				out[i] = float64(x)
			}
			return out
		}
		for _, pair := range [][2]interface{}{{tc.a, tc.b}, {wide(tc.a), tc.b}, {tc.a, wide(tc.b)}, {wide(tc.a), wide(tc.b)}} {
			call := cypherfn.Context{Eval: func(expr string) (interface{}, error) {
				return map[string]interface{}{"a": pair[0], "b": pair[1]}[expr], nil
			}}
			_, err := fnVectorSimilarity("cosine")(t.Context(), call, []string{"a", "b"})
			require.ErrorContains(t, err, tc.want, name)
		}
	}
	// A list that is no vector is refused behind an a that is none either.
	call := cypherfn.Context{Eval: func(expr string) (interface{}, error) {
		return map[string]interface{}{"zero": []float32{0}, "one": []float32{1}, "text": "x"}[expr], nil
	}}
	_, err := fnVectorSimilarity("cosine")(t.Context(), call, []string{"zero", "text"})
	require.ErrorContains(t, err, "Argument a is not a valid vector")
	_, err = fnVectorSimilarity("cosine")(t.Context(), call, []string{"one", "text"})
	requireStatusCode(t, err, "Neo.ClientError.Statement.TypeError")

	// Two parameters in one statement are not taken for each other.
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "vector_similarity"))
	result, err := exec.Execute(t.Context(), "UNWIND [1, 2, 3] AS i RETURN vector.similarity.cosine([1, 0], $p) AS p, vector.similarity.cosine([1, 0], $q) AS q, vector.similarity.cosine([1, 0], $all[i % 2]) AS r",
		map[string]interface{}{"p": []interface{}{1.0, 0.0}, "q": []interface{}{-1.0, 0.0}, "all": []interface{}{[]interface{}{1.0, 0.0}, []interface{}{-1.0, 0.0}}})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{1.0, 0.0, 0.0}, {1.0, 0.0, 1.0}, {1.0, 0.0, 0.0}}, result.Rows)
}
