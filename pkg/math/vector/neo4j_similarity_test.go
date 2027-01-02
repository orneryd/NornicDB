package vector

import (
	gomath "math"
	"math/rand"
	"testing"

	"github.com/stretchr/testify/require"
)

// Every expected score is Neo4j's (5.26.30 and 2026.09 agree), bit for bit.
func TestNeo4jSimilarityScores(t *testing.T) {
	type pair struct {
		a, b []float64
		want float64
	}
	q := []float64{0.9, 0.2, 0.1}
	for _, c := range []pair{
		{[]float64{1, 2, 3}, []float64{4, 5, 7}, 0.9930066466331482},
		{[]float64{0.3, 0.7}, []float64{0.9, 0.1}, 0.7465062737464905},
		{[]float64{1.1, 2.2, 3.3}, []float64{3.3, 2.2, 1.1}, 0.8571428656578064},
		{[]float64{1, 0, 0}, q, 0.9852474927902222},
		{[]float64{0.3, 0.7, 0.2}, q, 0.7944376468658447},
		{[]float64{-1, 0.1, 0}, q, 0.027890443801879883},
		{[]float64{1, 0}, []float64{-1, 0}, 0},
		{[]float64{1e40, 1}, []float64{1, 2}, 0.7236068248748779},
		// The float32 dot product rounds below -1: max((1 + p) / 2, 0) is 0.
		{[]float64{0.6, -1, -1, -0.7, 0.4}, []float64{-0.6, 1, 1, 0.7, -0.4}, 0},
	} {
		got, ok := Neo4jCosineSimilarity(c.a, c.b)
		require.True(t, ok, "%v %v", c.a, c.b)
		require.Equal(t, c.want, got, "%v %v", c.a, c.b)
	}
	for _, c := range []pair{
		{[]float64{1, 0, 0}, q, 0.9433961510658264},
		{[]float64{0.3, 0.7, 0.2}, q, 0.6172839999198914},
		{[]float64{-1, 0.1, 0}, q, 0.21598272025585175},
		{[]float64{1, 2, 3}, []float64{4, 5, 7}, 0.02857142873108387},
		{[]float64{0.3, 0.7}, []float64{0.9, 0.1}, 0.5813953876495361},
		{[]float64{1.1, 2.2, 3.3}, []float64{3.3, 2.2, 1.1}, 0.09363297373056412},
		{[]float64{0, 0}, []float64{0, 0}, 1},
	} {
		got, ok := Neo4jEuclideanSimilarity(c.a, c.b)
		require.True(t, ok, "%v %v", c.a, c.b)
		require.Equal(t, c.want, got, "%v %v", c.a, c.b)
	}
	// The same scores from float32 coordinates (stored embeddings).
	got, ok := Neo4jCosineSimilarity([]float32{1, 0, 0}, []float32{0.9, 0.2, 0.1})
	require.True(t, ok)
	require.Equal(t, 0.9852474927902222, got)
	got, ok = Neo4jEuclideanSimilarity([]float32{1, 0, 0}, []float32{0.9, 0.2, 0.1})
	require.True(t, ok)
	require.Equal(t, 0.9433961510658264, got)

	// A query prepared once scores as the function does.
	query, ok := NewNeo4jCosineQuery([]float64{0.9, 0.2, 0.1})
	require.True(t, ok)
	got, ok = query.Similarity([]float32{1, 0, 0})
	require.True(t, ok)
	require.Equal(t, 0.9852474927902222, got)
	_, ok = query.Similarity([]float32{1, 0})
	require.False(t, ok, "another length")
	_, ok = query.Similarity([]float32{0, 0, 0})
	require.False(t, ok, "a zero candidate")
	_, ok = NewNeo4jCosineQuery([]float32{0, 0})
	require.False(t, ok, "a zero query")
	_, ok = NewNeo4jCosineQuery([]float32{})
	require.False(t, ok, "an empty query")

	nan, inf := gomath.NaN(), gomath.Inf(1)
	for _, c := range [][2][]float64{
		{{}, {}}, {{1}, {1, 2}}, {{0, 0}, {1, 0}}, {{1, 0}, {0, 0}}, {{nan, 1}, {1, 1}}, {{1, 1}, {inf, 1}},
		{{1e300, 1e300}, {1, 1}}, {{1e-320, 0}, {1, 1}},
	} {
		_, ok := Neo4jCosineSimilarity(c[0], c[1])
		require.False(t, ok, "cosine %v", c)
	}
	for _, c := range [][2][]float64{{{}, {}}, {{1}, {1, 2}}, {{1e40}, {1}}, {{1}, {nan}}} {
		_, ok := Neo4jEuclideanSimilarity(c[0], c[1])
		require.False(t, ok, "euclidean %v", c)
	}
}

// wideCosine and wideEuclidean compute as the functions did when both vectors were first
// turned into double precision and the first one was normalized into a list of its own.
func wideCosine(a, b []float64) (float64, bool) {
	scale := func(v []float64) (float64, bool) {
		var square float64
		for _, x := range v {
			if gomath.IsNaN(x) || gomath.IsInf(x, 0) {
				return 0, false
			}
			square += x * x
		}
		return 1 / gomath.Sqrt(square), square > 0 && !gomath.IsInf(square, 0)
	}
	scaleA, okA := scale(a)
	scaleB, okB := scale(b)
	if len(a) != len(b) || !okA || !okB {
		return 0, false
	}
	normalized := make([]float32, len(a))
	for i, x := range a {
		normalized[i] = float32(x * scaleA)
	}
	var dot float32
	for i, x := range normalized {
		dot = float32(dot + float32(x*float32(b[i]*scaleB)))
	}
	return float64(max(float32(float32(1+dot)/2), 0)), true
}

func wideEuclidean(a, b []float64) (float64, bool) {
	if len(a) == 0 || len(a) != len(b) {
		return 0, false
	}
	var sum float32
	for i := range a {
		x, y := float32(a[i]), float32(b[i])
		if !finite32(x) || !finite32(y) {
			return 0, false
		}
		d := x - y
		sum = float32(sum + float32(d*d))
	}
	return float64(float32(1 / float32(1+sum))), true
}

// A vector is read in the precision that it is held in. The score is that of the vectors
// in double precision, to the last bit, for each pair of precisions.
func TestNeo4jSimilarityReadsEachPrecisionInPlace(t *testing.T) {
	random := rand.New(rand.NewSource(1467))
	coordinate := func(kind int) float32 {
		switch kind {
		case 0:
			return float32(random.NormFloat64())
		case 1:
			return float32(random.NormFloat64() * 1e-22) // its square is hardly a number
		case 2:
			return float32(random.NormFloat64() * 1e18)
		case 3:
			return float32(random.Intn(3) - 1)
		case 4:
			return 0
		}
		return []float32{0, float32(gomath.NaN()), float32(gomath.Inf(1)), float32(gomath.Inf(-1)), gomath.MaxFloat32, gomath.SmallestNonzeroFloat32, 1, 2}[random.Intn(8)]
	}
	scored, refused := 0, 0
	same := func(want float64, wantOK bool, got float64, ok bool) {
		t.Helper()
		require.Equal(t, wantOK, ok)
		if ok {
			scored++
			require.Equal(t, gomath.Float64bits(want), gomath.Float64bits(got))
		} else {
			refused++
		}
	}
	for range 4000 {
		size := []int{0, 1, 2, 3, 7, 64, 1024}[random.Intn(7)]
		make2 := func(size int) (single []float32, double []float64) {
			kind := random.Intn(6)
			single, double = make([]float32, size), make([]float64, size)
			for i := range single {
				single[i] = coordinate(kind)
				double[i] = float64(single[i])
			}
			return single, double
		}
		otherSize := size
		if random.Intn(8) == 0 {
			otherSize++
		}
		single, double := make2(size)
		otherSingle, otherDouble := make2(otherSize)
		want, wantOK := wideCosine(double, otherDouble)
		got, ok := Neo4jCosineSimilarity(single, otherSingle)
		same(want, wantOK, got, ok)
		got, ok = Neo4jCosineSimilarity(single, otherDouble)
		same(want, wantOK, got, ok)
		got, ok = Neo4jCosineSimilarity(double, otherSingle)
		same(want, wantOK, got, ok)
		got, ok = Neo4jCosineSimilarity(double, otherDouble)
		same(want, wantOK, got, ok)
		want, wantOK = wideEuclidean(double, otherDouble)
		got, ok = Neo4jEuclideanSimilarity(single, otherSingle)
		same(want, wantOK, got, ok)
		got, ok = Neo4jEuclideanSimilarity(single, otherDouble)
		same(want, wantOK, got, ok)
		got, ok = Neo4jEuclideanSimilarity(double, otherSingle)
		same(want, wantOK, got, ok)
		got, ok = Neo4jEuclideanSimilarity(double, otherDouble)
		same(want, wantOK, got, ok)
		// Doubles that no single precision holds.
		for i := range double {
			double[i] += random.NormFloat64() * 1e-9
		}
		want, wantOK = wideCosine(double, otherDouble)
		got, ok = Neo4jCosineSimilarity(double, otherSingle)
		same(want, wantOK, got, ok)
	}
	require.Greater(t, scored, 10000)
	require.Greater(t, refused, 3000)
	a, b := []float32{1, 2, 3}, []float64{3, 2, 1}
	require.Zero(t, testing.AllocsPerRun(100, func() {
		_, _ = Neo4jCosineSimilarity(a, b)
		_, _ = Neo4jEuclideanSimilarity(b, a)
	}))
}
