package cypher

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// An equality with an expression that begins with a property (n.q % 3 = 0) is not one
// with a property of that name. The scan asked each node for a property called "q % 3"
// and found none, without a label always, with a label when there was a LIMIT.
func TestEqualityOfAnExpressionFindsItsNodes(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{
		"UNWIND range(1, 60) AS i CREATE (:X {q: i, s: 'a' + toString(i % 3), at: date({year: 2020 + i % 4, month: 1, day: 1}), l: [i % 5, i], `q % 3`: 7})",
		"CREATE INDEX FOR (n:X) ON (n.q)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	for condition, rows := range map[string]int{
		"n.q = 5": 1, "n.q % 3 = 0": 20, "0 = n.q % 3": 20, "n.q % $m = 0": 20, "n.q + 1 = 5": 1, "n.q * 2 = 10": 1, "n.q / 10 = 2": 10, "(n.q % 3) = 0": 20,
		"n.at.year = 2021": 15, "n.l[0] = 1": 12, "n.s + 'x' = 'a1x'": 20, "n.`q % 3` = 7": 60, "n.q % 3 = 0 AND n.q > 30": 10, "coalesce(n.q % 3, 5) = 0": 20,
	} {
		for _, statement := range []string{
			"MATCH (n:X) WHERE @ RETURN n.q", "MATCH (n:X) WHERE @ RETURN n.q LIMIT 100", "MATCH (n) WHERE @ RETURN n.q", "MATCH (n) WHERE @ RETURN n.q LIMIT 100",
			"OPTIONAL MATCH (n:X) WHERE @ RETURN n.q LIMIT 100", "MATCH (n:X) WHERE @ WITH n LIMIT 100 RETURN n.q", "MATCH (n:X) WHERE @ RETURN n.q ORDER BY n.q LIMIT 100",
		} {
			statement = strings.Replace(statement, "@", condition, 1)
			result, err := exec.Execute(t.Context(), statement, map[string]interface{}{"m": int64(3)})
			require.NoError(t, err, statement)
			require.Len(t, result.Rows, rows, statement)
		}
	}
	for expression, property := range map[string]string{"n.q": "q", " n . q ": "q", "n.`q % 3`": "q % 3", "n.q % 3": "", "n.at.year": "", "n.l[0]": "", "m.q": "", "n.": ""} {
		read, direct := parseVariableProperty(expression, "n")
		require.Equal(t, property != "", direct, expression)
		require.Equal(t, property, read, expression)
	}
}

// Both scans ask the one function which stored value a condition demands of every node.
// The labelled one passes on only strings, the storage compares them undecoded.
func TestBothScansDemandTheSameStoredValue(t *testing.T) {
	exec, ctx := newUnitExecutor(t)
	ctx = withQueryParams(ctx, map[string]interface{}{"s": "x", "i": int64(5), "none": nil})
	ctx = withValueBindings(ctx, map[string]interface{}{"row": map[string]interface{}{"key": "bound"}, "$s": "x", "$i": int64(5), "$none": nil})
	for _, test := range []struct {
		condition string
		property  string // "" demands nothing
		value     interface{}
	}{
		{"n.s = 'x'", "s", "x"}, {"'x' = n.s", "s", "x"}, {"(n.s = 'x')", "s", "x"}, {"n.s = $s", "s", "x"}, {"n.q = $i", "q", int64(5)}, {"n.q = 5", "q", int64(5)},
		{"n.s = row.key", "s", "bound"}, {"n.id = 'x'", "id", "x"}, {"n.s = $none", "s", nil},
		{"coalesce(n.s, 'y') = 'x'", "s", "x"}, {"coalesce(n.s, 'x') = 'x'", "", nil}, {"coalesce(n.q % 3, 0) = 2", "", nil}, {"coalesce(n.s, null) = 'x'", "", nil},
		{"n.has_embedding = false", "", nil}, {"n.has_embedding = 'x'", "", nil}, {"coalesce(n.has_embedding, true) = false", "", nil},
		{"n.q % 3 = 0", "", nil}, {"n.s + 'y' = 'xy'", "", nil}, {"n.at.year = 2026", "", nil}, {"n.l[0] = 'x'", "", nil}, {"toLower(n.s) = 'x'", "", nil},
		{"n.s = n.t", "", nil}, {"n.s = m.t", "", nil}, {"n.s <> 'x'", "", nil}, {"n.s > 'x'", "", nil}, {"NOT n.s = 'x'", "", nil}, {"n.s = 'x' OR n.q = 1", "", nil}, {"m.s = 'x'", "", nil},
		{"n.g = toInteger(rand() * 6)", "", nil}, {"n.s = randomUUID()", "", nil}, {"n.s = toString(1 / 0)", "", nil},
	} {
		required := map[string]interface{}{}
		if test.property != "" {
			required[test.property] = test.value
		}
		require.Equal(t, required, exec.scanRequiredProperties(ctx, nil, "n", test.condition), test.condition)
		label := exec.requiredLabelEquality(ctx, "n", test.condition)
		if _, text := test.value.(string); text {
			require.Equal(t, required, label, test.condition)
		} else {
			require.Empty(t, label, test.condition)
		}
	}
}

// A property that is computed when it is read, and one that not every node has, in each
// place where a LIMIT lets the read test the condition.
func TestLimitWithAPropertyThatIsNotStored(t *testing.T) {
	exec := NewStorageExecutor(storage.NewNamespacedEngine(newTestMemoryEngine(t), "test"))
	for _, statement := range []string{
		"UNWIND range(1, 40) AS i CREATE (n:X {q: i, g: i % 2})-[:R]->(:Y {q: i}) WITH n, i WHERE i > 20 SET n.id = 'n' + toString(i)", "CREATE INDEX FOR (n:X) ON (n.q)",
	} {
		_, err := exec.Execute(t.Context(), statement, nil)
		require.NoError(t, err, statement)
	}
	params := map[string]interface{}{"f": false, "id": "n30", "none": "n1"}
	for condition, all := range map[string]int{"n.has_embedding = false": 40, "n.has_embedding = $f": 40, "n.has_embedding = true": 0, "n.id = 'n30'": 1, "n.id = $id": 1, "n.id = $none": 0} {
		for _, statement := range []string{
			"MATCH (n:X) WHERE @ RETURN n.q", "MATCH (n) WHERE n.g IS NOT NULL AND @ RETURN n.q", "MATCH (n:X) WHERE @ RETURN n.q LIMIT 5", "MATCH (n) WHERE n.g IS NOT NULL AND @ RETURN n.q LIMIT 5", "MATCH (n:X) WHERE @ RETURN n LIMIT 5",
			"MATCH (n:X) WHERE @ WITH n LIMIT 5 RETURN n.q", "MATCH (n:X) WITH n LIMIT 40 WHERE @ RETURN n.q", "MATCH (n:X) WHERE n.q > 0 AND @ RETURN n.q LIMIT 5", "MATCH (n:X) WHERE n.q > 0 AND @ RETURN n.q ORDER BY n.q LIMIT 5",
			"MATCH (n:X) WHERE n.q > 0 AND @ RETURN n.q ORDER BY n.q SKIP 1 LIMIT 5", "MATCH (n:X)-[:R]->(m) WHERE @ RETURN m.q LIMIT 5", "MATCH (n:X)-[:R]->(m:Y) WHERE m.q > 0 AND @ RETURN m.q LIMIT 5", "MATCH (n:X WHERE @) RETURN n.q LIMIT 5",
			"MATCH (y:Y {q: 1}) OPTIONAL MATCH (n:X) WHERE @ WITH n LIMIT 5 WHERE n IS NOT NULL RETURN n.q",
		} {
			rows := all
			if strings.Contains(statement, "SKIP 1") {
				rows = max(0, rows-1)
			}
			if strings.Contains(statement, "LIMIT 5") {
				rows = min(rows, 5)
			}
			statement = strings.Replace(statement, "@", condition, 1)
			result, err := exec.Execute(t.Context(), statement, params)
			require.NoError(t, err, statement)
			require.Len(t, result.Rows, rows, statement)
		}
	}
	// A value that is another one at each call is asked for each node.
	for range 5 {
		_, err := exec.Execute(t.Context(), "MATCH (n:X) SET n.t = 1", nil)
		require.NoError(t, err)
		result, err := exec.Execute(t.Context(), "UNWIND range(1, 50) AS i MATCH (n) WHERE n.g = toInteger(rand() * 2) RETURN n.q", nil)
		require.NoError(t, err)
		require.InDelta(t, 1000, len(result.Rows), 200) // 50 times half of 40
	}
}
