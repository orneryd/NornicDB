package cypher

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

// Inside a larger expression, a label test and a function that reads no property
// ask for the node's header. A pattern, a subquery, a map and every other use
// ask for the whole node.
func TestHeaderUsesInsideAnExpressionReadNoProperty(t *testing.T) {
	const labels, identity, existence, whole = "labels", "identity", "existence", "whole"
	for _, tc := range []struct {
		expression string
		reads      []string
		properties []string
	}{
		{"n:A", []string{labels}, nil},
		{"(n:A)", []string{labels}, nil},
		{"n : A|B", []string{labels}, nil},
		{"n:!A&(B|C)", []string{labels}, nil},
		{"NOT n:A", []string{labels}, nil},
		{"NOT (n:A) AND m.x = 1", []string{labels}, nil},
		{"(n:A) OR (n:B)", []string{labels}, nil},
		{"n:A AND n.x > 3", []string{labels}, []string{"x"}},
		{"(n:A OR n.y = 1) AND n.x > 3", []string{labels}, []string{"x", "y"}},
		{"'A' IN labels(n)", []string{labels}, nil},
		{"any(l IN labels(n) WHERE l STARTS WITH 'A')", []string{labels}, nil},
		{"CASE WHEN n:A THEN n.x ELSE n.y END", []string{labels}, []string{"x", "y"}},
		{"elementId(n) + n.x", []string{identity}, []string{"x"}},
		{"id(n) % 2 = 0 AND n:A", []string{labels, identity}, nil},
		{"count(n) > 5", []string{existence}, nil},
		{"'n:A' = n.x /* n */", []string{existence}, []string{"x"}},
		{"[l IN labels(n) WHERE l <> n.x | l + n.y]", []string{labels}, []string{"x", "y"}},
		{"none(l IN labels(n) WHERE l = 'A')", []string{labels}, nil},
		{"toString(id(n)) IN $ids", []string{identity}, nil},
		{"(n:A) IS NOT NULL", []string{labels}, nil},
		{"n:A = n.x", []string{labels}, []string{"x"}},
		// Whole nodes.
		{"(n:A)-->()", []string{whole}, nil},
		{"NOT (n:A)-[:R]->()", []string{whole}, nil},
		{"(m)<--(n:A)", []string{whole}, nil},
		{"EXISTS { MATCH (n:A) }", []string{whole}, nil},
		{"EXISTS { MATCH (m) WHERE n:A }", []string{whole}, nil},
		{"size([(n:A)-->(m) | m.x])", []string{whole}, nil},
		{"MATCH (n:A)", []string{whole}, nil},
		{"MATCH (n:A {x: 1})", []string{whole}, nil},
		{"MATCH (n:A WHERE n.x = 1)", []string{whole}, nil},
		{"{kept: n}", []string{whole}, nil},
		{"n:A AND n = m", []string{whole}, nil},
		{"properties(n) = {} AND n:A", []string{whole}, nil},
		{"[n, labels(n)]", []string{whole}, nil},
	} {
		var header nodeHeaderDemand
		properties := nodePropertyDemand(t.Context(), "n", tc.expression, nil, &header)
		var got []string
		switch {
		case properties == nil:
			got = []string{whole}
		case header == nodeHeaderDemand{}:
			got = []string{existence}
		default:
			if header.labels {
				got = append(got, labels)
			}
			if header.identity {
				got = append(got, identity)
			}
			require.False(t, header.keys, tc.expression)
		}
		require.Equal(t, tc.reads, got, tc.expression)
		require.Equal(t, append([]string(nil), tc.properties...), append([]string(nil), properties...), tc.expression)
	}
}

// What an expression reads is kept for other statements, so a cancelled one that may not have read
// it to the end leaves nothing, and reads whole nodes itself.
func TestCancelledStatementKeepsNoReadOfAnExpression(t *testing.T) {
	const expression = "n.onlyInThisTest IS NULL"
	cancelled, cancel := context.WithCancel(t.Context())
	cancel()
	require.Nil(t, nodePropertyDemand(cancelled, "n", expression, nil, nil))
	require.Equal(t, []string{"onlyInThisTest"}, nodePropertyDemand(t.Context(), "n", expression, nil, nil))
}
