package support

import (
	"slices"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSourceDecisions(t *testing.T) {
	a, b, c := Report{"a", "one", false}, Report{"b", "one", false}, Report{"c", "two", false}
	unknown := Report{"x", "", false}
	for _, tc := range []struct {
		name string
		rows []Report
		want Decision
	}{
		{"empty", nil, Decision{}},
		{"copies", []Report{b, a, a, b}, Decision{Supporting: []string{"one"}}},
		{"independent", []Report{c, a, b}, Decision{Eligible: true, Supporting: []string{"one", "two"}}},
		{"unknown", []Report{a, unknown, unknown}, Decision{Review: true, Supporting: []string{"one"}, Unresolved: []string{"x"}}},
		{"extra", []Report{a, c, unknown}, Decision{Eligible: true, Supporting: []string{"one", "two"}, Unresolved: []string{"x"}}},
		{"unattributed objection", []Report{a, c, {"z", "", true}}, Decision{Review: true, Supporting: []string{"one", "two"}, Unresolved: []string{"z"}}},
		{"conflict within origin", []Report{a, c, {"d", "two", true}, {"e", "two", true}}, Decision{Review: true, Supporting: []string{"one", "two"}, Disputing: []string{"two"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 2 {
				d, e := Summarize(tc.rows, 2)
				require.NoError(t, e)
				require.Equal(t, tc.want, d)
				slices.Reverse(tc.rows)
			}
		})
	}
	for _, rows := range [][]Report{{a, {"a", "two", false}}, {{" ", "", false}}, {{"ok", "  ", false}}} {
		_, err := Summarize(rows, 2)
		require.Error(t, err)
	}
	_, err := Summarize(nil, 0)
	require.Error(t, err)
}
