package impact

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestWithdrawalAndReinstatement(t *testing.T) {
	deps := map[string][]string{"visit": {"alarm"}, "notify": {"alarm", "site"}, "dispatch": {"visit", "notify", "visit"}, "payroll": {"staff"}}
	claims := map[string]bool{"alarm": true, "site": true, "staff": true}
	for _, allowed := range []bool{true, false, true} {
		claims["alarm"] = allowed
		claims["site"] = allowed
		got, e := Evaluate(claims, deps)
		require.NoError(t, e)
		want := map[string][]string{"visit": nil, "notify": nil, "dispatch": nil, "payroll": nil}
		if !allowed {
			want["visit"] = []string{"alarm"}
			want["notify"] = []string{"alarm", "site"}
			want["dispatch"] = []string{"alarm", "site"}
		}
		require.Equal(t, want, got)
	}
}
func TestIncompleteOrCyclicGraph(t *testing.T) {
	for _, deps := range []map[string][]string{{"a": {"a"}}, {"a": {"b"}, "b": {"a"}, "c": {"src"}}, {"a": {"missing"}}, {"a": {}}, {"src": {"src"}}, {"": {"src"}}} {
		d, e := Evaluate(map[string]bool{"src": true}, deps)
		require.Error(t, e)
		require.Nil(t, d)
	}
	_, err := Evaluate(map[string]bool{" ": true}, nil)
	require.Error(t, err)
}
