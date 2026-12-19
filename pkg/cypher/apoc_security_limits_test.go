package cypher

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestAPOCSecurityLimitsApplyToCypherCalls(t *testing.T) {
	t.Setenv("NORNICDB_APOC_SECURITY_MAX_COLLECTION_SIZE", "5")
	t.Setenv("NORNICDB_APOC_SECURITY_ALLOW_DYNAMIC_CREATION", "false")
	exec, _ := newTestExecutor(t)
	for _, query := range []string{
		"RETURN apoc.coll.sum(range(1, 100)) AS total",
		"RETURN size(apoc.coll.toSet(range(1, 100))) AS count",
	} {
		_, err := exec.Execute(t.Context(), query, nil)
		require.ErrorContains(t, err, "collection", query)
	}
	_, err := exec.Execute(t.Context(), "RETURN apoc.create.uuid() AS id", nil)
	require.ErrorContains(t, err, "disabled")
	result, err := exec.Execute(t.Context(), "RETURN apoc.coll.sum([1,2,3,4,5]) AS total", nil)
	require.NoError(t, err)
	require.EqualValues(t, 15, result.Rows[0][0])
}
