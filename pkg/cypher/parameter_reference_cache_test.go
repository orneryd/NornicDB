package cypher

import (
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestParameterReferenceCacheConcurrentOwners(t *testing.T) {
	raw := []float32{1, 2, 3}
	scalar := withQueryParams(t.Context(), map[string]interface{}{"value": int64(7)})
	parameterRowValues(scalar)
	require.Nil(t, scalar.Value(paramRowsKey).(*queryParamsContext).references, "scalar row conversion must not build reference metadata")
	// Start this cache cold, so row conversion and reference publication race
	// through the same owner instead of testing only already-initialized reads.
	ctx := withQueryParams(t.Context(), map[string]interface{}{"vector": raw})
	type result struct {
		rows       map[string]interface{}
		references *listReferenceSet
	}
	start := make(chan struct{})
	results := make(chan result, 16)
	for i := 0; i < cap(results); i++ {
		go func() { <-start; results <- result{parameterRowValues(ctx), parameterReferenceValues(ctx)} }()
	}
	close(start)
	references := parameterReferenceValues(ctx)
	rows := parameterRowValues(ctx)
	for i := 0; i < cap(results); i++ {
		got := <-results
		require.Equal(t, reflect.ValueOf(rows).Pointer(), reflect.ValueOf(got.rows).Pointer())
		require.Same(t, references, got.references)
	}
	for _, value := range []interface{}{raw, rows["$vector"]} {
		identity, size, _ := listReferenceExtent(value)
		require.True(t, references.contains(identity, size), "raw and converted carriers share the cache")
	}
}

func TestPreparedParameterReferenceCache(t *testing.T) {
	raw := []float32{1, 2}
	converted := []interface{}{float64(1), float64(2)}
	prepared := map[string]interface{}{"$vector": converted}
	ctx := withPreparedParams(t.Context(), map[string]interface{}{"vector": raw}, prepared)
	require.Equal(t, reflect.ValueOf(prepared).Pointer(), reflect.ValueOf(parameterRowValues(ctx)).Pointer())
	references := parameterReferenceValues(ctx)
	identity, size, _ := listReferenceExtent(converted)
	require.True(t, references.contains(identity, size))
	// Nil means the caller prepared no row bindings. It must never trigger a
	// second conversion of the raw parameter graph.
	empty := withPreparedParams(t.Context(), map[string]interface{}{"vector": raw}, nil)
	require.Empty(t, parameterRowValues(empty))
	require.NotContains(t, parameterRowValues(empty), "$vector")
}
