package cypher

import (
	"context"
	"sync"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
	"github.com/stretchr/testify/require"
)

func TestN152653MembershipUsesCurrentParameterAndRow(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "membership-current")
	for _, node := range []*storage.Node{
		{ID: "a", Labels: []string{"MembershipItem"}, Properties: map[string]interface{}{"key": "a", "items": []interface{}{"a"}}},
		{ID: "b", Labels: []string{"MembershipItem"}, Properties: map[string]interface{}{"key": "b", "items": []interface{}{"b"}}},
		{ID: "c", Labels: []string{"MembershipItem"}, Properties: map[string]interface{}{"key": "c", "items": []interface{}{"a", nil}}},
	} {
		_, err := store.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	ctx := context.Background()
	params := map[string]interface{}{"keys": []interface{}{"a", "missing"}}
	query := "MATCH (n:MembershipItem) WHERE n.key IN $keys RETURN n.key AS key ORDER BY key"
	result, err := executor.Execute(ctx, query, params)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}}, result.Rows)

	// A reused query plan must not keep the previous execution's index.
	params["keys"] = []interface{}{"b", "c"}
	result, err = executor.Execute(ctx, query, params)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"b"}, {"c"}}, result.Rows)
	shared := []interface{}{"a"}
	params["keys"] = shared
	result, err = executor.Execute(ctx, query, params)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}}, result.Rows)
	shared[0] = "b"
	result, err = executor.Execute(ctx, query, params)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"b"}}, result.Rows)

	// A row-owned right side must not be indexed from the first row.
	result, err = executor.Execute(ctx, "MATCH (n:MembershipItem) WHERE n.key IN n.items RETURN n.key AS key ORDER BY key", nil)
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}, {"b"}}, result.Rows)

	result, err = executor.Execute(ctx, "MATCH (n:MembershipItem) WITH n WHERE n.key IN $keys RETURN n.key AS key ORDER BY key", map[string]interface{}{"keys": []interface{}{"a", "c"}})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}, {"c"}}, result.Rows)
	result, err = executor.Execute(ctx, "MATCH (a:MembershipItem {key: 'a'}) MATCH (n:MembershipItem) WHERE n.key IN $keys RETURN n.key AS key ORDER BY key", map[string]interface{}{"keys": []interface{}{"a", "c"}})
	require.NoError(t, err)
	require.Equal(t, [][]interface{}{{"a"}, {"c"}}, result.Rows)
	require.NoError(t, store.CreateEdge(ctx, &storage.Edge{ID: "ab", StartNode: "a", EndNode: "b", Type: "MEMBERSHIP_LINK", Properties: map[string]interface{}{"key": "b"}}))
	for _, tc := range []struct {
		predicate string
		keys      []interface{}
		want      int64
	}{
		{"r.key IN $keys", []interface{}{"b"}, 1},
		{"NOT r.key IN $keys", []interface{}{"a"}, 1},
		{"NOT r.key IN $keys", []interface{}{"b"}, 0},
		{"NOT r.key IN $keys", []interface{}{"a", nil}, 0},
	} {
		result, err = executor.Execute(ctx, "MATCH (a:MembershipItem {key: 'a'})-[r:MEMBERSHIP_LINK]->(b) WHERE "+tc.predicate+" RETURN count(r) AS c", map[string]interface{}{"keys": tc.keys})
		require.NoError(t, err)
		require.Equal(t, [][]interface{}{{tc.want}}, result.Rows)
	}
}

func TestN152653PreparedNodeMembershipConcurrentScopes(t *testing.T) {
	executor := &StorageExecutor{}
	node := &storage.Node{ID: "one", Properties: map[string]interface{}{"key": "one"}}
	var workers sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		workers.Add(1)
		go func(worker int) {
			defer workers.Done()
			keys := []interface{}{"other"}
			if worker%2 == 0 {
				keys[0] = "one"
			}
			ctx := withQueryParams(context.Background(), map[string]interface{}{"keys": keys})
			predicate := executor.compileNodeWherePredicate(ctx, "n", "n.key IN $keys")
			for iteration := 0; iteration < 32; iteration++ {
				if got, want := predicate.holds(executor, ctx, node), worker%2 == 0; got != want {
					t.Errorf("worker %d iteration %d: got %t, want %t", worker, iteration, got, want)
					return
				}
			}
		}(worker)
	}
	workers.Wait()
}

func TestN152653NumericAndNegatedMembership(t *testing.T) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(t), "membership-numbers")
	for _, node := range []*storage.Node{
		{ID: "integer", Labels: []string{"MembershipNumber"}, Properties: map[string]interface{}{"value": int64(1)}},
		{ID: "fraction", Labels: []string{"MembershipNumber"}, Properties: map[string]interface{}{"value": float64(1.5)}},
		{ID: "large", Labels: []string{"MembershipNumber"}, Properties: map[string]interface{}{"value": int64(9007199254740993)}},
		{ID: "missing", Labels: []string{"MembershipNumber"}},
	} {
		_, err := store.CreateNode(t.Context(), node)
		require.NoError(t, err)
	}
	executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, tc := range []struct {
		name, predicate string
		list            []interface{}
		want            int64
	}{
		{"integer", "n.value IN $list", []interface{}{int64(1), int64(2)}, 1},
		{"float", "n.value IN $list", []interface{}{float64(1.5), float64(2.5)}, 1},
		{"mixed numbers", "n.value IN $list", []interface{}{int64(1), float64(1.5)}, 2},
		{"exact large integer", "n.value IN $list", []interface{}{int64(9007199254740993)}, 1},
		{"precision boundary", "n.value IN $list", []interface{}{float64(9007199254740992)}, 0},
		{"unknown negation", "NOT n.value IN $list", []interface{}{int64(1), nil}, 0},
		{"unknown float negation", "NOT n.value IN $list", []interface{}{float64(1.5), nil}, 0},
		{"negation", "NOT n.value IN $list", []interface{}{int64(1), int64(2)}, 2},
		{"negation under conjunction", "n.value IS NOT NULL AND NOT n.value IN $list", []interface{}{int64(1), int64(2)}, 2},
		{"empty negation", "NOT n.value IN $list", []interface{}{}, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			result, err := executor.Execute(t.Context(), "MATCH (n:MembershipNumber) WHERE "+tc.predicate+" RETURN count(n) AS c", map[string]interface{}{"list": tc.list})
			require.NoError(t, err)
			require.Equal(t, [][]interface{}{{tc.want}}, result.Rows)
		})
	}
}
