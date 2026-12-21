package cypher

import (
	"context"
	"strconv"
	"testing"

	"github.com/orneryd/nornicdb/pkg/storage"
)

// BenchmarkN152653RelationshipMembership compares a list predicate with an
// equivalent map-key lookup through the public query executor.
func BenchmarkN152653RelationshipMembership(b *testing.B) {
	for _, size := range []int{1024, 4096} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "membership-bench")
			for _, node := range []*storage.Node{
				{ID: "hub", Labels: []string{"MembershipHub"}, Properties: map[string]interface{}{"id": "hub"}},
				{ID: "target", Labels: []string{"MembershipTarget"}},
			} {
				if _, err := store.CreateNode(b.Context(), node); err != nil {
					b.Fatal(err)
				}
			}
			ids := make([]interface{}, size)
			keys := make(map[string]interface{}, size)
			numbers := make([]interface{}, size)
			fractions := make([]interface{}, size)
			for index := 0; index < size; index++ {
				id := "link-" + strconv.Itoa(index)
				ids[index] = id
				keys[id] = true
				numbers[index] = int64(index)
				fractions[index] = float64(index) + 0.5
				if _, err := store.CreateNode(b.Context(), &storage.Node{ID: storage.NodeID("item-" + id), Labels: []string{"MembershipItem"}, Properties: map[string]interface{}{"id": id, "number": int64(index), "fraction": float64(index) + 0.5}}); err != nil {
					b.Fatal(err)
				}
				if err := store.CreateEdge(b.Context(), &storage.Edge{ID: storage.EdgeID(id), StartNode: "hub", EndNode: "target", Type: "MEMBERSHIP_LINK", Properties: map[string]interface{}{"id": id, "number": int64(index), "fraction": float64(index) + 0.5}}); err != nil {
					b.Fatal(err)
				}
			}
			executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
			for _, tc := range []struct {
				name, query string
				want        int64
			}{
				{"list", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE r.id IN $ids RETURN count(r) AS c", int64(size)},
				{"map", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE $keys[r.id] IS NOT NULL RETURN count(r) AS c", int64(size)},
				{"number", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE r.number IN $numbers RETURN count(r) AS c", int64(size)},
				{"fraction", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE r.fraction IN $fractions RETURN count(r) AS c", int64(size)},
				{"not_list", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE NOT r.id IN $ids RETURN count(r) AS c", 0},
				{"not_number", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE NOT r.number IN $numbers RETURN count(r) AS c", 0},
				{"node_list", "MATCH (n:MembershipItem) WHERE n.id IN $ids RETURN count(n) AS c", int64(size)},
				{"with_list", "MATCH (n:MembershipItem) WITH n WHERE n.id IN $ids RETURN count(n) AS c", int64(size)},
				{"second_match", "MATCH (a:MembershipHub {id: 'hub'}) MATCH (n:MembershipItem) WHERE n.id IN $ids RETURN count(n) AS c", int64(size)},
				{"node_number", "MATCH (n:MembershipItem) WHERE n.number IN $numbers RETURN count(n) AS c", int64(size)},
			} {
				b.Run(tc.name, func(b *testing.B) {
					params := map[string]interface{}{"ids": ids, "keys": keys, "numbers": numbers, "fractions": fractions}
					ctx := context.Background()
					b.ReportAllocs()
					b.ResetTimer()
					for iteration := 0; iteration < b.N; iteration++ {
						result, err := executor.Execute(ctx, tc.query, params)
						if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != tc.want {
							b.Fatalf("result=%v, error=%v", result, err)
						}
					}
				})
			}
		})
	}
}

func BenchmarkN152653OneRowLargeList(b *testing.B) {
	store := storage.NewNamespacedEngine(newTestMemoryEngine(b), "membership-one-row")
	for _, node := range []*storage.Node{
		{ID: "hub", Labels: []string{"MembershipHub"}, Properties: map[string]interface{}{"id": "hub"}},
		{ID: "target", Labels: []string{"MembershipItem"}, Properties: map[string]interface{}{"id": "present"}},
	} {
		if _, err := store.CreateNode(b.Context(), node); err != nil {
			b.Fatal(err)
		}
	}
	if err := store.CreateEdge(b.Context(), &storage.Edge{ID: "link", StartNode: "hub", EndNode: "target", Type: "MEMBERSHIP_LINK", Properties: map[string]interface{}{"id": "present"}}); err != nil {
		b.Fatal(err)
	}
	ids := make([]interface{}, 4096)
	ids[0] = "present"
	for index := 1; index < len(ids); index++ {
		ids[index] = "missing-" + strconv.Itoa(index)
	}
	executor := NewStorageExecutor(store, QueryCachePolicy{MaxEntries: 0, TTL: 0})
	for _, tc := range []struct{ name, query string }{
		{"node", "MATCH (n:MembershipItem) WHERE n.id IN $ids RETURN count(n) AS c"},
		{"with", "MATCH (n:MembershipItem) WITH n WHERE n.id IN $ids RETURN count(n) AS c"},
		{"relationship", "MATCH (a:MembershipHub {id: 'hub'})-[r:MEMBERSHIP_LINK]->() WHERE r.id IN $ids RETURN count(r) AS c"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			for iteration := 0; iteration < b.N; iteration++ {
				result, err := executor.Execute(context.Background(), tc.query, map[string]interface{}{"ids": ids})
				if err != nil || len(result.Rows) != 1 || result.Rows[0][0] != int64(1) {
					b.Fatalf("result=%v, error=%v", result, err)
				}
			}
		})
	}
}
