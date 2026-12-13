package storage

import (
	"context"
	"errors"
	"slices"
	"testing"
)

func TestEntityAuthorityCollectsHistoricalEndpointsOutsideFinalPair(t *testing.T) {
	before := &Edge{ID: "db:e", StartNode: "db:a", EndNode: "db:b"}
	moved := &Edge{ID: before.ID, StartNode: "db:b", EndNode: "db:c"}
	final := &Edge{ID: before.ID, StartNode: "db:c", EndNode: "db:d"}
	reversed := &Edge{ID: before.ID, StartNode: final.EndNode, EndNode: final.StartNode}
	removed := &Edge{ID: "db:removed", StartNode: "db:x", EndNode: "db:y"}
	tx := &BadgerTransaction{
		pendingEdges: map[EdgeID]*Edge{final.ID: final},
		operations: []Operation{
			{OldEdge: before, Edge: moved}, {OldEdge: moved, Edge: reversed}, {OldEdge: reversed, Edge: final},
			{OldEdge: removed}, {DeletedEdgeFacts: []AffectedFact{{StartNode: "db:cascade", EndNode: "db:survivor"}}},
		},
	}
	_, edges, endpoints, err := tx.pendingEntityAuthorityKeysLocked(t.Context())
	if err != nil || !slices.Equal(edges, []EdgeID{final.ID}) {
		t.Fatalf("edges %v, error %v", edges, err)
	}
	counts := make(map[NodeID]int)
	for _, id := range endpoints {
		counts[id]++
	}
	if counts[final.StartNode] != 1 || counts[final.EndNode] != 1 {
		t.Fatalf("recollected final endpoints, counts %v", counts)
	}
	for _, id := range []NodeID{"db:a", "db:b", "db:x", "db:y", "db:cascade", "db:survivor"} {
		if counts[id] == 0 {
			t.Fatalf("lost authority for historical endpoint %q", id)
		}
	}
	keys, err := entityCommitKeys(t.Context(), entityAuthorityFootprint{edges: edges, endpoints: endpoints, edgeBodies: edges})
	if err != nil {
		t.Fatal(err)
	}
	schema := NewSchemaManager()
	release, err := schema.acquireUniqueConstraintCommitLocks(t.Context(), "writer", keys)
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	// The lock manager consults cancellation only while waiting. A disjoint
	// endpoint under the same context proves these refusals are contention.
	disjoint, err := schema.acquireUniqueConstraintCommitLocks(canceled, "other", []uniqueConstraintLockKey{{entityKind: 1, entityID: "db:disjoint"}})
	if err != nil {
		t.Fatalf("disjoint endpoint: %v", err)
	}
	disjoint()
	for id := range counts {
		k := uniqueConstraintLockKey{entityKind: 1, entityID: string(id)}
		acquired, err := schema.acquireUniqueConstraintCommitLocks(canceled, "other", []uniqueConstraintLockKey{k})
		if acquired != nil {
			acquired()
		}
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("peer acquired exclusive endpoint %q, error %v", id, err)
		}
	}
	release()
	after, err := schema.acquireUniqueConstraintCommitLocks(t.Context(), "other", keys)
	if err != nil {
		t.Fatal(err)
	}
	after()
}
