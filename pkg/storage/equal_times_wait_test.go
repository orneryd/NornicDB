package storage

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Two transactions that write one time under a rule at the same moment: the second
// waits for the first and is then refused. Both are validated before either is
// published, so without the wait both would be stored.
func TestEqualTimesWaitForEachOtherUnderARule(t *testing.T) {
	when := func() time.Time { return time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("", 19800)) }
	values := map[string]func() any{
		"a time":               func() any { return when() },
		"control: a number":    func() any { return int64(1) },
		"control: a list of 1": func() any { return []any{int64(1)} },
	}
	for _, rule := range []Constraint{
		{Name: "r", Type: ConstraintUnique, Label: "X", Properties: []string{"k"}},
		{Name: "r", Type: ConstraintNodeKey, Label: "X", Properties: []string{"p", "k"}},
		{Name: "r", Type: ConstraintUnique, EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"k"}},
		{Name: "r", Type: ConstraintUnique, EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"p", "k"}},
		{Name: "r", Type: ConstraintRelationshipKey, EntityType: ConstraintEntityRelationship, Label: "R", Properties: []string{"p", "k"}},
	} {
		for name, value := range values {
			t.Run(fmt.Sprintf("%s %s %v/%s", rule.EffectiveEntityType(), rule.Type, rule.Properties, name), func(t *testing.T) {
				ctx := t.Context()
				engine := createMVCCBadgerEngine(t)
				for _, id := range []string{"a", "b", "c", "d"} {
					_, err := engine.CreateNode(ctx, &Node{ID: NodeID("test:" + id), Labels: []string{"End"}})
					require.NoError(t, err)
				}
				schema := engine.GetSchemaForNamespace("test")
				require.NoError(t, schema.AddConstraint(rule))
				schema.MarkPropertyIndexesFilled()
				write := func(id, from, to string) *BadgerTransaction {
					tx, err := engine.BeginTransaction(ctx, OrdinaryBegin)
					require.NoError(t, err)
					t.Cleanup(func() { _ = tx.Rollback() })
					properties := map[string]any{"p": int64(1), "k": value()}
					if rule.EffectiveEntityType() == ConstraintEntityNode {
						_, err = tx.CreateNode(ctx, &Node{ID: NodeID("test:" + id), Labels: []string{"X"}, Properties: properties})
					} else {
						err = tx.CreateEdge(ctx, &Edge{ID: EdgeID("test:" + id), Type: "R", StartNode: NodeID("test:" + from), EndNode: NodeID("test:" + to), Properties: properties})
					}
					require.NoError(t, err)
					return tx
				}
				first, second := write("one", "a", "b"), write("two", "c", "d")
				prepared, err := first.PrepareEntityCommit(ctx, EntityCommitRequest{LogicalID: first.ID})
				require.NoError(t, err)
				defer prepared.Abort()
				refused := make(chan error, 1)
				go func() {
					other, err := second.PrepareEntityCommit(ctx, EntityCommitRequest{LogicalID: second.ID})
					if err == nil {
						err = other.Commit(nil)
					}
					refused <- err
				}()
				select {
				case err := <-refused:
					t.Fatalf("the second did not wait for the first: %v", err)
				case <-time.After(200 * time.Millisecond):
				}
				require.NoError(t, prepared.Commit(nil))
				var violation *ConstraintViolationError
				require.ErrorAs(t, <-refused, &violation)
				nodes, err := engine.GetStoredNodesByLabel(ctx, "X")
				require.NoError(t, err)
				edges, err := engine.GetStoredEdgesByType(ctx, "R")
				require.NoError(t, err)
				require.Equal(t, 1, len(nodes)+len(edges))
			})
		}
	}
}
