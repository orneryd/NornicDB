package storage

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestDirectCardinalityAfterBufferedWrite(t *testing.T) {
	for _, direction := range []string{"OUTGOING", "INCOMING"} {
		for _, edit := range []string{"create", "delete", "move"} {
			t.Run(direction+"/"+edit, func(t *testing.T) {
				ctx := t.Context()
				db := relatedAckedKeyEngine(t, Constraint{Name: "one", Type: ConstraintCardinality, EntityType: ConstraintEntityRelationship, Label: "LINK", Direction: direction, MaxCount: 1})
				for _, id := range []NodeID{"test:hub", "test:other", "test:a"} {
					_, err := db.CreateNode(ctx, &Node{ID: id})
					require.NoError(t, err)
				}
				edge := func(id EdgeID, anchor NodeID) *Edge {
					e := &Edge{ID: id, StartNode: anchor, EndNode: "test:a", Type: "LINK"}
					if direction == "INCOMING" {
						e.StartNode, e.EndNode = e.EndNode, e.StartNode
					}
					return e
				}
				if edit != "create" {
					require.NoError(t, db.CreateEdge(ctx, edge("test:holder", "test:hub")))
				}
				tx := bufferedWrite(t, db, func(tx *BadgerTransaction) error {
					switch edit {
					case "create":
						return tx.CreateEdge(ctx, edge("test:holder", "test:hub"))
					case "delete":
						return tx.DeleteEdge(ctx, "test:holder")
					default:
						return tx.UpdateEdge(ctx, EdgeUpdateRequest{After: edge("test:holder", "test:other")})
					}
				})
				require.True(t, tx.AcknowledgedBuffered())
				require.Positive(t, db.writeBehind.PendingOps())
				err := db.CreateEdge(ctx, edge("test:probe", "test:hub"))
				var violation *ConstraintViolationError
				if edit == "create" {
					require.ErrorAs(t, err, &violation)
					require.Equal(t, ConstraintCardinality, violation.Type)
					return
				}
				require.NoError(t, err)
				if edit == "move" {
					require.ErrorAs(t, db.CreateEdge(ctx, edge("test:second", "test:other")), &violation)
					require.Equal(t, ConstraintCardinality, violation.Type)
				}
			})
		}
	}
}

func TestDirectTemporalAfterBufferedWrite(t *testing.T) {
	ctx := t.Context()
	db := relatedAckedKeyEngine(t, Constraint{Name: "history", Type: ConstraintTemporal, EntityType: ConstraintEntityRelationship, Label: "LINK", Properties: []string{"key", "from", "to"}})
	for _, id := range []NodeID{"test:a", "test:b", "test:c", "test:d"} {
		_, err := db.CreateNode(ctx, &Node{ID: id})
		require.NoError(t, err)
	}
	edge := func(id EdgeID, key string, hour int) *Edge {
		start := time.Date(2026, 1, 1, hour, 0, 0, 0, time.UTC)
		return &Edge{ID: id, Type: "LINK", StartNode: "test:a", EndNode: "test:b", Properties: map[string]any{"key": key, "from": start, "to": start.Add(2 * time.Hour)}}
	}
	require.NoError(t, db.CreateEdge(ctx, edge("test:holder", "before", 0)))
	tx := bufferedWrite(t, db, func(tx *BadgerTransaction) error {
		return tx.UpdateEdge(ctx, EdgeUpdateRequest{After: edge("test:holder", "changed", 2)})
	})
	require.True(t, tx.AcknowledgedBuffered())
	require.Positive(t, db.writeBehind.PendingOps())
	probe := edge("test:overlap", "changed", 3)
	probe.StartNode, probe.EndNode = "test:c", "test:d"
	var violation *ConstraintViolationError
	require.ErrorAs(t, db.CreateEdge(ctx, probe), &violation)
	require.Equal(t, ConstraintTemporal, violation.Type)
	require.NoError(t, db.CreateEdge(ctx, edge("test:freed", "before", 0)))
}
