package storage

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// Check the same public write on each side of persistence. A direct writer
// may drain pending commits, but it cannot ignore their acknowledged effects.
func TestRelationshipConstraintsAfterAcknowledgement(t *testing.T) {
	for _, rule := range []string{"temporal", "temporal-tx", "outgoing", "incoming", "policy"} {
		for _, operation := range []string{"create", "delete", "move-away", "move-in"} {
			for _, drain := range []bool{false, true} {
				name := "pending"
				if drain {
					name = "drained"
				}
				t.Run(rule+"/"+operation+"/"+name, func(t *testing.T) {
					b := historicalBufferedEngine(t)
					// The fixture stops the replay worker. Allow ordered writes to drain inline.
					ctx := context.Background()
					for _, id := range []NodeID{"test:a", "test:b", "test:c", "test:d"} {
						_, err := b.CreateNode(ctx, &Node{ID: id, Labels: []string{"Public"}})
						require.NoError(t, err)
					}
					c := Constraint{Name: "rel", EntityType: ConstraintEntityRelationship, Label: "REL"}
					switch rule {
					case "temporal", "temporal-tx":
						c.Type = ConstraintTemporal
						c.Properties = []string{"tenant", "role", "from", "to"}
					case "outgoing", "incoming":
						c.Type = ConstraintCardinality
						c.MaxCount = 1
						c.Direction = "OUTGOING"
						if rule == "incoming" {
							c.Direction = "INCOMING"
						}
					case "policy":
						c.Type = ConstraintPolicy
						c.SourceLabel = "Restricted"
						c.TargetLabel = "Public"
						c.PolicyMode = "DISALLOWED"
					}
					require.NoError(t, b.GetSchemaForNamespace("test").AddConstraint(c))
					edge := func(match bool) *Edge {
						start := time.Unix(1000, 0).UTC()
						a, z := NodeID("test:a"), NodeID("test:b")
						if !match {
							start = start.Add(2 * time.Hour)
							a, z = "test:c", "test:d"
						}
						return &Edge{ID: "test:holder", StartNode: a, EndNode: z, Type: "REL", Properties: map[string]any{"tenant": "org", "role": "dev", "from": start, "to": start.Add(time.Hour)}}
					}
					if operation != "create" {
						require.NoError(t, b.CreateEdge(ctx, edge(operation != "move-in")))
					}
					require.Zero(t, b.writeBehind.PendingOps())
					switch operation {
					case "create":
						historicalBufferedEdgeCreate(t, b, edge(true))
					case "delete":
						historicalBufferedEdgeDelete(t, b, "test:holder")
					default:
						to := edge(operation == "move-in")
						historicalBufferedEdgeUpdate(t, b, to.ID, to.StartNode, to.EndNode, to.Properties)
					}
					require.Positive(t, b.writeBehind.PendingOps())
					if drain {
						historicalFlushed(t, b)
					}
					var err error
					if rule == "policy" {
						err = b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:a", Labels: []string{"Restricted"}}})
					} else {
						candidate := edge(true)
						candidate.ID = "test:second"
						if rule == "temporal" || rule == "temporal-tx" {
							candidate.StartNode = "test:c"
							candidate.EndNode = "test:d"
							candidate.Properties["from"] = candidate.Properties["from"].(time.Time).Add(time.Minute)
						} else if rule == "incoming" {
							candidate.StartNode = "test:c"
						} else {
							candidate.EndNode = "test:d"
						}
						if rule == "temporal-tx" {
							tx, beginErr := b.BeginTransaction(ctx, OrdinaryBegin)
							require.NoError(t, beginErr)
							defer tx.Rollback()
							err = tx.CreateEdge(ctx, candidate)
							if err == nil {
								err = tx.Commit()
							}
						} else {
							err = b.CreateEdge(ctx, candidate)
						}
					}
					if operation == "create" || operation == "move-in" {
						var violation *ConstraintViolationError
						require.ErrorAs(t, err, &violation)
						require.Equal(t, c.Type, violation.Type)
					} else {
						require.NoError(t, err)
					}
				})
			}
		}
	}
}
