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
	for _, rule := range []string{"temporal", "temporal-tx", "temporal-implicit", "outgoing", "incoming", "policy"} {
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
					case "temporal", "temporal-tx", "temporal-implicit":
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
					var candidate *Edge
					if rule == "policy" {
						err = b.UpdateNode(ctx, NodeUpdateRequest{After: &Node{ID: "test:a", Labels: []string{"Restricted"}}})
					} else {
						candidate = edge(true)
						candidate.ID = "test:second"
						if c.Type == ConstraintTemporal {
							candidate.StartNode = "test:c"
							candidate.EndNode = "test:d"
							candidate.Properties["from"] = candidate.Properties["from"].(time.Time).Add(time.Minute)
						} else if rule == "incoming" {
							candidate.StartNode = "test:c"
						} else {
							candidate.EndNode = "test:d"
						}
						if rule == "temporal-tx" || rule == "temporal-implicit" {
							tx, beginErr := b.BeginTransaction(ctx, OrdinaryBegin)
							require.NoError(t, beginErr)
							defer tx.Rollback()
							if rule == "temporal-implicit" {
								require.NoError(t, tx.SetImplicit(true))
								require.NoError(t, tx.SetNamespace("test"))
							}
							err = tx.CreateEdge(ctx, candidate)
							if err == nil {
								err = tx.Commit()
							}
						} else {
							err = b.CreateEdge(ctx, candidate)
						}
					}
					reject := operation == "create" || operation == "move-in"
					if reject {
						var violation *ConstraintViolationError
						require.ErrorAs(t, err, &violation)
						require.Equal(t, c.Type, violation.Type)
					} else {
						require.NoError(t, err)
					}

					// A drain is permitted during validation. Check persisted effects
					// even when the decision has already drained the buffer itself.
					if b.writeBehind.PendingOps() > 0 {
						historicalFlushed(t, b)
					}
					assertPersisted := func(want *Edge) {
						t.Helper()
						got, readErr := b.GetEdge(ctx, want.ID)
						require.NoError(t, readErr)
						require.Equal(t, want.StartNode, got.StartNode)
						require.Equal(t, want.EndNode, got.EndNode)
						for _, key := range []string{"tenant", "role"} {
							require.Equal(t, want.Properties[key], got.Properties[key])
						}
						for _, prop := range []string{"from", "to"} {
							// The wire format can round-trip UTC as an unnamed zero offset.
							require.WithinDuration(t, want.Properties[prop].(time.Time), got.Properties[prop].(time.Time), 0)
						}
					}
					if operation == "delete" {
						requireHistoricalEdgeAbsent(t, b, "test:holder")
					} else {
						holder := edge(operation != "move-away")
						assertPersisted(holder)
					}
					if rule == "policy" {
						node, readErr := b.GetNode(ctx, "test:a")
						require.NoError(t, readErr)
						want := "Restricted"
						if reject {
							want = "Public"
						}
						require.Equal(t, []string{want}, node.Labels)
					} else if reject {
						requireHistoricalEdgeAbsent(t, b, candidate.ID)
					} else {
						assertPersisted(candidate)
					}

					if c.Type == ConstraintTemporal && reject {
						// With the conflicting interval now durable, an implicit
						// transaction must still validate before acknowledging it.
						tx, openErr := b.BeginTransaction(ctx, OrdinaryBegin)
						require.NoError(t, openErr)
						defer tx.Rollback()
						require.NoError(t, tx.SetImplicit(true))
						require.NoError(t, tx.SetNamespace("test"))
						conflict := tx.CreateEdge(ctx, candidate)
						if conflict == nil {
							conflict = tx.Commit()
						}
						var violation *ConstraintViolationError
						require.ErrorAs(t, conflict, &violation)
						require.Equal(t, ConstraintTemporal, violation.Type)
						require.False(t, tx.AcknowledgedBuffered())
						_ = tx.Rollback()
						for _, key := range []string{"tenant", "role"} {
							separate := edge(true)
							separate.ID = EdgeID("test:other-" + key)
							separate.Properties[key] = "other"
							historicalBufferedEdgeCreate(t, b, separate)
							historicalFlushed(t, b)
							assertPersisted(separate)
						}
					}
				})
			}
		}
	}
}
