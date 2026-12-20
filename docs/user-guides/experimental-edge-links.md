# Experimental relationship links

A repair and a payment may involve four different nodes. A reference to the workshop cannot identify which repair the payment settled. The embedded Go package `pkg/edgelink` gives a directed link its own ID and takes **relationship IDs** at both ends. Using this API opts in. No global storage, parser or search setting changes.

Given `(ticket)-[fix:REPAIR]->(shop)` and `(invoice)-[pay:PAYMENT]->(account)`, use their stable database-local relationship IDs.

```go
step := edgelink.Link{
    ID: "step", From: "first", To: "second", Type: "NEXT",
    Properties: map[string]any{"validFrom":"2026-01-01", "validTo":"2026-02-01"},
}
if err := step.Create(ctx, graph); err != nil { return err }
successors, err := edgelink.Read(ctx, graph, "first", "NEXT", false)
if err != nil { return err }
predecessors, err := edgelink.Read(ctx, graph, "second", "NEXT", true)
```

Each result exposes Source, Relation and Target in write order. Supply the caller's scoped engine on every call. Both endpoint reads, the physical write and adjacency reads use that engine. Missing or hidden endpoints yield no path. Other errors terminate the read. Use one physical database. Never reuse a deleted ID. A link can become stale between reads or after deletion. Use a consistent transaction where needed.

## Inspect the projection

The link is persisted once as `(ticket)-[:NEXT]->(invoice)` with two reserved string properties. Standard Cypher sees the source nodes and those properties. This query inspects the projection only.

```cypher
MATCH (a:Event)-[p:NEXT]->(b:Event)
RETURN p.sourceEdgeId AS source, p.targetEdgeId AS target
```

The projection has its own visibility. Restrict its relationship type and properties to audiences allowed to see the association. Do not grant a broader audience access to a sensitive projection. Ordinary writes can produce similar rows. A valid link does not establish truth or temporal order. Recheck endpoint visibility and evidence before using a search result.

```cypher
CREATE CONSTRAINT one_successor FOR ()-[r:NEXT]->() REQUIRE MAX COUNT 1
```

This enforces one outgoing NEXT per **physical source node**. Use a dedicated source per fact for that policy. Parallel facts on the same source have distinct logical identities but share that count. Temporal constraints on link properties are independent. No general hyperedge syntax, automatic cleanup, cascading retraction, new wire type or edge-ID-based cardinality is implied.
