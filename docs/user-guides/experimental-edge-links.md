# Relationship endpoints and temporal chains

Use `(a)` to address a node and `EDGE(r)` to address one specific
relationship. For example, two deliveries can follow the same route.
Connecting their depots loses which delivery was delayed. Connecting
the two delivery records preserves that distinction.

| Pattern | Meaning |
| --- | --- |
| `(a)-[:R]->(b)` | Ordinary node-to-node relationship |
| `(a)-[:R]->EDGE(b)` | A node refers to a specific relationship |
| `EDGE(a)-[:R]->(b)` | A relationship refers to a node |
| `EDGE(a)-[:R]->EDGE(b)` | One relationship refers to another |

Each link is directed, has its own identity and can have properties.
It can itself be the endpoint of another link. Each relationship still has
exactly two endpoints. `EDGE(r)` is a NornicDB Cypher extension. It takes
a relationship variable. A variable bound to a node, a string ID or a
list of relationships is invalid there. `(r)` always means a node.

## Build an ordered history

Run each block as one statement in the same empty database. The same
pattern works for processing stages, changes to an account or observations
in different systems.

```cypher
CREATE (a:Task)-[s:START {at:1}]->(b:State),
       (a)-[m:PAUSE {at:2}]->(b),
       (a)-[f:FINISH {at:3}]->(b)
CREATE EDGE(s)-[:PRECEDES]->EDGE(m)-[:PRECEDES]->EDGE(f)
```

The event times here are integer ticks in the same clock. The three events
share both nodes. Each `PRECEDES` link identifies one pair of events. To
follow the chain, bind the starting event first. This lets the traversal
read its adjacency directly. Without a bound starting event the engine
must find candidate sources.

```cypher
MATCH ()-[s:START]->()
MATCH EDGE(s)-[links:PRECEDES*1..2]->EDGE(event)
RETURN event.at, size(links) ORDER BY event.at
```

The result is `(2, 1)` followed by `(3, 2)`. Reverse the arrow to walk
backwards. Use a bounded hop count when the graph may branch or cycle.

For the fewest hops between two known events, bind both endpoints.
Use `allShortestPaths` in place of `shortestPath` to keep ties.

```cypher
MATCH ()-[s:START]->()
MATCH ()-[f:FINISH]->()
MATCH path = shortestPath(EDGE(s)-[:PRECEDES*1..4]->EDGE(f))
RETURN length(path), f.at
```

The result is two hops to tick three. `relationships(path)` contains the
links traversed. `nodes(path)` follows the endpoint positions, so an
`EDGE` position contains its relationship value. For portability across
drivers, project named fields and scalar lengths. Native Bolt paths expect
a node at every endpoint.

## Attach evidence and revise links

```cypher
MATCH ()-[s:START]->()
CREATE (x:Evidence {v:42})-[:OBSERVED]->EDGE(s)
```

```cypher
MATCH (x:Evidence)-[:OBSERVED]->EDGE(s)-[:PRECEDES]->EDGE(f)
RETURN x.v, s.at, f.at
```

Writes require binding the endpoint relationships first. Match the
specific records using stable business identifiers in a populated graph.
An unqualified pair of MATCH clauses can produce a Cartesian product.
An `EDGE` endpoint has a relationship identity, not node labels. A
relationship policy that requires an allowed endpoint node label rejects
links to that endpoint; it cannot treat the missing labels as a policy
match. Model the event as a labeled node when that policy must apply.

```cypher
MATCH ()-[s:START]->()
MATCH ()-[m:PAUSE]->()
MERGE EDGE(s)-[p:PRECEDES]->EDGE(m)
ON MATCH SET p.checked = true
RETURN p.checked
```

Use `SET` or `REMOVE` on the variable you mean to edit. `SET p.checked`
edits the ordering claim. `SET s.at` edits the event. Deleting a link
leaves its endpoint records in place. A linked event requires deleting
the dependent links first or using `DETACH DELETE`, which also deletes
dependent links. To preserve historical claims, record a correction as a
new relationship and use a `SUPERSEDES` link instead of deleting the original.

## Ordering and validity

`PRECEDES` and `SUPERSEDES` are application-defined relationship types.
Their names alone enforce neither chronological order nor causation.
A report that two events occurred in sequence is evidence for that claim.
Retain the original source. Use explicit time comparisons for event time,
and separate half-open validity intervals for when a claim applies.

```cypher
MATCH EDGE(s)-[p:PRECEDES]->EDGE(f)
WHERE s.at < f.at AND p.validFrom <= $at AND $at < p.validTo
RETURN s.at, f.at
```

This last query requires the interval properties on each link. For a
different question, what the database contained at a past instant,
use `db.temporal.asOf` with retained versions. Database history and
event time can differ. See the [canonical graph ledger](canonical-graph-ledger.md).

## Embedded reads

Use one database, caller-scoped storage and a transaction for a consistent
view. The Go helper handles the relationship-to-relationship case.

```go
step := edgelink.Link{ID: "step", From: "first", To: "second", Type: "PRECEDES"}
if err := step.Create(ctx, graph); err != nil { return err }
successors, err := edgelink.Read(ctx, graph, "first", "PRECEDES", false)
if err != nil { return err }
predecessors, err := edgelink.Read(ctx, graph, "second", "PRECEDES", true)
```

The IDs are database-local relationship IDs. Each result exposes Source,
Relation and Target in write order. The link uses typed endpoint identities
in the ordinary adjacency index. It creates no proxy nodes. Earlier
experimental links stored between start nodes with `sourceEdgeId` and
`targetEdgeId` remain ordinary node relationships. Recreate them with
bound relationship endpoints to use the new syntax.

## Meet at the same event

A subject and a timeline can each point to several possible events.
Repeating `EDGE(e)` in both patterns requires the exact same event,
even when two events share both endpoints. Here `s` and `t` are
relationships identifying the subject and the timeline respectively.
The example uses one of each. Bind them by ID in a populated database.

```cypher
MATCH ()-[s:SUBJECT]->()
MATCH ()-[t:CLOCK]->()
MATCH EDGE(s)-[p:ABOUT*1..3]->EDGE(e)
MATCH EDGE(t)-[q:NEXT*1..3]->EDGE(e)
WHERE all(link IN q WHERE link.validFrom <= $at AND $at < link.validTo)
RETURN e.activity, size(p) + size(q) AS distance ORDER BY distance
```

This query enumerates bounded paths and orders them by total hops.
It can return more than one path to an event. A missing interval on
a timeline link cannot establish eligibility. The first result has
minimum total distance within these bounds. Inspect ties before
drawing a conclusion. Closeness alone establishes neither accuracy
nor cause.

## Storage and rollout

Native local storage reserves database-local IDs beginning with a NUL
byte followed by `rel/` for relationship endpoints. Check imported ID
conventions before adopting this representation. A database that has
used typed endpoints may count ordinary relationship patterns by
binding endpoints instead of using the aggregate count shortcut.
Remote storage, composites and native driver path encodings require
separate qualification.
