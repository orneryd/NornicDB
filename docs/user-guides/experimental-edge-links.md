# Relationship endpoints and temporal chains

Use `(a)` to address a node and `[r]` to address one specific
relationship. For example, two deliveries can follow the same route.
Connecting their depots loses which delivery was delayed. Connecting
the two delivery records preserves that distinction.

| Pattern | Meaning |
| --- | --- |
| `(a)-[:R]->(b)` | Ordinary node-to-node relationship |
| `(a)-[:R]->[b]` | A node refers to a specific relationship |
| `[a]-[:R]->(b)` | A relationship refers to a node |
| `[a]-[:R]->[b]` | One relationship refers to another |

Each link is directed, has its own identity and can have properties.
It can itself be the endpoint of another link. Each relationship still has
exactly two endpoints. `[r]` is a NornicDB Cypher extension. It takes
a relationship variable. A variable bound to a node, a string ID or a
list of relationships is invalid there. `(r)` always means a node.

In `[a]-[r:CAUSES]->[b]`, the first and last brackets identify the two
relationships. The middle brackets describe the connection. Choose any valid
relationship type. Omit the variable if you do not need it, as in
`[a]-[:CAUSES]->[b]`. To match any type, use `MATCH [a]-->[b] RETURN a,b`.
Creating or merging a link still requires one type and two valid endpoints.
Existing constraints apply. A label requirement on a node endpoint cannot
be satisfied by substituting a relationship.

A bracket endpoint occurs only in a connected pattern. In expressions,
`RETURN [r]` still returns a list. For a link to a relationship, read its
endpoint from the bracket variable. The node functions `startNode()` and
`endNode()` only return nodes.

## Choose a direction

[Cypher's existing arrow shorthand](https://neo4j.com/docs/cypher-manual/current/clauses/match/)
applies to each endpoint combination. In a match, `(a)-->(b)` and
`(a)-[]->(b)` both select one outgoing relationship of any type
between nodes. Only the endpoint positions change in the NornicDB extension.

| Match pattern | What it finds |
| --- | --- |
| `[a]-->[b]` or `[a]-[]->[b]` | Any single connector from relationship a to relationship b |
| `[a]<--[b]` | Any single connector from b to a |
| `[a]--[b]` or `[a]<-->[b]` | A single connector in either direction |
| `[a]-[r:CAUSES]-[b]` or `[a]<-[r:CAUSES]->[b]` | A connector of type CAUSES in either direction, bound to r |
| `[a]-[:CAUSES]->[b]-[:CAUSES]->[a]` | Two distinct connectors, one in each direction |

For two distinct relationships and one stored link between them,
an undirected match with both variables free returns both orderings
of the pair. To require reciprocal links, match both directed steps as
in the last row. Each stored link still has a single direction.

## Build an ordered history

Run each block as one statement in the same empty database. The same
pattern works for processing stages, changes to an account or observations
in different systems.

```cypher
CREATE (a:Task)-[s:START {at:1}]->(b:State),
       (a)-[m:PAUSE {at:2}]->(b),
       (a)-[f:FINISH {at:3}]->(b)
CREATE [s]-[:PRECEDES]->[m]-[:PRECEDES]->[f]
```

The event times here are integer ticks in the same clock. The three events
share both nodes. Each `PRECEDES` link identifies one pair of events. To
follow the chain, bind the starting event first. This lets the traversal
read its adjacency directly. Without a bound starting event the engine
must find candidate sources.

```cypher
MATCH ()-[s:START]->()
MATCH [s]-[links:PRECEDES*1..2]->[event]
RETURN event.at, size(links) ORDER BY event.at
```

The result is `(2, 1)` followed by `(3, 2)`. Reverse the arrow to walk
backwards. Use a bounded hop count when the graph may branch or cycle.

For the fewest hops between two known events, bind both endpoints.
Use `allShortestPaths` in place of `shortestPath` to keep ties.

```cypher
MATCH ()-[s:START]->()
MATCH ()-[f:FINISH]->()
MATCH path = shortestPath([s]-[:PRECEDES*1..4]->[f])
RETURN length(path), f.at
```

The result is two hops to tick three. `relationships(path)` contains the
links traversed. `nodes(path)` follows the endpoint positions, so a
relationship position contains its relationship value. For portability across
drivers, project named fields and scalar lengths. Native Bolt paths expect
a node at every endpoint.

## Filter and update the same endpoints

Both the Nornic and ANTLR parsers use the same endpoint rules. With the
history above, this query finds the start and finish two steps apart.
The variables inside the repeated group hold lists, one entry per step.

```cypher
MATCH p = [s] ([a]-[:PRECEDES]->[b]){2} [f]
RETURN s.at, f.at, length(p)
```

The result is `1, 3, 2`. To select a shortest path for each pair,
use `MATCH p = SHORTEST 1 [s]-[:PRECEDES*1..4]->[f]`.

A predicate can test the connection between two bound relationships.
Use a subquery or comprehension to introduce a local variable. In the
following query the outer brackets build a list and the inner `[s]`
identifies the start relationship.

```cypher
MATCH ()-[s:START]->(), ()-[m:PAUSE]->()
WHERE [s]-[:PRECEDES]->[m]
RETURN EXISTS { [s]-->[m] } AS linked,
       COUNT { [s]-[:PRECEDES]->[event] } AS nextCount,
       [[s]-[:PRECEDES]->[event] | event.at] AS ticks
```

This returns `true, 1, [2]`. Use the same predicate to guard a write.
This updates the start relationship and leaves the connector unchanged.

```cypher
MATCH ()-[s:START]->(), ()-[m:PAUSE]->()
WHERE [s]-[:PRECEDES]->[m]
SET s.distance = length(shortestPath([s]-[:PRECEDES*1..4]->[m]))
RETURN s.distance
```

## Attach evidence and revise links

```cypher
MATCH ()-[s:START]->()
CREATE (x:Evidence {v:42})-[:OBSERVED]->[s]
```

```cypher
MATCH (x:Evidence)-[:OBSERVED]->[s]-[:PRECEDES]->[f]
RETURN x.v, s.at, f.at
```

Writes require binding the endpoint relationships first. Match the
specific records using stable business identifiers in a populated graph.
An unqualified pair of MATCH clauses can produce a Cartesian product.
A bracketed endpoint identifies a relationship. Relationships have no
node labels, so an endpoint policy requiring a particular node label
rejects links to that endpoint. Model the event as a labeled node when that policy must apply.

```cypher
MATCH ()-[s:START]->()
MATCH ()-[m:PAUSE]->()
MERGE [s]-[p:PRECEDES]->[m]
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
MATCH [s]-[p:PRECEDES]->[f]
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
Repeating `[e]` in both patterns requires the exact same event,
even when two events share both endpoints. Here `s` and `t` are
relationships identifying the subject and the timeline respectively.
The example uses one of each. Bind them by ID in a populated database.

```cypher
MATCH ()-[s:SUBJECT]->()
MATCH ()-[t:CLOCK]->()
MATCH [s]-[p:ABOUT*1..3]->[e]
MATCH [t]-[q:NEXT*1..3]->[e]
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

### Find one use of a source

Suppose a report contains a statement called `flash`. A `BACKS` link
called `glint` connects that statement to the view `early`. A later
report disputes that particular use of the statement.

```text
[flash] ─── glint (BACKS) ─────> [early]
                 ^
                 │
           echo (DISPUTES)
                 │
              [bell]
```

With a unique key on `BACKS.k`, this lookup can start at the indexed
connector. The second match can expand from the already bound `r` on
the right.

```cypher
MATCH [s]-[r:BACKS {k:'glint'}]->[v]
MATCH [t]-[:DISPUTES]->[r]
RETURN t.k, r.k, v.k
```

With relationship search enabled and the word `iridescent` indexed
on `glint`, pass `"start.k = 'flash' AND end.k = 'early'"` as
`$filter`. Both `db.retrieveRelationships` and relationship hits in
`db.retrieveGraph` evaluate the filter against the visible node or
relationship at each end before applying the result limit.

```cypher
CALL db.retrieveRelationships({query:'iridescent',limit:4,where:$filter})
YIELD relationship AS r, start, end
RETURN r.k, start.k, end.k
```

The result is `glint, flash, early`. The endpoint columns have the same
meaning when the filter is omitted.

### Client results and access rules

`RETURN a,r,b` gives clients three separate values. A native Bolt path
requires a node in every endpoint position. For a path such as
`MATCH p=[a]-[:PRECEDES]->[b] RETURN p`, Bolt and transactional HTTP
return a map with ordered `endpoints`, `relationships` and `length`.
Each endpoint comes from the caller's visible graph. A connector uses
`startRelationship` or `endRelationship` for a relationship end.
Ordinary node paths retain their native representation.

Bolt also returns a map for an individual relationship with a
relationship endpoint, including inside a list or another path. For
`MATCH p=[t]-[z:DISPUTES]->[r] RETURN p,t,z,r`, compare
`z.endRelationship` with `r._edgeId` in the client. Both identify the
same local relationship. The fields `elementId`, `startElementId` and
`endElementId` include the database. In Bolt 5, `z.startElementId`
matches the native relationship `t`'s element ID. Read user properties
under `properties`. Keep ordinary node-to-node relationships as native
driver values.

A caller must be able to traverse a link and all its endpoints, including
nested relationships. Writing a relationship property subject to a unique
or key constraint requires traversal across both nodes and relationships
in that database and read access to the constrained properties. This
prevents a uniqueness check from exposing values on a hidden link.

### Export and downgrade

Back up linked databases in native format. Neo4j CSV can describe only
node endpoints. Export rejects linked graphs before writing files.
Import rejects reserved endpoint IDs from earlier exports even with
`--skip-bad-relationships`. Re-export from the original database using
native backup.

Older binaries can open a store without understanding its links. Their
counts, matching and deletion can disagree. Before downgrading, stop other
writers and preserve a verified native backup for the current version.
If you need to keep the links, stay on a version that supports them.
To discard them, run the following statements in each database using the
current version and an account with complete graph access. This removes
links and any links that depend on them. It preserves ordinary relationships.

```cypher
MATCH [a]-[r]->[b] DETACH DELETE r;
MATCH (a)-[r]->[b] DETACH DELETE r;
MATCH [a]-[r]->(b) DETACH DELETE r;
```

Verify all three counts are zero, then shut down cleanly. This procedure
addresses endpoint compatibility only. Check other version-specific
storage and journal requirements before switching binaries.

```cypher
MATCH [a]-->[b] RETURN count(*);
MATCH (a)-->[b] RETURN count(*);
MATCH [a]-->(b) RETURN count(*);
```
