# Transactions

Transaction ownership, visibility, conflicts, and client APIs.

## Overview

Transactions provide atomic graph changes. Read visibility depends on the write mode. Persistence at acknowledgement depends on the write path and sync settings; see [durability](../operations/durability.md).

- **Atomicity** — All operations in a transaction commit together or none do
- **Operation Buffering** — Changes are invisible to other readers until commit
- **Read-Your-Writes** — A transaction can read its own uncommitted changes
- **Rollback** — Discard all pending operations and restore the previous state
- **Conflict Detection** — Incompatible writes can fail at commit; entity write locks also serialize concurrent updates

## Isolation

With **asynchronous write-behind** enabled, reads use **read committed** visibility. A transaction that reads a node twice can see another transaction’s committed update on its second read. Use the synchronous write path when you need a stable snapshot across reads.

With **synchronous writes**, snapshot-aware reads use MVCC:

- Each transaction captures a read snapshot at the moment it begins
- Snapshot-aware reads of node bodies, label scans, and directional relationships see that snapshot plus the transaction's own pending changes
- Uncommitted changes from other transactions are never visible
- Entity write locks can make a concurrent writer wait and then apply its update to the latest committed image; incompatible writes can also fail with a transient commit conflict

A keyed `MATCH` or `MERGE` whose statement writes or deletes the matched node
may discover a node another transaction committed after this transaction's
read snapshot. NornicDB admits that node through its write lock and rechecks
the keyed predicate against the committed image. This applies to an inline
property or an equivalent keyed `WHERE`, including a later statement after the
transaction's own writes. An ordinary read-only `MATCH` continues to use the
pinned snapshot; the write does not advance unrelated reads.

For an optimistic revision update such as
`MATCH (n:Doc {id: $id}) WHERE n.revision = $expected SET n.revision = $expected + 1 RETURN n`,
check whether a row was returned. If another transaction committed a different
revision before this statement requested the write lock, the guard is checked
against that committed image and the statement returns no row without writing.
If both statements already matched before one waits for the other's write
lock, both can apply in lock order. A revision predicate alone is therefore
not a compare-and-swap guarantee for simultaneous lock waits.

Native conflict detection stays enabled in every storage mode, including the
default high-performance mode. Precommit validation alone cannot close the
window before physical publication. Updates to an existing relationship enroll
its primary key in the native write transaction's conflict set. A peer update or
deletion published after precommit validation therefore rejects the stale writer
with the existing transient conflict error, preserving the peer's committed
properties or deletion. Existing conflict telemetry records the normalized
conflict.

Transaction snapshot lookups pin a separate read-only Badger transaction for
node bodies, label scans, and directional relationship traversal. Reserving an
MVCC sequence does not publish a write: a peer deletion committed after that
physical snapshot cannot make a relationship disappear between enumeration and
`DELETE`. Pending writes remain visible through the transaction's own overlay.

Relationship identity lookups used by `MERGE` still consult latest committed
state. A peer relationship discovered there but absent from the transaction
snapshot retains the existing transient conflict classification.

A relationship expression that decides whether a statement creates a
relationship reads committed relationships at that decision point. This
includes a bare pattern or `EXISTS` predicate, a pattern comprehension in a
writing statement, and an `OPTIONAL MATCH` relationship binding tested by a later
`WITH ... WHERE` before `CREATE`. A read-only statement, or an unrelated
`OPTIONAL MATCH` in a writing statement, continues to use the pinned snapshot.
Neither form reserves an absent relationship: simultaneous guarded creates can
both proceed, so use `MERGE` when one relationship per pair is required.

Write conflict checks also compare the head's physical publication revision,
including tombstones. This catches a peer that reserved its sequence before the
reader began but committed afterward. The conflict retains the existing
`changed after transaction start` error and Bolt transient classification, so
existing conflict telemetry and bounded client retries continue to apply.
A mutation value derived from a bound node or relationship's snapshot image
carries that source as a commit dependency. This covers `SET` expressions and
`CREATE`/`MERGE` property maps, including mutations inside `FOREACH`. A
`WHERE` predicate that admits a row to a subsequent write or deletion also
carries the entity observations on which that decision depends, even when a
projection drops the original binding. If a peer changes or deletes the source after this
transaction began, commit can return the existing transient conflict instead
of silently writing a stale value. This includes scalar, map, aggregate and
`UNWIND` aliases in the statement's pipeline. An auto-commit statement must
validate those sources even when its calculated value equals the target
image and no physical update is needed. Treat the conflict as a request
to roll back and retry the complete transaction with fresh reads.

A `MERGE` can write the latest locked key while ordinary reads keep the earlier
snapshot. This can happen whether `MERGE` waits for the key or the peer already
committed. A later write that derives a value from a pinned match can fail
retryably if the visible candidates changed, including nodes or relationships
absent from the earlier rows. Retrying the whole transaction lets the keyed
write and the derived value use fresh inputs.

For a conditional `DELETE`, admission is checked against the locked current
image. A concurrent change that invalidates that condition causes a retryable
conflict, including a change published while `DELETE` waited for its lock.
Identity-only relationship `EXISTS`/`COUNT` decisions retain the existing
current-relationship view and adjacency guards; they do not acquire snapshot
source dependencies on unrelated endpoint properties. Conditions that read
entity labels, properties, or dynamic relationship types retain their source
checks.

When another client has changed the node or relationship that a `SET`, a
`REMOVE` or a `MERGE` action writes, and had committed before the statement asks for
its write lock, the conditions that chose the row are checked again on it as last
committed. A statement that has to wait for the lock has chosen the row already: it
writes on what the other client commits then, as the revision example above shows,
and as Neo4j does. When the statement has already written something else for that row,
commit is refused if what the condition read has changed. To check a condition under the lock, take the lock first:
`MATCH (n:Doc {id: $id}) SET n += {} WITH n WHERE n.revision = $expected SET
n.revision = $expected + 1`. A value that was read before the lock and is written,
`WITH n, n.x AS old SET n.x = old + 1`, is refused after a wait as at any other
moment, and so is a `DELETE`. A subquery or a pattern in the conditions reads the last
committed relationships of that node and the nodes they lead to. What is not
reached from it, such as `COUNT { ()-[:S]->() }`, is read as of `BEGIN`, plus the
transaction's own writes.
A row whose condition is false then is left out; a `DELETE` is refused with the
retryable conflict instead, and so is a statement that has written for the row
already. A condition that can no longer be decided is not checked again: a `WITH`
has dropped or replaced a value it reads, or the statement has written since and
it reads another node or the graph. Commit is then refused with the retryable
conflict when what the condition read has changed.

Two cases are not covered. A row is matched with its node as of `BEGIN` but with
the nodes its relationships lead to as last committed, so a condition that
compares the two can miss a row although it holds before and after another
client's change. And in a composite database, a value that a statement reads in
one constituent and writes in another is not compared at commit.

What is not there is not noticed: a node that another client makes match the
conditions after they were checked, and the order of rows that no `SKIP` or `LIMIT`
cuts. A row that `LIMIT` left out does not count, also when the key it was sorted by
has changed, and neither does an `OPTIONAL MATCH` that found nothing. What the `WHERE`
of an `EXISTS`, a `COUNT` or a `COLLECT` turned away does. In write-behind mode, a `MERGE` whose `ON MATCH SET` writes a node with a
unique key takes a new snapshot; a change of what the statement read before that is
not noticed either.

A write inside `CALL (n) { … }` does not check the conditions before the `CALL`
again: commit is refused when what they read has changed.

Computed entities returned by `db.schema.visualization()` are values, not
stored-source dependencies. Their synthetic IDs do not refer to graph records,
even if a stored entity happens to use the same ID. A real entity used to select
such a computed value still remains a source dependency.

A value read from a target refreshed under its retained write lock stays
current, so `SET n.counter = n.counter + 1` keeps the serialized counter path.

While a statement that writes runs, every node and relationship that it reads is a
dependency of the commit. Commit compares the properties and labels that the
statement names for it, not the whole entity: those its text reads up to the last
clause that writes, wherever they stand. A change of anything else does not refuse
the write. `n.x` counts for the entities bound to `n`. A read through an alias or a
list element counts for those that its value can come from, and for every one when it
came from a function such as `startNode(r)` or from a path.
Where a statement uses the entity as a whole (`properties(n)`, `keys(n)`,
`n[$key]`, `SET m = n`, or `n` handed to a function that is not known to read
less), where a procedure read it, or where a statement that a procedure runs did, any
change of it counts. A deleted source always does. A statement that has written
nothing depends on nothing.

A node that a `MATCH`, a `WITH … WHERE`, a `FILTER` or a `LIMIT` turned away does not
count, as long as the statement shows that it was turned away. Where it does not, a
change can refuse the write without need. Retry it as any other conflict. These are:

- a node that a `WHERE` turned away which also has a subquery or a pattern in it, or
  that stands in a subquery: `COUNT { MATCH (n) WHERE n.x = 1 }`;
- a row that is turned away after a `CALL`, a `DISTINCT` or an aggregation;
- a member of a list, a map or a path that the statement holds and does not use, when
  the property that it reads of another member changes:
  `WITH collect(n) AS nodes CREATE (:Out {copy: head(nodes).x})`;
- a value that a `CALL` returns and nothing uses;
- a node or relationship that the statement holds twice and writes through both, when
  anything on it has changed: `MATCH (a:P {id: 1}) MATCH (b:P {id: 1}) SET a.x = 1 WITH
  b SET b.y = 1`. A write stores the whole image, and the second one is that of `BEGIN`.

A relationship a row was matched through counts as well, with a variable or
without: commit is refused when it has been deleted since, also when another one
like it was created. One that a `MERGE` makes again between the same nodes, with the
same type and properties in its pattern, is the same relationship, and nothing is
refused. A node that a pattern names without a label or condition counts by its
existence too.

A `MERGE` that finds its node, relationship or path creates nothing. What it found
is compared when it runs: commit is refused when another client has deleted it
since `BEGIN`, or changed a label or property that the pattern names. If that
happens after the `MERGE`, commit is accepted, unless the transaction also writes
to what it found or links to it: in the order "this transaction, then the other
client" the node is gone afterwards too. An accepted commit is therefore no promise
that the node still exists. In write-behind mode the `MERGE` sees the deletion
itself and creates the node. What others change beside the labels and properties of
the pattern refuses nothing, with a uniqueness constraint or without. With one, a
`MERGE` in a transaction that has read before is refused when another client has
given a node this key since `BEGIN`, so that no key is made twice. In write-behind
mode, a `MERGE` that writes the node it finds by a unique key is also refused when
its transaction has written before and another client has changed the node.

`db.create.setNodeVectorProperty` and `db.create.setRelationshipVectorProperty` take
the write lock of their node or relationship like `SET`: a call waits for another
writer, and writes on what it commits.
What the arguments of a procedure read counts for a procedure that writes, or that
runs a statement that does, in a row as well as in a `CALL` on its own. So does the
key by which `ORDER BY` with `SKIP` or `LIMIT` took a row.

A value that is read of an entity before the statement writes or deletes it counts
too when the statement returns it, by itself or in an aggregate such as
`sum(number)`: `WITH n, n.x AS number SET n.x = n.x + 1 RETURN number` is refused
when `n.x` has changed since `BEGIN`, so that no number is given out twice, and
`MATCH (job:Job) WITH job, job.text AS text DELETE job RETURN text` hands out no
text that has changed.
`SET n.x = n.x + 1 RETURN n.x` reads the value under the write lock.

Commit is refused when a value has changed since it was read. For a read of the
state of `BEGIN` that means since `BEGIN`. In write-behind mode, and for a node or
relationship that is reached from a node the transaction has locked, a statement reads
the last committed value, and that is the one the commit compares with. A change that
the statement has seen already refuses nothing; a later one does, also when it sets the
value back to that of `BEGIN`. When the reads of a statement that writes got two
different values, commit is refused if the statement names that value. These checks do not turn every read
into a serializable dependency: a predicate used only in a prior read-only
statement does not guard a later independent literal assignment. Source
identity authority is shared among observing writers and excludes a source
publisher through the commit decision. Internal dependency metadata is not
stored in user properties or returned as result columns.

The pinned reader is released on commit, rollback, or transaction expiry;
long-running transactions retain the underlying versions until release.

---

## Usage

### Auto-Commit (Single Statement)

The simplest way to run a query is the auto-commit endpoint. Each request is its own transaction:

```bash
curl -X POST http://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{
    "statements": [{
      "statement": "CREATE (u:User {name: $name, email: $email}) RETURN u",
      "parameters": {"name": "Alice", "email": "alice@example.com"}
    }]
  }'
```

Multiple statements in a single request execute atomically — they all commit together or all roll back:

```bash
curl -X POST http://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{
    "statements": [
      {"statement": "CREATE (u:User {id: \"user-1\", name: \"Alice\"})"},
      {"statement": "CREATE (u:User {id: \"user-2\", name: \"Bob\"})"},
      {"statement": "MATCH (a:User {id: \"user-1\"}), (b:User {id: \"user-2\"}) CREATE (a)-[:FOLLOWS]->(b)"}
    ]
  }'
```

### Bolt Protocol

When connecting via the Bolt protocol (e.g. with the Neo4j driver), transactions follow standard Neo4j semantics:

```javascript
const neo4j = require('neo4j-driver');
const driver = neo4j.driver('bolt://localhost:7687');
const session = driver.session();

// Auto-commit
const result = await session.run(
  'CREATE (u:User {name: $name}) RETURN u',
  { name: 'Alice' }
);

// Explicit transaction
const tx = session.beginTransaction();
try {
  await tx.run('CREATE (u:User {id: "user-1", name: "Alice"})');
  await tx.run('CREATE (u:User {id: "user-2", name: "Bob"})');
  await tx.run('MATCH (a:User {id: "user-1"}), (b:User {id: "user-2"}) CREATE (a)-[:FOLLOWS]->(b)');
  await tx.commit();
} catch (error) {
  await tx.rollback();
  console.error('Transaction failed:', error);
}

await session.close();
await driver.close();
```

### Python (Neo4j Driver)

```python
from neo4j import GraphDatabase

driver = GraphDatabase.driver("bolt://localhost:7687")

# Transaction function (recommended — auto-retries on transient errors)
def create_friendship(tx, name_a, name_b):
    tx.run("MERGE (a:User {name: $name_a})", name_a=name_a)
    tx.run("MERGE (b:User {name: $name_b})", name_b=name_b)
    tx.run("""
        MATCH (a:User {name: $name_a}), (b:User {name: $name_b})
        CREATE (a)-[:FOLLOWS]->(b)
    """, name_a=name_a, name_b=name_b)

with driver.session() as session:
    session.execute_write(create_friendship, "Alice", "Bob")

driver.close()
```

---

## Error Handling

If a transaction encounters an error, all pending changes are automatically discarded:

| Scenario | Behavior |
|---|---|
| Write conflict (concurrent modification) | Transaction fails at commit; no changes applied |
| Constraint violation | Statement fails; transaction can be rolled back |
| Syntax error in Cypher | Statement rejected; transaction remains open for rollback |
| Connection lost | Transaction is automatically rolled back on the server |

---

## How It Works

Imagine you're rearranging furniture in your room:

1. **BEGIN** = "I'm going to rearrange my room"
2. **Operations** = Moving furniture around (but not committing yet)
3. **COMMIT** = "Yes! I like this arrangement, keep it!"
4. **ROLLBACK** = "Nope, put everything back where it was"

The transaction remembers where everything was before, so if you change your mind (ROLLBACK), everything goes back to the original spots!
