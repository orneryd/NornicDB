# Bolt / PackStream Compatibility (NornicDB)

**What this document answers**

- Which PackStream value types NornicDB can send/receive over Bolt
- Which Bolt “structures” (Node/Relationship/Path…) NornicDB emits
- Which value types are allowed in node/relationship **properties** (the `{...}` maps in Cypher)

**References**

- PackStream (value types): https://neo4j.com/docs/bolt/current/packstream/
- Bolt structure semantics (Node/Relationship/Path…): https://neo4j.com/docs/bolt/current/bolt/structure-semantics/

NornicDB speaks the Neo4j Bolt binary protocol for driver compatibility. The handshake selects the highest mutually offered version from Bolt 4.0 through 4.4, 5.0 and 5.1. A client offering only Bolt 3 receives a four-byte zero response. Message framing, chunking, and PackStream encodings follow the Neo4j spec.

## PackStream value types (what can be encoded)

These are the PackStream “building blocks” that appear in:

- parameters you send to Cypher over Bolt
- values returned in `RECORD` fields
- node/relationship `properties` maps inside Node/Relationship structures

NornicDB supports:

- `null`
- `boolean`
- `integer` (encoded as signed 64-bit; smaller ints are widened)
- `float` (IEEE-754 double on the wire)
- `string`
- `bytes`
- `list` (arrays)
- `map` (key/value; string keys)
- `struct` (used for Node/Relationship/Path and other typed values)

## Bolt structures NornicDB emits

NornicDB sends native PackStream structures for dates, times, local and zoned date-times, durations, and 2D and 3D points. A Go `time.Time` is sent as a date-time. The negotiated protocol and UTC patch determine whether date-times use legacy or UTC signatures.

Bolt 4 uses these graph structures:

- **Node** (`N`, signature `0x4E`): `[id:int, labels:list<string>, properties:map]`
- **Relationship** (`R`, signature `0x52`): `[id:int, start:int, end:int, type:string, properties:map]`
- **Path** (`P`, signature `0x50`): `[nodes:list<Node>, rels:list<UnboundRel>, sequence:list<int>]` (when returned by queries)

Bolt 5.x appends a string element ID to each node and relationship. Bound relationships also include the start and end node element IDs.

### ID encoding note (Neo4j driver compatibility)

Internally NornicDB uses string IDs. Bolt expects integer IDs for Node/Relationship structures, so NornicDB deterministically hashes string IDs to a positive `int64` for the Node/Relationship `id` fields.

If you need the original stable ID, use Cypher functions like:

- `id(n)` (returns NornicDB string ID)
- `elementId(n)` (Neo4j-style string form, e.g. `4:nornicdb:<id>`)

**Accepted compatibility exception for v1.4.3:** For locally stored NornicDB entities, Cypher `id(node)` and
`id(relationship)` retain their native **string** return type. Neo4j 5.26
returns an `INTEGER`; NornicDB intentionally preserves its documented string
contract for existing clients. This exception is accepted, not an implementation
of Neo4j's integer `id()` semantics (#1165). Use `elementId()` when an application
needs the explicit database-qualified string identity.

GDS stream outputs that identify local nodes, including
`gds.fastRP.stream(...).nodeId`, likewise remain string identifiers. (Over a graph
that `RETURN gds.graph.project(...)` made from INTEGER ids they are those INTEGERs,
which needn't be any stored node's.) String identifiers must not
be treated as Neo4j/GDS integer node IDs for arithmetic or integer properties.
The integer `id` field in a Bolt Node/Relationship structure is a separate
transport representation; it does not change the Cypher function or GDS output
type. The integer comparison support described below does not change that return
contract either. Remote/fabric entities can retain identifiers from their source
database; this local contract does not redefine those source identifiers.

Procedure names are a separate compatibility rule: registry lookup and persisted
custom-procedure identity preserve the exact registered letter case. The
case-sensitive dispatch and legacy catalog migration fixes (#1274, #1294, #1310)
do not alter entity IDs. This resolves the procedure-case portion of #1165 while
the string-ID portion remains an explicit accepted design exception.


## Property value types (what you can store in `{ ... }`)

This is the key compatibility question: **what types are allowed as node/relationship properties?**

### NornicDB (this project)

NornicDB stores the Neo4j property value types:

- primitives: `null`, `boolean`, `integer`, `float`, `string`, `bytes`
- temporal values
- lists/arrays of the above

A map, or a list that contains lists or maps, is not a property value: CREATE, MERGE and SET reject it with `Neo.ClientError.Statement.TypeError`, as Neo4j does. Maps are still valid as parameters, in expressions and in results.

Full reference with examples: `docs/user-guides/property-data-types.md`

### Neo4j (for comparison)

Neo4j restricts property values to primitives, temporal values and arrays of them; NornicDB applies the same rule. Bolt/PackStream itself can represent maps anywhere (parameters, results), but neither stores a map as a property. Flatten structured data or model it with nodes and relationships.

### Important edge case: reserved map shape

Over Bolt, NornicDB has a small convenience encoding that treats a map with keys:

- `_nodeId`
- `labels`
  as a Node-like value.

If a query returns a map with both of those keys (for example `RETURN {_nodeId: 'x', labels: []} AS m`), it may be encoded as a Node structure to the driver instead of a plain map. Avoid using `_nodeId` and `labels` together as keys of a map you return.

## Supported Bolt messages (transport-level)

This is the “message layer” (handshake/query/streaming), included here for completeness:

**Handshake**

- `HELLO` (0x01), with authentication on 4.x and 5.0 only
- `LOGON` (0x6A) and `LOGOFF` (0x6B) on 5.1
- `GOODBYE` (0x02)

**Transactional control**

- `BEGIN` (0x11)
- `COMMIT` (0x12)
- `ROLLBACK` (0x13)

These messages provide atomic storage transactions when the server uses its
database-manager path or a `SessionExecutorFactory` that returns a distinct
`TransactionalExecutor` for each connection. A directly supplied
`TransactionalExecutor` is supported only with `MaxConnections: 1`; cleanup
failure or non-retryable uncertain commit failure quarantines it against
sequential reuse. A delivered retryable commit failure, such as
`Neo.TransientError.Transaction.Outdated`, keeps the connection open in the
standard failed-until-`RESET` state.
Multi-connection servers reject `BEGIN` for a shared raw executor. With a plain
`QueryExecutor`, NornicDB acknowledges transaction-control messages for wire
compatibility, but each `RUN` is auto-committed and a later `ROLLBACK` cannot
undo it.

### Requested access mode

Neo4j drivers send `mode: "r"` for read requests and `mode: "w"` for write
requests. A read-mode `BEGIN` restricts every statement until the transaction
ends; a read-mode auto-commit `RUN` restricts only that request. A `RUN` can
narrow a write transaction to reads, but cannot widen a read transaction.

Updating data or schema in read mode returns
`Neo.ClientError.Statement.AccessMode` before the update executes. Dynamically
executed statements inherit the restriction: a nested read is allowed and a
nested write is refused. `EXPLAIN` remains allowed because it executes no
update. Requested write mode never grants privileges or overrides a read-only
database. After a statement failure, the connection requires `RESET`.

### Explicit transaction lifetime

`BEGIN` accepts Neo4j's `tx_timeout` metadata field as a signed PackStream
long containing milliseconds, or `null`. Matching Neo4j 5.26, a missing,
`null`, zero, or negative value leaves the transaction without a
client-configured deadline. Positive values larger than Go's duration range
are accepted and saturated to the largest runtime duration. Other wire types
are rejected before NornicDB allocates a storage transaction.

For a positive timeout, the lifetime clock starts when the validated `BEGIN`
is admitted to backend allocation and includes that allocation, idle time, and
every subsequent `RUN`. A backend that accepts `BEGIN` after the deadline still
receives a `SUCCESS` for `BEGIN`; NornicDB immediately owns rollback and the
next transaction operation reports the timeout. When the deadline expires,
NornicDB cancels an active query and rolls the transaction back. A later
`COMMIT` fails with
`Neo.ClientError.Transaction.TransactionTimedOutClientConfiguration`. The
session then ignores messages until `RESET`, matching Neo4j's failed-state
recovery behavior.

`COMMIT` and timeout processing arbitrate a single terminal owner: a commit
that starts first may complete, while a timeout that starts first prevents the
commit. `ROLLBACK`, `RESET`, `GOODBYE`, and connection loss also roll back an
active transaction exactly once. Cleanup uses a five-second request context
that is not canceled with the connection. The session lifecycle owns operation
admission for every supported per-session `TransactionalExecutor`. If an
active `RUN` or deferred explicit-transaction result flush is admitted when the
deadline expires, that owner performs the pending Badger/WAL rollback before
the session responds or processes another message. `RESET` and connection
teardown wait for the cleanup completion handoff. An admitted backend that ignores
context stays synchronously owned rather than being abandoned in a cleanup
goroutine, so the five-second request context is not a hard wall-clock bound for
that backend.
If rollback errors or panics, or a commit returns a non-retryable uncertain
error, NornicDB does not claim storage release. It closes the connection,
suppresses deferred flush, and quarantines a directly supplied
single-connection executor. If `COMMIT` returns a retryable transient status
and that `FAILURE` is delivered to the client, the explicit transaction is
terminal, the connection remains open, and the session ignores normal messages
until `RESET`.
After an accepted native commit, Bolt waits for the receipt's real outcome
even if the statement deadline, `RESET`, or connection cancellation arrives.
An orderly server stop interrupts new reads but allows a bounded 30-second
write grace for an in-flight terminal response. A response that exceeds that
grace or a broken network connection can still lose its acknowledgement;
reconcile a non-idempotent write before retrying it.
Timeout responses are sent only after owned cleanup completes; cleanup failure
closes the connection instead of reporting a reusable timeout state. A failed
deferred `PULL`/`DISCARD` flush marks the explicit transaction failed until
`RESET` rolls it back. Every explicit terminal path discards unconsumed result
state, and only `CommitTransaction`—not a later legacy flush—owns commit
durability.
Idle expiry rolls back before invoking its completion diagnostic. The separate
cleanup-request diagnostic is emitted only when an active executor operation
must own the handoff, preventing an unresponsive observer from delaying idle
cleanup.

**Query execution**

- `RUN` (0x10)
- `PULL` (0x3F)
- `DISCARD` (0x2F)

**Result streaming**

- `SUCCESS` (0x70)
- `RECORD` (0x71)
- `FAILURE` (0x7F)
- `IGNORED` (0x7E)

### Durable search continuation over Bolt

Standard Bolt `qid` remains a connection-local numeric statement identifier;
NornicDB does not reinterpret it as a durable token. Standard Neo4j drivers can
resume a durable search after reconnecting by calling the existing Cypher
procedure:

```cypher
CALL db.retrieve({query: $query, mode: 'ranked', limit: 50, n: 10})
YIELD page RETURN page

CALL db.retrieve({qid: $qid, n: 10}) YIELD page RETURN page
CALL db.retrieve({qid: $qid, discard: true}) YIELD page RETURN page
```

The opaque token is `page.qid`; do not place it in Bolt's numeric `PULL.qid`
field. It is bound to the authenticated principal and canonical database. The
same token is also emitted as additive `durable_qid` metadata on the `RUN`
`SUCCESS` message when a continuation-enabled `db.retrieve` call has more
results. Standard clients can continue reading `page.qid`; extension-aware
clients may read `durable_qid` without changing numeric Bolt `PULL` behavior.
Cancellation or deadline expiry during page production keeps the previously
issued durable token active for retry at the same position with a fresh request,
subject to its fixed TTL. Other producer errors retire it; failed delivery of a
produced page also retires it. See
[Stream lifetime](../user-guides/search-continuation.md#stream-lifetime).

**Reset / attention**

- `RESET` (0x0F)

## Authentication

- On Bolt 4.0–4.4 and 5.0, send credentials in `HELLO` when opening the connection. Wait for `SUCCESS` before starting a transaction.
- For those versions, open a new connection to switch users. `RESET` does not change the authenticated user.
- On [Bolt 5.1](https://neo4j.com/docs/bolt/current/appendix/version-5/), send `HELLO` with client metadata only, then `LOGON` with the authentication token. Wait for both success responses before running a query. Even with authentication disabled the client sends `LOGON`.
- To switch identities on the same 5.1 connection, finish the transaction and consume or discard all results. Send `LOGOFF` and then `LOGON` with fresh credentials. The server releases the previous database binding and clears the principal, roles and forwarded token. A failed login closes the connection. A WebSocket upgrade cookie cannot restore the previous user after logout.
- Bolt message metrics group `HELLO`, `LOGON` and `LOGOFF` under the existing `hello` operation. Only authentication attempts increment the authentication counter.
- HTTP/GraphQL can use JWT/cookies; replication traffic uses the internal cluster transport (not Bolt).

## Databases / multi-DB

- `db` in `RUN` extras map is honored.
- `:USE <db>` Cypher directive is supported.

## Node ID Handling

NornicDB uses string IDs (UUIDs) internally, but Bolt protocol returns nodes with integer IDs for Neo4j compatibility. The integer ID is a deterministic hash of the string ID using FNV-1a algorithm.

**Using integer IDs in queries:**

You can use the integer ID from a Bolt Node structure directly in Cypher queries:

```cypher
// Get node from Bolt (returns integer ID in Node structure)
// node.id = 1234567890123456789

// Use integer ID in WHERE clause - works automatically
MATCH (n) WHERE id(n) = 1234567890123456789 RETURN n

// String IDs also work (original behavior)
MATCH (n) WHERE id(n) = 'db846409-03af-45a7-9e0f-b21cf1842ae2' RETURN n
```

The `id()` function automatically detects whether you're comparing with an integer (from Bolt) or a string (native NornicDB ID) and handles both cases correctly.

**Note:** The hash is one-way - you cannot convert an integer ID back to the original string ID. Use `elementId()` to get the full string ID format (`4:nornicdb:uuid`).

## Known limits / differences

- Bolt routing tables are not yet advertised; in HA standby, connect writes to the primary.
