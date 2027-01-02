# Changelog


All notable changes to NornicDB will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Changed

- **For Go programs with a store of their own (N152-914):** `MarkNodeEmbedded` no longer takes
  the ID of a node, but the mark by which the search has found it (`Node.EmbeddingMark`;
  its `NodeID` names the node). A store removes the node from its pending index only if the
  mark is still the same one, so that a text written since stays in it, and returns whether
  the mark is gone. A store of its own gets a mark without a version (`HasVersion`): it has to
  compare by itself whether the node was written since its search returned it, and keep its entry
  then.
  `AddToPendingEmbeddings` now asks the store to decide by the stored node whether it waits: it
  is also called for a node that is gone, or has nothing to embed, and its entry has to go then.
  A view of a database (`NamespacedEngine`) has the store below search for its nodes: one of your
  own behind a view needs `FindAdmittedEmbeddingCandidate`, as of the nodes that it offers
  otherwise, those of other databases are refused.
  These methods are for the view of a whole database, not for a view behind another one.
- **For Go programs (N152-914):** `BadgerEngine.SetEmbeddingLabelPolicy` returns whether the rule
  in effect has changed. An interface or a function value with its old form no longer fits.
- Large list results above the 64 MiB fast-path threshold use the configured Go
  runtime heap headroom, reserving room for copies. Without a runtime limit the
  conservative threshold remains. Billion-element ranges are refused before
  allocation; configured transaction limits still cover live temporary results.
- Badger's read cache is shared by the process. Installations with several busy
  stores can set `NORNICDB_BADGER_READ_CACHE_BYTES` to an integer byte budget;
  the first store selects the shared pool's capacities.
- **`db.index.vector.queryNodes` reads its hits together, and less of them.** It read the
  node of every hit one by one, also to return only its score or to test a label. It now
  asks for all hits at once, and only for what the statement uses of them, as `db.retrieve` does
  since 1.5.6. A label test (`WHERE node:Article`) needs the labels only, no longer the
  whole node, behind every search procedure and in `MATCH`; what else the statement uses of
  the node is read as before.
- **Many hits are read by several goroutines.** A search that uses a property of more
  than 1,536 hits can share the read among up to eight goroutines, its own among them.
  All searches together get at most half of `GOMAXPROCS` as helpers, and they stop while
  a garbage collection is due.
- An exact Qdrant search that returns payloads without vectors no longer holds the vectors
  of all its hits until it answers (N152-1173).
- `db.nornic.embedding.enabled=false` now also holds back the relationships of the
  database and the retries of its failed nodes. Until now only its other nodes were
  held back. All of them are embedded when the setting is on again (#1021).
- **A recovery snapshot is written when enough has changed, not every five minutes (N152-1216).**
  A snapshot is a copy of the whole store. Until now one changed property was enough for the
  next one, so a busy store was copied again and again. A store now gets its next snapshot when
  the journal since the last one has reached half of that snapshot's size (at least 8 MiB) or
  holds as many COMMITs as the store has entities (at least 10,000, at most 1,000,000), or when
  the last one is 24 hours old. After a crash it gets one at the first check.
  `NORNICDB_WAL_SNAPSHOT_INTERVAL` stays the time between two
  checks: a short interval alone no longer leads to a snapshot after every change. The journal is
  longer than before in return, so plan its disk space, and a start reads it.
  See [when a snapshot is written](docs/operations/wal-compaction.md#when-a-snapshot-is-written).
- **Go source compatibility:** `storage.RecoverBufferedCommitsAtOpenAfter` and
  `(*storage.WAL).RecordNativeRestoreBoundary` have changed. See [Go API migration for 1.5.7](docs/development/embedding.md#go-api-migration-for-157)
  before upgrading embedded applications that call them.
- **Go source compatibility:** `GetDocument`, `PhraseSearch` and `IndexFieldsPrepared` of
  `search.FulltextIndexV2` were removed. The index no longer keeps the texts that the first
  two read. `Index` does not read its `frequency` argument any more. See [Go API migration for 1.5.7](docs/development/embedding.md#go-api-migration-for-157).
- **Go source compatibility:** `IsPartialImage` and `MarkPartialImage` of `storage.Node` and
  `storage.Edge` are now `IsWhole` and `DeclareCut`, and an image counts as a part until it is
  known to be whole. See [Go API migration for 1.5.7](docs/development/embedding.md#go-api-migration-for-157).
- The shipped alert `NornicDBWALLagHigh` compares the journal of the root database with its
  stored data, from 1 GiB on, instead of 100 MiB. Take over the new rule if you use a copy of
  it: the old one warns about large stores that are written to and in order.
- A native restore is refused, before it replaces anything, if a write to the journal has failed
  and the journal cannot be repaired yet, for example because the disk is still full. Free the
  disk and restore again.

### Added

- `apoc.convert.toPythonJson(value, {profile})` writes the exact text of Python's `json.dumps`
  in two forms, `python-canonical` and `python-sorted`, so a digest or name-based UUID computed
  in a statement equals the one computed outside the database. A NornicDB extension.
- **Four graph functions of GDS and NornicDB (N152-431).**
  - `RETURN gds.graph.project(name, source, target, dataConfig, configuration)`,
    GDS's Cypher aggregation projection: a graph from the rows of any query, with
    computed relationships, labels and weights. It needs the write privilege, as
    `CALL gds.graph.project` does.
  - `gds.louvain.stream`: communities of a projected graph, with GDS's levels,
    seeds and community ids.
  - `gds.nodeSimilarity.stream` and `gds.nodeSimilarity.filtered.stream`: nodes that
    share neighbours, by Jaccard, Overlap or Cosine. The column `shared`, a
    NornicDB extension, names the shared neighbours of each pair.
  - `gds.nodeSimilarity.rows.stream`: similarity to one node over rows that the
    statement builds itself, with no projection, also by resource allocation.
    A NornicDB extension.
- **Embed a picture, or a document, on request (N152-1382).** With a multimodal model
  `db.index.vector.embed` also takes a list of text and image parts, those of the property
  `_embedding_content`, and gives one vector for them; up to 32,000 parts and 30 MB in the request. The third argument of
  `db.index.vector.queryNodes` and `queryRelationships` takes such a list too: a search with
  a picture. The picture is not stored, logged or cached. A second argument,
  `{inputType: 'query'}` or `{inputType: 'document'}`, says what the vector is for, also of
  a text; `query` stays the default. See
  [Pictures and Other Content Parts](docs/features/vector-embeddings.md#pictures-and-other-content-parts).
- Pause and resume automatic embedding without a restart: `CALL apoc.embedding.pause()`,
  `apoc.embedding.resume()` and `apoc.embedding.status() YIELD paused, pending`, or
  `POST /nornicdb/embed/pause`, `POST /nornicdb/embed/resume` and
  `GET /nornicdb/embed/status`, for administrators (#1021). Neo4j has no such command,
  so the procedures are NornicDB extensions under `apoc`. After the answer to a pause no
  further text of a node or relationship is let through to the provider until the
  resume, also after a restart, with another provider and after a restore; what was let
  through before is sent to the end and saved, and the rest stays pending. Where
  fine-grained access control is already in use, grant the new actions
  `embedding.pause` and `embedding.resume` first. See
  [Pause and Resume Automatic Embedding](docs/features/vector-embeddings.md#pause-and-resume-automatic-embedding).

### Fixed

- **An index on a relationship property stays right after a restart (N152-1508).** Since the
  changes of this version for values that many entries share, such an index gave a relationship
  twice when it was written after a start or a restore, and went on listing one that was
  deleted. It happened when more than 64 relationships had the same value: `count(r)` and
  `sum(...)` were too high, without an error. The stored data was right all the time. Nothing has
  to be rebuilt; each start makes these indexes from the stored relationships.
- **An outage of the embedding provider costs no text its embedding (N152-1388).** After four
  failed attempts, about 20 seconds, a text was given up for good, also when the provider was
  away or limited its requests. Now the provider is left alone for a growing time, and the texts
  wait for it. For
  `NORNICDB_EMBED_MAX_RETRIES` only a refusal of the text itself counts, and a failed save.
- **Texts that were answered before a later request of the same call failed keep their vectors
  (N152-1389).** They were thrown away and paid for again.
- **Other saves go on while a large one is written (N152-1104).** A transaction too large for
  one write batch of the store (more than about 50,000 stored entries or 4.8 MiB), such as the
  vectors of a long text or the deletion of many nodes, held up every other save until it was
  done, a login too. Other saves are now written and visible meanwhile. The large one still
  becomes visible all at once, after them. Saves of the same nodes and relationships still wait
  for it, and so does a second large transaction. The stored format is unchanged.
- **A statement no longer deletes the properties of nodes and relationships that it had read only
  in part (N152-1502).** Since 1.5.6, a statement that read nodes along a relationship in a
  subquery that only reads, `CALL { MATCH (:A)-[:R]->(b:A) ... }`, `EXISTS { }`, `COUNT { }`,
  `COLLECT { }` or `apoc.cypher.run`, and then wrote the same nodes, stored them with only the
  properties that the subquery had asked for. All others were deleted, without an error. With
  decay switched on, a reading by an indexed property, by `id()` or by `elementId()` did the
  same. A statement that had written and then read such nodes also returned null for stored
  values. With asynchronous writes, or for a user with fine-grained rights, it could end with
  "changed after transaction start" at every attempt instead.
  Further effects of the same cause: a relationship that was found by
  `db.retrieveRelationships` or `db.retrieveGraph` and then written lost its creation time, its
  confidence and whether it was made automatically, and took back what the same transaction had
  written to it before; a node or a relationship from `db.temporal.asOf` that was then written
  brought back its old values, and a `SET` of the present one from it stored nothing at random;
  one that was found by `db.index.fulltext.queryRelationships` or
  `db.index.vector.queryRelationships` while decay hid one of its properties could not be
  written; and `SET a = b` or `SET a += b` copied what decay hides of `b`.
  The store does not show what was lost: compare the property names of nodes, and the creation
  time and the confidence of relationships, with a backup made before 1.5.6 was installed.
  Until you update, read in one statement and write in the next one.
- **Kept versions outlive a kill and a restore (N152-1239).** With version history on, the first
  start after the server was killed, and every restore of a backup, set everything that had been
  changed back to an older version. `db.temporal.asOf` then returned no rows for the earlier
  states and the present values for the last replaced one, without an error. A start now leaves
  every right version as it is, with its number and its time, and repairs only wrong ones. What
  an earlier start or restore has set back can be read again after the first start with this
  version, if nothing has written it since. The store itself tells that, not the time of the
  last change. If it was written since, nobody knows which version is stored: its earlier
  states are lost, and a question for the time before that first start gets no rows instead of
  the present values. The same holds if its last change was part of a very large transaction
  (from about 5 MB or 50,000 written keys on). The log says how many of each that start has
  found, and names those whose earlier states are lost. What an older version has written again
  after the kill can have lost them without being named: see
  [Startup and Recovery Behavior](docs/user-guides/historical-reads-mvcc-retention.md#startup-and-recovery-behavior).
- A relationship or node with a deleted version beside its stored content is repaired by every
  start, no longer only by one that follows a crash (N152-1031). A version entry that cannot be
  read no longer keeps the store closed.
- **A statement may hold the same writing clause more than once again (N152-1454).** Since
  the changes of this version for derived values, a statement was refused with "Cannot
  establish the statement scope and result columns" when the same `SET` stood twice in it and
  wrote such a value, for example a count, or when one `MERGE` had two `ON CREATE SET` or two
  `ON MATCH SET`, or created a path whose properties read a variable of the same path. Each
  clause keeps the check of what it has read.
- **A word search with very many hits takes their values from indexes (N152-1068).** A search
  that returns, groups or filters by short properties read the whole record of every hit. If each
  property that it uses has an index of its own, the values now come from these indexes: 100,000
  hits with records of 3 KB took 1.9 to 5.3 s and take 0.7 to 2.3 s. Nothing stored changes.
- **Texts that wait for their embedding start no walk over all nodes any more (N152-1402).** While
  the queue looked for its next text it could meet one that waited for its next attempt or was in
  work. It then read every node of the store with all its vectors, and held its lock for that
  time: `apoc.embedding.status()`, `/metrics` and all embedding workers waited, for every
  database of the server. The queue now relies on its index of waiting texts, which it has just
  searched. If another worker removes the mark of a change made after the vector was saved,
  the queue restores it when the claim ends.
- **A finished HTTP request no longer stays in memory (N152-1438).** The server keeps short
  texts of a request, such as its statement in a cache, a name of a property or an open
  transaction. Each of them held the whole request, with every large parameter in it: 200
  small statements with a parameter of 5 MB held 954 MiB. The same holds for a text that is
  kept of a larger JSON document, for example from `apoc.convert.fromJsonMap`.
- A supported count used directly in `SET`, including through a `WITH` alias,
  is checked when a newer write lock advances the read cut within the same
  statement. A changed count fails the write. This does not establish general
  validation across statements, arbitrary scalar compositions or reducers,
  `CREATE` values, or rows dropped by a predicate.
- Retained mutation-read programs, source facts and worker domains count against
  transaction memory limits. Failed admission or cancellation prevents an ignored
  statement error from publishing earlier writes, and closing joins retained work.

- **A server starts again when its store holds two equal times or durations under a
  constraint (N152-1341).** Earlier versions accepted them; the start now names the first
  pair in the log instead of ending, and refuses new writes of that value.
- Two transactions that write the same date, time or duration at the same moment no longer
  both go through under a constraint on relationships (N152-1342).
- `MERGE` finds a relationship by a date, a local time or a local datetime instead of
  creating one more each time, and tells the same clock time with another offset apart
  (N152-1336).
- The lists that the condition of a `WHERE` makes for one row no longer add up over all rows
  against `db.memory.transaction.max` (N152-1305).
- A `COUNT` or `EXISTS` subquery inside a map literal gives the memory of its lists back once,
  not twice. A valid statement was refused with any memory limit (N152-1371).
- Temporal and duration uniqueness use the same value identity during constraint
  creation, writes and reopen. Async UNIQUE publication prepares pending holders
  before exposing the rule, preventing a duplicate that would make reopen fail.
- A retired property index falls back to the complete query view, including
  unlabeled MATCH. Cache fills that finish after close cannot resurrect old rows.
- Reopening includes reusable numeric IDs in the allocation ceiling; free-list
  scans advance safely across rollback, failed claims and restore.
- List and reduce memory accounting follows live owners and handoffs. Borrowed
  vectors, row values and aliases are not repeatedly charged as new payloads;
  initial, nested, simultaneous, capacity and final-copy allocations are checked.
  Quoted range calls keep their lazy consumer path and bound parameter errors
  retain their Cypher status classes.
- Staged cascade deletes retain relationship facts instead of full payloads;
  commit publication projects the current index owners' required predecessor
  values while preserving full history and recovery images.
- A kept result ends with every change of what it was made from (N152-1296). Until now the
  same statement could return the old rows for up to five minutes, also to the client that
  had made the change:
  - A statement that reads another database through `apoc.cypher.run` or
    `apoc.cypher.doitall` ends with a write there, and with a change of the search index or
    the search service there. One that reads a database on another server is not kept.
  - `db.indexes()`, `db.constraints()` and the other lists of the schema end with a schema
    command of any client, and `db.indexes()` with the end of the population of a vector index.
  - A search of relationships ends when their vectors have been made.
- Two searches whose filters, labels or property names differed only in where one of them
  ends, such as a filter on the value `Boston,London` and one on `Boston` and `London`, were one
  question for the result cache: the second was given the answer of the first (N152-1284).
- The graph functions answer as GDS does in more cases (N152-431).
  `gds.util.nodeProperty(graph, node, key, label)` is null for a node that does not
  have the label in the graph; until now it returned the value. FastRP rounds a list
  feature with an integer above 2^53, as it rounds a single number, instead of
  refusing it. Messages and a graph's schema print numbers as Java does: `1.0E7`,
  `1.0E-4`, `Infinity`, not `10000000.0`, `0.0001`, `+Inf`. A `propertyRatio` of
  NaN is refused.
- `gds.fastRP` takes `relationshipTypes: []` for no relationship and refuses an empty
  `relationshipWeightProperty`, as GDS does; until now it took them for every type and
  for no weight. It stops when its statement is cancelled, and what it holds counts
  against the statement's memory limit (N152-431).
- `CALL gds.graph.project` refuses a blank graph name and one with whitespace at an
  end, as GDS does; until now it made a graph with that name (N152-431).
- **MERGE no longer makes later writes copy a growing table (N152-1069).** The
  server kept each node that a `MERGE` of a single node with a label and a
  property had made outside an explicit transaction, without a limit, and each
  writing statement copied the whole table. After 20,000 such nodes the smallest
  write took 49 ms instead of 1.7 ms, and an import with `MERGE` got slower with
  every node. The table is gone; `MERGE` reads the indexes, the constraints or
  the label, as it did before it asked the table.
- `MERGE` finds a node that the same transaction created or gave the key when the
  uniqueness constraint is on another label of the pattern than the first. Until
  now it failed with a constraint violation. In the same case an explicit
  transaction keeps finding the node it has read after another client has changed
  or deleted it, where it created a second one if the node came from `CREATE`.
- `MERGE` by a duration under a uniqueness constraint or an index of that property
  alone, and by a byte array or a list of dates, durations or points under any,
  reads the label when it finds no entry, because no lookup of an index finds
  these values. Such a node is now found whoever made it, also after a restart,
  where a second one was created. A `MERGE` of a new value of these kinds gets
  slower with the size of the label.
- **A condition that calculates with a property finds its nodes.** `n.q % 3 = 0`,
  `n.q + 1 = 5`, `n.at.year = 2026` and `n.l[0] = 1` were read as a property of that
  whole name, which no node has. Without a label such a statement found nothing, and
  with a label nothing as soon as it had a `LIMIT`.
- **Names that differ only by upper and lower case are two names for an index too
  (N152-1300).** `WITH {q: 3} AS N MATCH (n:F) WHERE N.q = 3 RETURN count(n)` read
  only the `n` whose own `q` is 3, and `WHERE n.Q IS NOT NULL … ORDER BY n.q` left out
  the nodes without `q`.
- **A name that a scoped `CALL` was given can be given to a node inside it (N152-1467).**
  `WITH 0 AS a CALL (a) { MATCH (n:Article) WITH n AS a, n.id AS i WITH i RETURN a AS v, i }
  RETURN i, v.group` returned `null` for every group: `a` goes on through `WITH i`, and the
  planner did not know that, so it left out the properties read after it.
- **A value can have the name of the node it is taken from without costing more (N152-1467).**
  `WITH n.id AS n ORDER BY n` read every node whole, with all its texts, because the
  planner took the new `n` for the node as well. So did `RETURN ... ORDER BY` and a `WHERE`
  behind a `WITH`.
- **`ORDER BY` behind `RETURN` checks a parameter's type against the new name (N152-1467).**
  With `i = 1`, `WITH $i AS n MATCH (z:Article) RETURN z AS n ORDER BY n.title` was refused,
  because `n` was still taken for the number. Behind `WITH` it was not.
- **A search by `vector.similarity.cosine` answers the same with a vector index as without
  one (N152-1467, N152-1513).** The index only finds the best nodes or relationships now, and
  `WITH` and `RETURN` do the rest. Before, `ORDER BY s` without `DESC` gave the best first,
  only the first word behind `LIMIT` counted, `RETURN n.title AS s ORDER BY s DESC` still
  sorted by the score, and `round(s, 2)` was refused. **What changes for you:** a node without
  a vector has the score `null`, and as in Neo4j `null` comes first with `DESC`. Such nodes
  were left out. Add `WHERE s IS NOT NULL` behind the `WITH` to leave them out. The label is
  read instead of the index, with the same rows, when the index is not ready, in a transaction
  that has written, for a view of another time, when many scores are nearly equal where the
  `LIMIT` cuts, and when many nodes have no vector and the search does not leave them out. For
  relationships one without a vector is enough for that. Nodes whose property is no vector, or
  one of another width, are not in the index, so a search that uses it can go on without them
  instead of being refused.
  Every score is the one that the function gives, to the last digit. A text in place of the
  vector asked for, or a list that is no vector, gives the function's own error with an index
  too; until now the index sometimes took it. Embeddings that NornicDB makes itself are kept
  beside the properties of a node. The function never read them, but a search with
  `s > 0.5` found such nodes all the same, and one without a condition did or did not,
  depending on the index. Now it gives `null` for them in every statement, as for any property
  that is not there. Search them with `db.index.vector.queryNodes` or `db.retrieve`.
- **A similarity search uses the vector index when some nodes have no vector (N152-1533).**
  Without `WHERE s IS NOT NULL` one such node was enough to read the whole label: 3 seconds
  instead of a tenth over 50,000 nodes. Now only those nodes are read beside the hits of the
  index. The rows are the same.
- **A condition that few nodes meet no longer keeps the whole label in memory (N152-1467,
  part of N152-1452).**
  `MATCH (n:Article) WHERE n.part < 3 RETURN n.title` collected every `Article` before it
  tested the first. Comparisons, null tests, `IN` and the text comparisons, joined by `AND`
  and `OR`, are now tested as each node is read. Still as before: conditions with `NOT (...)`,
  `EXISTS` or other functions come after, a node is built before it is tested, one reader does
  the work, and reads through an index are unchanged. With limited rights only the memory
  gets less.
- **Names of variables and parameters that differ by case are different ones (N152-1467).**
  `UNWIND $rows AS row MERGE ... WITH $Rows AS r UNWIND r AS row MERGE ...` ran both parts
  over `$rows`, and `any(x IN ['a'] WHERE X * 2 > 1)` was refused because of `x`.
- **`RETURN DISTINCT n AS x ORDER BY x.title` is answered (N152-1315).** The property of a name
  that the clause gives was called unknown. Likewise `RETURN [n.id] AS n ORDER BY 'x' IN n` is
  no longer refused because `n` was a node before.
- **`RETURN size(labels(n)) + count(*) AS n` is refused, as in Neo4j (N152-1467).** What stands
  beside an aggregate has to be an item of its own. With another name than `n` the statement was
  refused before, too. Write `WITH size(labels(n)) AS l RETURN l, l + count(*) AS n` instead.
- **`ORDER BY` with a `LIMIT` sorts by what `RETURN` has made of the name
  (N152-1301).** `RETURN {q: 0 - n.q} AS n ORDER BY n.q LIMIT 2` took the first two
  nodes by their own `q` and then sorted those by the new value.
- The error of a multimodal provider that repeats a picture it has refused is cleaned of it:
  no 8 characters in a row of the picture's data stay, in the spelling in which it was sent. Until now up to 4 KB could reach the log, also from the embedding worker (N152-1382).
- The embedding worker needs less memory for a node with pictures: it no longer copies them
  to check them, and it checks each one once (N152-1382).
- A very large `LIMIT` or `SKIP` no longer reserves memory for the number itself.
  Statements such as `MATCH (n:L) RETURN n LIMIT 10000000000000` took all memory
  and ended the server, for a user with read access too; from 2^62 on they broke
  the connection. They return the rows there are, as do a vector search for more
  hits and a GraphQL page further away than there are.
- Qdrant `Search` refuses a limit of 2^63 and more, and `SearchGroups` a number of
  groups and points whose product does not fit, as too large. Until now they became
  a search for 10 points; `SearchGroups` then reserved room for all the groups.
- `lpad` and `rpad` refuse a length that no string can have, and one that goes over
  a memory limit of the transaction, before they build the text. Until now
  `RETURN lpad('x', 1000000000000, '0')` ended the server, and no limit stopped it.
- A negative `offset` for all nodes or all relationships in GraphQL is an error, as
  a negative `limit` is. It ended in an internal error.
- **A large transaction needs less memory for nodes with long texts or lists.**
  Changing one small property of a node, or deleting it, made several copies of all
  its properties while the transaction was open and during its COMMIT. The
  transaction now holds an unchanged text or list of a node once, the count of nodes
  and relationships uses the images the transaction already holds, and a unique
  value that does not change needs no lock of its own. When it ends, the transaction
  lets go of its images and encoded records, even if a client keeps it. What a
  transaction sees, its conflicts and the journal's format are unchanged.
- **The timer of an ended transaction no longer keeps it in memory.** The stopped
  timer of the transaction timeout could hold a committed or rolled-back
  transaction with everything it had changed until the timeout was over. The timers
  of a Bolt transaction timeout, of an HTTP transaction and of a remote participant
  let go of what they refer to in the same way.
- A subquery that tests a label of the node a search yields, such as
  `EXISTS { MATCH (m) WHERE node:Article }` or `COUNT { ... }`, saw that node without
  labels when the statement used nothing else of it, and answered false or 0. Behind
  `db.retrieve`, `db.rretrieve` and `db.index.fulltext.queryNodes` since 1.5.6. The same
  happened to a yielded name that is also a word of the language (`YIELD node AS end`),
  and `end {.*}` was an empty map.
- A `LIMIT` behind a full-text procedure also limited a search inside the same statement:
  `RETURN COUNT { CALL db.index.fulltext.queryNodes(...) ... } LIMIT 5` counted 5. With
  `SKIP toInteger(rand() * 5)` the page could be too short.
- **A full-text index keeps its copy in memory while it is searched (N152-1470).** The copy was
  given up although memory was not short, because garbage counted as memory in use. Then every
  search read the whole index for itself, which took more memory than the copy. Now only what a
  collection cannot give back counts, searches share one reading, and while memory is short a
  copy goes only when no search uses it. For Go programs: `memory.RegisterRetainedCache` takes a
  `func(Budget, bool) (int64, int64)` now, and `memory.Sample` has a new field `Reclaimable`.
- **A full-text search stays fast beside writers (N152-1448).** `db.index.fulltext.queryNodes`
  and `queryRelationships` lost their prepared copy of the texts to commits that came at the
  wrong moment, or to many of them, and read the whole index again for every question. Every
  question now reads at one published state what changed since the last one. The search service
  prepares the copies at the start and after `CREATE FULLTEXT INDEX` and keeps them up to date;
  until then `SHOW INDEXES` says `POPULATING`, and `db.awaitIndexes` waits. With
  `NORNICDB_ASYNC_WRITES_ENABLED=true` nothing changes.
- **A full-text query reads words outside ASCII as Neo4j does (N152-1038).**
  `db.index.fulltext.queryNodes` and `queryRelationships` cut a question inside letters such
  as Р, х, à and Š, and compared all letters but A to Z with their case: `Рецепт` found every
  Russian text, `über` did not find "Über uns". Every operator now reads letters, whatever
  their case, and `~1` allows one letter instead of one byte. A regular expression still takes
  letters that share a capital, such as σ and ς, for one; Neo4j tells them apart. No index
  needs a rebuild.
- `node.has_embedding` behind `db.retrieve` answered false for a node that was written
  with vectors but without a count of them, where `MATCH` answers true.
- A paged search that was asked while its index was still being filled, such as
  `db.retrieveRelationships` just after a rebuild, could end after its first page and say
  that this was all (N152-1142).
- A time limit did not end a search while it looked up the words of the question in the
  texts of its hits (`matches`). It took effect only after the last hit. It is looked at
  before each text now, and after the last one (N152-1138).
- A scan for nodes that need an embedding, for example after
  `db.nornic.embedding.enabled` was switched on, found only as many nodes as fit into one
  transaction, in one measurement about 52,000 of 250,000, and none at all if an existing
  node of the same store was updated while it ran and the two conflicted. The others stayed
  without an embedding until a later scan and were not counted as pending.
- `db.nornic.embedding.enabled` now takes effect when it is changed while a database with
  a store of its own is stopped.
- A stopped database (`STOP DATABASE`) was still embedded: its nodes if it is in the shared
  store, its relationships in either store. Now nothing of it is sent, and its nodes are not
  counted as pending. When it is started, they are taken up without a further step. That is
  so on disk, in memory and in a cluster. Nodes whose database does not exist, for example
  after an offline import, wait in the same way for `CREATE DATABASE`.
- The text of a node was sent although the node had been deleted, had been given an excluded
  label or had lost its database after the queue had taken it up. The setting, the labels
  and the stored node are now checked before each request to the provider.
- A node whose embedding had failed was given up when its database with a store of its own
  was stopped before the next attempt. It is now embedded after the start.
- **The reranker's scores are shown as it gave them, and `rerankMinScore` is compared with them
  (N152-1441).** When the reranker scored its candidates less than 0.05 apart, or had only one,
  `db.rerank` returned the scores it was given as `cross_score` and `final_score`, and
  `rerankMinScore` let pass what the reranker had rejected. Searches showed no score of the
  reranker in that case. When a language model answered with an order but no scores, made-up
  scores (1, 0.5, …) were shown and compared with the minimum. In a continued search a hit that
  the minimum had rejected could come back. All kinds of reranker now follow the same rules.
  **To know when upgrading:**
  - `cross_score` of `db.rerank` can be **null**: when no reranker is configured, for a candidate
    that the reranker left out of its answer or that has no `content`, and when a language model
    answers with an order but no scores. Until now the given score, or the made-up one, stood there.
  - `db.rerank` has a further column at its end, `final_score_source`: `reranker`, `candidate`
    (`final_score` is the score you gave), or `reranker_order` (the same, but the row's place is
    the reranker's). Go by `new_rank` for the order: `final_score` needn't fall.
  - Hits of `db.retrieve`, `db.rretrieve`, their graph forms and pages, `POST /nornicdb/search` and
    gRPC have a new field `rerank_score`, or null. `rrf_score` is now always the score of the
    fusion; until now it held the reranker's score after a rerank.
  - A search or `db.rerank` with `rerankMinScore` can return fewer rows than before, or none. More
    rows can come back, too: with negative scores of a reranker over HTTP, and from a reranker that
    gave only an order, whose made-up scores the minimum no longer rejects. A
    search with `rerankMinScore` above 0 whose reranker gave only an order returns its hits in that order, not
    compared with the minimum, with the new `fallback_reason` `rerank_min_score_not_applied`,
    unless another reason says more. `failClosed` doesn't cover the reranker.
    Method and reason are those of the whole search. A `rerank_score` says that the reranker
    scored the hit; null doesn't say whether the hit was compared with the minimum.
  - **Hosted rerankers over HTTP, such as Cohere, now rerank searches.** They are first asked at
    their health address (`/health` in place of `/rerank`; Voyage is not asked). That request carried no key and
    had to answer 200, so with a server that wants its key everywhere, or has no such address,
    `db.rerank` worked but searches could stay without a rerank, without any reason. Now the key is
    sent, and any answer below 500, after redirects, counts: with such a server the order, the scores and the
    number of hits of your searches can change, and searches make paid calls: none for a kept
    answer, several for a long question or for deeper pages.
  - **A reranker that can't be reached is reported.** With no connection, no answer in five seconds
    or a 5xx at that address the search is still answered without comparing its hits with the
    minimum, but now gives `rerank_failed`, unless a failed embedding or search says more, and no
    cache keeps it. Of a continued search that concerns the pages that were reranked during the
    outage, while the reason stays for the later ones, too. Until now there was no reason. The reranker
    is asked only when a rerank is about to be made: once for a search, for a long question once for
    each query chunk until one can't reach it, and by a cursor again for each page that needs one. A
    first page that the start of the cursor doesn't fill can ask twice. A reranked answer that a cache
    has kept is given during the outage, too.
  - In a continued search with a reranker the first step that finds a hit decides about it, for good: its order,
    its scores, and whether the minimum rejects it. In the mode `ranked_then_id` with a reranker a
    hit stays in the ranked part with its score also when a deeper step doesn't find it again;
    until now it moved to the catalogue without one.
  - Equal scores keep the given order with every reranker. Scores exactly 0.05 apart, such as 0.55
    and 0.60, are no longer taken for close ones. A reranker over HTTP no longer loses its
    candidates with negative scores when no minimum is configured. A configured `MinScore` below 0
    now applies to the local, language model and Voyage rerankers, too; they ignored it.
  - `fallback_reason` names the reason that says most, in every kind of search: a failed embedding
    or search, a failed rerank, a missing embedding, a minimum that wasn't applied, and then the
    others. So a graph search without an embedder says `no_embedder`, no longer
    `rerank_scores_flat`.
  - `POST /nornicdb/search` gives the search method in the header `X-NornicDB-Search-Method`.
  - **An answer from an outage is no longer kept (N152-1515).** `db.rretrieve` and
    `db.rretrieveGraph` when the call of the reranker failed answered without the minimum, with `rerank_failed`. The
    Cypher result cache repeated that for five minutes to the same statement, also after the
    reranker was back. Now no cache keeps an answer that rests on a failed rerank, a failed hybrid
    search or a failed embedding of the question.
  - The columns and fields are new: a client that reads `CALL` or `YIELD *` rows by a fixed width,
    refuses unknown JSON fields, or knows only the earlier reasons has to be adapted.
  - gRPC asks for each request whether the database has a reranker. It asked once, when the server
    started, for the default database: a server started while the reranker was down never used it.
  - **Go only: a reranker of your own doesn't compile until it is adapted.** `Reranker.Rerank`
    returns `[]search.RerankAnswer`, what was said about each candidate, instead of
    `[]search.RerankResult`:

    ```go
    // before
    search.RerankResult{ID: c.ID, OriginalRank: i + 1, CrossScore: score, FinalScore: score}
    // after
    search.RerankAnswer{ID: c.ID, OriginalRank: i + 1, Verdict: search.RerankScored(score)}
    // after, for a reranker that gives an order and no scores; place starts at 1
    search.RerankAnswer{ID: c.ID, OriginalRank: i + 1, Verdict: search.RerankPlaced(place)}
    ```

    It needn't sort or filter any more: instead of marking candidates `Filtered`, give it a method
    `MinimumScore() float64`. Code that calls `Rerank` of a built-in reranker itself gets the same
    new answers, unsorted and unfiltered. The type `voyage.RankedCandidate` is gone, and
    `voyage.PassThrough` returns no scores any more: read them from your candidates.
    What `Service.RerankCandidates` returns keeps its fields, with two new ones at the end, so
    literals have to name their fields: `Scored` says whether `CrossScore` is a score of the
    reranker (it is 0 otherwise, until now the given or a made-up one), `Placed` whether it gave
    the place. `nornicdb.SearchResult` has the new field `RerankScore` before `Relationship`; a
    literal of it has to name its fields, too.
    With `RerankEnabled` a search now asks your reranker's `IsAvailable` before its first rerank, as
    often as said above. If it says no, the reranker isn't called, and the reason is `rerank_failed`,
    unless another reason says more. `Enabled` can be asked for a search that then reranks nothing, too.
    Without a reranker `RerankEnabled` changes nothing; a node search was cut to `RerankTopK` hits.
    So a search function of your own that you give to `SearchTextContinuation` has to keep to its
    `Limit` then, too, as it always had to without `RerankEnabled`.
- **A search hit is read without its stored vectors on a server, too (N152-1418).** The layer
  that a server puts around every database did not pass on that the store can read a node
  without its vectors. So `db.retrieve`, `db.rretrieve`, their pages, POST /nornicdb/search,
  the gRPC and GraphQL search and MCP `discover` read every hit with all of them, one after
  the other: 100 hits with 400 vectors each took 4 s instead of 8 ms. The first page of a
  grouped search read every node of the database that way and could end with "result stream
  capacity exceeded". The same holds for a server in a cluster and for a user with limited
  rights. Some answers change with it:
  - `has_embedding` of a hit is now what MATCH says of the same node. It was false for vectors
    stored within the node without a number of chunks, and true for an embedding whose first
    chunk is empty but which states a number.
  - A damaged stored embedding no longer ends a search for whole nodes with an error; the hit
    is returned. The damage still shows when the search index is built, that of the metadata
    also in MATCH and in a search with `matches: false` that returns single properties.
  - A page by ID or by group no longer lists nodes that are hidden or have faded, so its totals
    can be smaller.
  - In a cluster, results now count as accesses for the ON ACCESS rules of a promotion policy,
    so the scores that depend on them can change there.
- Nodes with an excluded label were embedded after a node had failed and a scan had found
  that one again.
- A regeneration by a caller held up the queue for about half a minute if it met a node
  that had just been embedded.
- A failed node had no further attempt while another node was written again and again during
  its embedding. The two now take turns.
- A node that could not be read lost its place among the nodes that wait for an embedding,
  or held up all others behind it. It now keeps its place, the others go on, the failure is
  logged, and it is tried again after growing breaks.
- **New texts are embedded while other clients write without a pause (N152-914).** The
  embedding worker is woken once the writes have paused for two seconds
  (`NORNICDB_EMBED_TRIGGER_DEBOUNCE`), so that a text written several times in a row is not sent
  each time. Every write to any node began the wait anew, so under steady writes new texts were
  missing from search by meaning until the scan of every 15 minutes. The worker is now woken
  four seconds after the first write at the latest, twice the setting. A write no longer starts
  a scan of all nodes.
- A text that was written while the embedding rule changed is embedded, or left out, by the new
  rule, also if its transaction was open during the change. Before, it could wait for a later
  scan. `DB.SetEmbeddingLabelPolicy` on a running database looks for the nodes the new rule
  includes.
- A text that was written just when the embedding worker left its node out, or found it gone, could
  lose its place among the nodes that wait (N152-914). So could a node whose deletion through a
  database view had failed, and one whose embedding was reset when the server ended. They waited
  for the next scan.
- **A store could stand still for good (N152-1516).** The search for the next text to embed, a
  node that the queue gave back or a scan found, and the start of a database's size accounting
  could wait for each other, and then every write to the store waited as well. A write no longer
  waits for the search.
- A node that was hidden (`kp.suppress`, a decay rule) when its turn came is looked for again when
  it is shown by hand, or when its stored flag goes (N152-914). Before, it waited for a later
  scan, and so does one still that a decay rule has hidden by its age alone, without a flag. A
  text that had failed keeps the wait for its next attempt.
- For Go programs: `FindNodeNeedingEmbedding` of a store or a view returns the node that `GetNode`
  gives, and takes the mark of one that is hidden or gone (N152-914).
- A reset of the embedding queue starts as many workers as are configured, and none if none are or
  their start is held back. It always started one (N152-914). A relationship that is embedded
  beside a reset no longer reads the queue's state while that is replaced.
- **Scans for nodes without an embedding never run two at a time, and none begins while a
  restore replaces the store (N152-914).** A request that comes during a scan is served after it.
  Each end of a restore asks for one, also if the restore failed. The next one by the clock, and
  the repetition of one that failed, are timed from the end of the last scan.
- Labels that are excluded for the whole server were embedded in a database after its
  `db.nornic.embedding.enabled` had been switched off and on again.
- **Writes no longer wait while the journal is read after a snapshot (N152-1060).** At the end of
  a recovery snapshot every record of the journal was read under the lock that each COMMIT needs.
  With a long journal, or one of many small records, all writes stood still for seconds. Now only
  what has come in meanwhile is read under that lock, as a rule at most 1 MiB, and the journal is
  rewritten only where asynchronous writes have left an open list of property names in a file that
  retention keeps. It is never more than 32 MiB: if the journal grows as fast as it can be read,
  the log says so and the next check tries again.
- **Writes go on while an online backup runs, also when the automatic compaction checks the store
  (N152-1057).** The backup held a share of the lock that every COMMIT needs, from its beginning to
  its end. Each check of the compaction waits until nobody has a share, and while it waits no new
  write gets one: with a large store no write was carried out for minutes. The backup takes no
  share any more. A program that restores through the storage package itself while a backup runs
  is now refused after 30 seconds instead of waiting; the server waits as before.
- **A full backup of a server with several databases is of one moment (N152-1368).** Databases with
  a store of their own were copied one after the other while writes went on, each from the moment
  at which its turn came. After a restore, records that name each other across two databases did
  not fit together: in ten of ten backups of a busy server some hundred nodes named a point of a
  vector collection that was not in the copy. `POST /admin/backup` and the full Qdrant snapshot,
  plain and encrypted, now fix the state of all stores at once and then copy it. Writes wait only
  while that state is fixed, which takes well under a millisecond as a rule, and the backup does not
  wait for a large commit. With asynchronous writes (`async_writes_enabled`) a backup of a single
  store could miss a confirmed write in the same way and hold a later one; that is repaired as well.
  There new writes are stored directly until the state is fixed, and the backup can have to wait for
  a large commit. The format of the backup is unchanged.
- With asynchronous writes, a COMMIT that is stored directly could fail with "conflict detected"
  although nobody else had changed the node: an earlier write of the same client was applied from
  memory after the transaction had begun, while other writes were still waiting there. A COMMIT
  that writes a node with a temporal constraint, for example, is stored directly.
- A start checks a journal of many small records faster: it reads them in blocks instead of four
  file operations for each record, twice.
- A roll-over of the journal that fails before its new file is listed, for example on a full
  disk, no longer leaves the journal closed until a restart.
- **A damaged journal record no longer takes the records behind it along (N152-1257).** When the
  journal was shortened after a snapshot and one of its records could not be read, everything
  behind that record was dropped without an error. Now nothing is removed, and the log names the
  file and the record. The next check writes a snapshot that covers the damaged file and frees
  the journal. A start and a rebuild could also go on without the records behind such a damage in
  a finished journal file, without records that were cut off at its end, or without one that is
  missing in the middle. They now refuse it and name the file. The list of the journal files has
  the number of records for this; a file that an older version has listed has none, and there a
  record missing in the middle still goes unnoticed.
- `storage.RecoverFromWAL` and `storage.RecoverWithTransactions`, two rebuilds for programs, now
  refuse as the rebuild of the server does if the snapshot is missing or older than the part of
  the journal that has been removed. They used to return an incomplete store without an error.
- A damaged record in a journal file that a snapshot covers and only journal retention keeps no
  longer stops a start or a rebuild: both read only the beginning of its first record, for the
  format.
- A changed byte in the header of a recovery snapshot could make a rebuild leave out journal
  records without an error (N152-1281). New snapshots repeat the number of their last record at
  the end, and a rebuild that finds the newest snapshot damaged takes the next good one. A
  snapshot from an older version keeps the fault until the next one replaces it.
- The list of the journal files (`wal/segments/manifest.json`) has a checksum, because a start now
  reads only the journal behind the last snapshot and goes by this list. See
  [when something fails](docs/operations/wal-compaction.md#when-something-fails). v1.5.6 can still
  open the store: it ignores the checksum and writes the list without it.
- The snapshot that a damaged store would be rebuilt from is never pruned, also if it is older
  than `NORNICDB_WAL_SNAPSHOT_RETENTION_MAX_AGE` (N152-1258). `storage.PruneOldSnapshotFiles`
  chooses it by its number, not by the date of the file. A store without such a snapshot, for
  example after a native restore, gets one at the next check (N152-1259).
- If the journal cannot be shortened after a snapshot, the next check repeats only that step,
  after it has read the snapshot to its end and synced it. It used to write another copy of the
  whole store each time, without a limit on their number (N152-1259).
- **An exact vector search over vectors in files no longer reads all of them when they
  do not fit in memory (N152-1248).** It goes over int8 codes, a quarter of the size,
  and reads only the vectors that can be hits: with 50,000 vectors of 2,048 numbers and
  room for 300 MiB of file pages a search with 50 hits takes 0.04 to 0.07 s instead of
  1.9 to 2.3 s. So do indexed searches while there is no graph. An indexed search by a
  property, for the vectors at that property, still reads all of them. Hits and scores are
  unchanged, and the order but for equal scores (N152-1280).
  The server makes the codes in the background and keeps them beside the vectors (N152-1468).
- **Vector queries return hits with equal scores in one order, that of their IDs
  (N152-1280).** For indexed searches for nodes, for `MATCH ... ORDER BY` over a vector
  similarity and for `db.index.vector.queryRelationships` the order was left to chance,
  and with it which of them a limit kept. With a limit, relationships whose scores differ
  only in the last digits are now chosen by these scores and not by a rougher ranking.
  One case stays as before (N152-1287): when a filter or a label leaves few nodes, and
  the vectors for one index lie partly at a property and partly under a name, or nodes
  have vectors under several names, an indexed search can miss better nodes and those with
  lower IDs, and return its hits out of the order of scores and IDs.
- **An indexed vector query no longer returns a node more than once.** When the graph did
  not reach all nodes, and fewer than the limit had the label or passed the filter, the
  search added the nodes with a vector at the queried property with every further block of
  candidates: 3 matching nodes came as 10 rows with a limit of 10, also from
  `db.index.vector.queryNodes`.
- **The search service keeps nothing for nodes and relationships that no search
  can find (N152-1171).** It kept the labels and a record of sizes for every node
  and a record of sizes for every relationship of a database, also for those
  without a text and without a vector: 248 bytes for each such node and 121 for
  each such relationship in our measurements. Labels are now kept only for nodes
  in the word index or with a vector, and equal lists of labels are kept once.
  Sizes are kept only while one of the limits `db.nornic.memory.index.*.max` is
  set, or for vectors in memory, whose bytes the search status shows. Of a node that
  a limit refused or that could not be read, only the ID is noted. The answers of the
  server and what a limit refuses are as before. The first start with index files of an earlier
  version takes over what is needed of them. Before you go back to an earlier
  version, remove the saved index files if some clients have limited rights: until
  that version has indexed afresh, the number of reads in their profile can tell
  whether a hidden node has an indexed text or a vector.
- **The reads of a limited client no longer show that a hidden vector exists
  (N152-1171).** When one of the limits `db.nornic.memory.index.*.max` had refused
  the vectors of a node, an exact vector search of a client that may not read the
  whole graph no longer read that node. The number of reads in its profile then fell,
  also for a vector the client may not see. The store alone now decides which nodes
  such a search reads. Its hits and scores are the same. (A program that uses the
  search package by itself can find a new node before the search was told of it.)
- **The error of a search names no node that the client may not see (N152-1171).**
  When a search could not read a node, the message for a client with fine-grained
  rights had its ID, also of a hidden node. It now says only that a hit could not be
  read.
- An exact vector search of a client that may read the vector of a version under a
  temporal constraint, but not its period, no longer finds a version that is not
  valid while its write still waits for the search index (N152-1171).
- A search build that failed and is tried again no longer counts vectors of nodes
  deleted meanwhile against the index memory limits (N152-1171).
- `MATCH (n:L) RETURN n LIMIT k` counts the nodes that match when they are read. Over a
  store that lists the IDs of a label but does not stream its nodes, a hidden node ended
  the statement with "not found", and a node that had just lost the label took the place
  of another. The server's own stores stream them (N152-1171).
- A statement that is cancelled or runs into its timeout answers with that, and
  with nothing else (N152-1266). Before, a traversal that was stopped before it
  had found a row ended the statement as if there were none: its caller got the
  error, but the empty answer went into the result cache, and everyone who sent
  the same text within the next five minutes got it. A text read half way could
  be called invalid, or be kept that way for the whole process.
- Choose the index of a lookup from a condition that is read once for each
  statement (N152-1150). A `MATCH` behind another clause read the text of its
  `WHERE` again for each row: a value of 8,000 characters in the text made each
  row cost half a millisecond more. Whether an index exists is still asked for
  each row.
- Prepare the body of `COLLECT { }`, `EXISTS { }` and `COUNT { }` once for each
  statement (N152-689). Until now each row split the body into its clauses, bound
  its names and chose how to run it anew. A statement keeps up to 1,024 texts;
  beyond that, a text is read for each use, as before.
- Prepare the body of `CALL { }`, also of one inside another, and an
  `OPTIONAL MATCH`, `SET`, `REMOVE`, `DELETE` or `MERGE` once for each statement
  instead of once for each row (N15-21).
- Let the rows of a statement that only reads share the set-up of a subquery's body
  or a `CALL { }` (N152-689, N15-21): its executor, its context and the operator of
  each `MATCH` serve one row after the other, up to four free set-ups of a body. A row only puts its values in, and they
  are taken out again when it ends. A statement that writes and one under `PROFILE`
  set the body up for each row, as before; so does a body in which a procedure ran,
  or a function of a plugin that gets the context, because such code may keep it.
  Where a memory limit is half used, nothing is kept, and what is kept goes when
  the statement needs the room. Still worked out for each row are the conditions a
  row has met before it is written, the items of a `SET` and the values in a
  pattern's property map.
- **A transaction no longer keeps every node of a label it has read.** An
  explicit transaction kept all whole nodes of each label it scanned until it ended,
  so reading 1 GB of nodes took 3.2 GiB. Now it keeps what a complete read of a label
  gave only up to 8,192 nodes, and 32 MiB for all such reads together. A second read
  of a larger label in the same transaction reads the same snapshot again.
- **A large Bolt answer goes out while it is made (N152-414).** Until now
  the server built the whole answer first in an explicit transaction, and when a
  client asked for all rows at once.
  - Rows are sent in batches, in both kinds of transaction and for every fetch size. A
    batch ends after 1,000 rows, or with the row that brings its estimated size to 1 MiB. `RETURN *`, `SKIP` and a `LIMIT` above
    1,000 stream as well.
  - With a memory limit (`NORNICDB_MEMORY_APPLICATION_SOFT_MAX`), an answer that is
    being sent in an explicit transaction is no longer checked, as in auto-commit
    before for more than 1,000 rows. In auto-commit this now also holds for up to
    1,000 rows that are together larger than 4 MiB. A complete answer is checked as
    before, and so is the rest of an open answer that the next statement of its
    transaction makes the server keep.
  - `PULL` and `DISCARD` ask for no memory of their own. When the limit was used up,
    a client could lose a finished answer at its next `PULL`. In an explicit
    transaction the rows a client has taken no longer count.
  - When a transaction ends by a timeout or `TERMINATE TRANSACTIONS`, its open
    answers give back their memory at once, not with the client's next message.
  - As in Neo4j, an error past the first rows now arrives with the `PULL` that
    reaches it in an explicit transaction too, not with `RUN`.
  - `NORNICDB_BOLT_STATEMENT_TIMEOUT` (off by default) now includes the time the
    client takes to read an answer in an explicit transaction, as it already did in
    auto-commit.
  - The query result cache does not keep an answer that streams.
- **A client that takes rows is not idle (N152-1223).** An explicit transaction was
  ended by `NORNICDB_TRANSACTION_TIMEOUT` (30 s) while its client was still reading an
  answer, and the `COMMIT` failed. The time now starts again with every `PULL` and
  `DISCARD`, however few rows it takes, and with every batch of rows that one `PULL`
  sends, also for an answer that is complete before the first row goes out, as after
  `ORDER BY`. A client that stops reading is ended as before.
- **`UNWIND` and `SKIP` no longer hold every match of a `MATCH` (N152-1221,
  N152-1272).** `MATCH (n) UNWIND labels(n) AS l RETURN l, count(*)` kept all nodes
  until the last one was read, and `RETURN n.k SKIP 299995 LIMIT 5` all skipped ones.
  The nodes now go on one by one while the scan reads them. A `MATCH` with a `WHERE`
  still collects its matches first, and the scan of a label that at least half of the
  nodes carry still holds up to 128 MiB of them.
- **Rows outside `SKIP` and `LIMIT` are not computed, as in Neo4j,** unless the clause
  sorts, aggregates or has `DISTINCT`.
  `UNWIND range(1, 2000) AS i RETURN 1 / (i - 1500) AS a LIMIT 1000` failed with a
  division by zero in row 1,500; now it returns its 1,000 rows. A volatile value,
  such as `SKIP toInteger(rand() * 2)`, is drawn once for each run of its clause.
  A result without rows is an empty list, also that of an aggregate that has no group.
- **`SKIP` and `LIMIT` hold for a count that is answered without its rows.**
  `MATCH ()-[r:R]->() RETURN count(r) LIMIT 0` and `MATCH (n:L) RETURN count(*) SKIP 1`
  returned the count instead of no row, also inside `COUNT { }`.
- **`LIMIT` no longer costs rows when the condition uses the path or a random number
  (N152-1277).** `MATCH p = (n:L) WHERE n.q > 20 AND length(p) = 0 RETURN n LIMIT 5`
  read five nodes and tested them afterwards, so it could return none.
  `WHERE rand() < 0.5 … LIMIT 5` tested each node twice and returned too few. Both
  hold for `ORDER BY` an indexed property as well.

### Performance

- **A start reads the store once (N152-1037, N152-843).** The counts, the newest version of each
  database, the uniqueness rules, the node indexes and each index of relationships used to read
  all nodes or relationships for themselves, one after the other. Now up to eight goroutines
  read them once for all of these, and decode only the properties that a rule or index names.
  In our measurement (100,000 nodes, 200,000 relationships, a slow disk) a store was ready
  after 38 seconds instead of 56, and after a kill instead of 136.
- **After a kill nothing is rebuilt that is right (N152-843, N152-1102).** The same reading
  compares the counts, the label index and the versions with what is stored. Temporal indexes
  are built again only in databases that have a temporal constraint. The first start after
  `nornicdb-admin database restore` gains as well.
- The long steps of opening a store say in the log that they are under way when they take longer
  than a second, again every ten seconds, and at the end how long they took: opening the files,
  loading the IDs, the one reading, reading the journal, looking for commits that the store
  lacks, the recovery snapshot, the temporal indexes and the repair of versions. The one reading,
  the commits and the repair also say how far they are.
- With vectors in files, the search service no longer keeps a second copy of its
  tables of labels and vector names in memory (N152-1168): about 476 bytes for each
  vector with one name in our measurement. A save makes one copy to write from, no longer two. A database with
  relationships and without a vector had such a copy too.
- Need less memory for imports, flushes and compactions. A table that is being
  written keeps its finished blocks. Before, every uncompressed block stayed until
  the file was complete, synced and opened, with Snappy and Zstd also a worst-case
  output buffer for each of them (N152-1213, N152-1200, N152-1201, N152-1212).
- **`LIMIT` ends the read when the condition has a parameter (N152-1277).**
  `MATCH (n:L) WHERE n.q > $x RETURN n LIMIT 5` read every node of the label; only
  with the value written out it stopped after five.
- **The word index keeps the words of a document once, and no copy of its text
  (N152-1169, N152-1170).** Beside its postings it kept, for good, the spelled words of
  each property and the whole text. Now each document has the numbers of its words and a
  digest of each property. 40,000 texts of 128 words take 1.9 KB each in the index, no
  longer 5.7 KB, and 2.1 KB in the saved file, no longer 6.2 KB. A change of one property
  of a long node analyzes that property only, in every script. Word searches find the
  same, in the same order and with the same scores, also for users with limited rights.
  One thing is counted differently: a word that one property has more than 65,535 times
  weighs as 65,535 when a combined search chooses its clusters.
  The first start after the upgrade builds the word index anew once and keeps saved
  vectors and their graph; so does a start of an earlier version with the new file.
  `db.nornic.memory.index.bm25.max` counts what is kept of a node's text, never more
  than the bytes of the text as before: nodes that fitted a limit still fit it, and long
  texts take less of it.
- **A search says faster where the words of the question stand in its hits, and texts are
  indexed faster.** For `matches` of `db.retrieve` and `db.rretrieve`, `POST
  /nornicdb/search` and gRPC, each letter of a hit was normalized by itself and each word
  stemmed again every time it came. Now both are looked up once and remembered. 300 hits
  of 124,000 Cyrillic letters with a Russian stemmer take 1.2 s, no longer 6.2 s, and 20
  such hits 71 ms, no longer 392 ms. The word index is built two to six times as fast from
  texts with a stemmer or in other scripts than ASCII. The words and their places are the
  same, so this change needs no new index. The remembered stems take at most 4 MiB for
  each text that is indexed or searched at the same time.
  A stemmer plugin that exports `Stem` and `StemTokens` is asked through `Stem` now. If
  the two give different stems, package it again under a new version: see
  [BM25 Stemmer Plugins](docs/user-guides/bm25-stemmers.md#runtime-contract).
- **A search that compares all vectors no longer starts slowly after a restart, or when
  memory is short (N152-1468).** The int8 codes of vectors in files are kept in
  `vectors.vec.codes` and go where the vector file goes; every start made them anew, and
  the first search read the whole vector file and kept it in memory. Vectors and codes that
  are not in memory are now read in pieces into small buffers, by several readers at
  once. Hits and scores are unchanged. On a server with enough memory for
  all vectors, later searches after a restart take about two and a half times as long as
  before, and 16 at once about three times, as long as the vector file is not in the cache
  of the system: it is read in pieces and not kept, so memory comes before speed here. Where
  its pages are in memory, a search reads the vectors there. On macOS and the BSDs nothing
  changes. The codes take about a quarter of the size of the vector file on the disk (more
  with fewer than about 16 numbers), for databases whose searches go over the vector file;
  the search status shows it in `vector_storage`, and the log says at a start whether they
  were taken over, if there are any. After the update the codes are made in the background once a first search
  has gone over the vector file, and that search is still slow. Equal vectors of one
  node now come in one order, that of the vector file.
- `OPTIONAL MATCH … LIMIT 5` ends its read like `MATCH`; it read the whole label or
  every path.
- `WITH n LIMIT 5 WHERE …` reads five nodes and tests those. The `WHERE` made the
  `MATCH` before it read the whole label.
- `LIMIT` ends the read behind an index too (N152-1145). A condition that an index
  answers read the node of every match before it kept the first five, which could
  make a statement slower with an index than without one.
- `ORDER BY` an indexed property with `SKIP` reads the rows up to the end of the page
  from the index (N152-1056). Every page after the first read and sorted the label.
- **A transaction keeps using a property index for ranges, `IS NOT NULL` and `ORDER BY`
  after a node has been written (N152-1417).** After its first write to any node, or once
  another client had committed one, `MATCH (n:L) WHERE n.q >= $a AND n.q < $b` read every
  node of the label. The index now gives the entries as the transaction sees them, as it
  did for equality. The label is still read where that is less work, for example when more
  than about a quarter of a large label or a twentieth of a small one is asked for, and
  where more than the entries decides: at an end of a relationship pattern while the
  transaction holds a node locked and others have committed, and after a `MERGE` of a node
  that is newer than the transaction. A transaction whose first read is a range that finds
  nothing now keeps its snapshot, as after any other read.
- `ORDER BY … LIMIT` no longer walks an index in its order when another index lists the
  few nodes that can pass: `WHERE n.q > 0 AND n.g = 7 … ORDER BY n.q LIMIT 5` read the
  order up to the first of them. Compared for equality, `IN` and `id()`, not for ranges.
- `LIMIT` ends the read of a relationship pattern with a condition (N152-1295).
  `MATCH (n:L)-[:R]->(m) WHERE n.q > 0 RETURN m LIMIT 5` followed every relationship
  of the label. It reads the start nodes as it needs them and counts only paths that
  have passed the whole `WHERE`.
- A clause with `LIMIT 0` works nothing out, also with `DISTINCT` and `count()`, and the
  read directly before it is not begun, unless the clause sorts.
  `RETURN count(10 / 0) LIMIT 0` and `UNWIND [10 / 0] AS x RETURN x LIMIT 0` failed with
  a division by zero.

## [1.5.6]

### Added

- Report served query, storage, compaction, cache, tracing and pending-work signals for production diagnostics.

### Changed

- **Go source compatibility:** `fn.EntityProperties` now takes a context,
  `DatabaseManager.PublishPreparedDatabase` takes creator roles and a grant
  callback, and the standalone `SaveIVFHNSW` helpers have been removed.
  See [Go API migration for 1.5.6](docs/development/embedding.md#go-api-migration-for-156)
  before upgrading embedded applications.
- Update local GGUF inference to llama.cpp v1.2.0 and yzma v1.36.0.
  Windows operators should reinstall the matching DLLs using
  `scripts/setup-windows-llama.ps1`. Local reranking on Windows now uses
  the model's classifier, so review score thresholds after upgrading.
- Reject ambiguous database names containing a colon. Existing stores are not rewritten; inspect affected catalogs before upgrading.
- Return an unavailable response for vector searches while an index rebuild is in progress, so callers can retry after rebuilding.
- **Roles and users open nothing that nobody wrote down (N152-1107).** This changes
  the behaviour of two interfaces. Existing roles and users keep their access, with
  one exception: a role that listed a database really called `*` loses that database,
  because `*` now stands for all of them; the log names the role at the update.
  - "All databases" of a role is a value that is stored and shown, `["*"]`. An empty
    or missing list opens no database; until now both meant all databases, and
    nothing showed it. The first start stores `["*"]` for every role that opened all
    databases in this way. A list that can't be read opens nothing instead of
    everything; the log names the role.
  - An admin page that was open during the upgrade still sends an empty list for all
    databases: reload it.
  - `POST /auth/roles` takes `databases`. Without it the new role opens nothing.
    A script that creates a role for all databases sends
    `{"name": "analyst", "databases": ["*"]}`.
  - A new database opens to the roles of its creator and to admin on every way it is
    created: a statement over Bolt, HTTP or GraphQL, a Qdrant collection, a published
    import. Until now only HTTP did this. If it fails, the answer says so.
  - `PUT /auth/access/databases`: a script that sends `"databases": []` for all
    databases sends `["*"]`. A request without `databases` is refused.
  - `POST /auth/users` without `roles` creates a user without a role; until now the
    user got `viewer`, which reads all databases. A script that relies on it sends
    `"roles": ["viewer"]`. The same holds for `auth.CreateUser` in Go. An empty list
    in `PUT /auth/users/{name}` takes the user's roles instead of being ignored.
  - A user who signs in through an identity provider for the first time gets the
    roles in the claims that exist here, custom roles included, and no other. Until
    now custom, unknown and missing roles all became `viewer`. The log names a user
    without a role. Accounts that got `viewer` in this way keep it: review them.
- **A sign-in through an identity provider opens only the account that is linked to
  its person (N152-1109).** An account belongs to one issuer and `sub`, or to
  the provider name and `sub` that `ALTER USER ... SET AUTH` gave it. Until now
  the user name decided, so a person called `admin` at the provider became the
  administrator here. The first sign-in creates a linked account; a name that is
  taken is refused with an error and a line in the log. A change of the link ends
  all tokens of the account, also with `ALTER USER ... SET AUTH` and `REMOVE AUTH`.
  **Action after the upgrade:** accounts that were used through the provider before
  have no link, and nothing in them tells whose they are. Nobody can sign in to them
  through the provider until an administrator links them with
  `PUT /auth/users/{name}` `{"oauth_subject": "<sub>"}`; their tokens end. Passwords
  keep working. See the RBAC guide, "Users of an Identity Provider".

### Fixed

- Online backups use fewer simultaneous buffers. Large commits reuse constraint lookup space and release oversized lock and publication tables once their last users finish.

- Keyword, vector and hybrid searches now report storage failures while reading hits. An identical retry reads storage again instead of reusing an empty or partial result.

- Keep earlier prompt chunks when generating across multiple batches.
  The Windows adapter now accepts prompts longer than one batch within
  the configured context.
- Preserve relationship equality lookups across write-behind, decay, restart and native restore.
- Do not refuse a transaction's write because another client changed a property or
  label that the statement does not name, nor a `MERGE` of an existing node with a
  unique key.
- Refuse a write on an old value whichever way the statement read it. Every node and
  relationship that a statement that writes is given now counts at the commit. This
  adds values read before a `CALL` that writes, by a procedure or by a statement it
  runs, in an `OPTIONAL MATCH`, a quantified path or relationships of variable length,
  counts in a `COLLECT`, relationships that rows were matched through, and values that
  a statement returns after it has written or deleted their node.
- Keep all writes of a statement to a node or relationship that it holds more than
  once: under two names, in a list or a map, or in several rows with a `CALL { … }` for
  each. Until now the later write took the earlier one back without an error.
- Let users with fine-grained rights write under the same rules as others. What their
  statements read counts at the commit, a second writer waits for the first, and none of
  several clients that `MERGE` one new key is refused. A transaction finds its own
  writes by an indexed key, and `CALL { … } IN TRANSACTIONS` and `apoc.periodic.iterate`
  commit their batches one by one. What they write is found by the search after the
  commit.
- Let `db.create.setNodeVectorProperty` and `db.create.setRelationshipVectorProperty`
  wait for another writer of their node or relationship and write on what it commits.
- Refuse the commit when a `MERGE` created nothing because of a node or relationship
  that another client had deleted, or given another key, since `BEGIN`.
- Record what a statement reads of a node that another client has just written in
  write-behind mode.
- Read the inner nodes of a shortest path in the transaction, with its own writes.
- Do not leave out a write without an error when another client has changed its
  node and the write's condition still holds, for example a label test, `EXISTS`,
  a list predicate, or a batch key that a `WITH` has dropped.
- Embed search questions, `WITH EMBEDDING` writes and `db.index.vector.embed`
  texts with the model of the documents (N152-1047). In Voyage's contextualized
  mode they went to a text model, `voyage-4-large` by default. In a database
  with embedding settings of its own, Cypher and MCP used the global model.
  With Voyage, the embedding cache no longer returns a document's vector for
  a question, or the reverse, and the reported model name is the one asked.
  Vectors stored by the embedding worker stay valid. Vectors that
  `WITH EMBEDDING` or `db.index.vector.embed` got from another model than the
  database's own in these cases have to be replaced: see the Voyage AI guide.
- Open the audit log before the storage and, unless a path is set, in the data
  directory (`<data_dir>/audit/audit.log`) instead of the folder the server was
  started in (N152-1034). A server whose user could not write that folder ended
  with exit code 1, and only after the whole storage had been opened. A server
  that has a writable `./logs/audit.log` goes on in it.
- Rotate the audit log at 100 MiB or 24 hours and remove closed files whose last
  line is older than `audit_retention_days`, 2555 days by default; the setting was read and
  not used, and the file grew without a limit (N152-1035). At about 350 bytes for
  each statement a busy server needs a shorter retention or a path on another
  volume. `audit.Reader` reads the closed files too, and no longer runs for ever
  on a file with an incomplete line.
- Write the audit log, which is on by default, without making each statement wait
  for a flush of its own under one lock (N152-1035). Statements hand over their
  lines, which are flushed together within 100 ms. Sign-ins, refusals, erasure,
  and changes of users, roles, rights and databases are still on the disk before
  the answer, and so are changes of data and schema where a commit is
  (`strict_durability`, `wal_sync_mode: immediate`).
- Log a statement by what it has changed, not by its text (N152-1035). Schema and
  administration statements and writes hidden in procedures were logged as reads,
  and are `statement_write` now; a statement that has changed nothing is
  `statement_read`. A Bolt statement that fails after its first rows is no longer
  logged as successful.
- Report audit events that cannot be written in the server's log and in
  `nornicdb_audit_events_lost_total`.
- Restore release verification inventories and test fixture ownership after their source populations changed.
- Order the values of a property index as a query without the index orders them.
  Texts that look like numbers are compared as texts, so ranges and ordered pages
  no longer leave out rows, and values of different types keep their fixed order.
- In a transaction that has changed a node and then read its relationships, show
  the nodes at their other end as last committed in scans of nodes too, as reads
  by ID, by key and along the relationships do. Counts of a label or of
  relationships agree with the rows of the same pattern in such a transaction.
- Encrypt every saved search file of an encrypted database (N152-699). With
  `persist_search_indexes` on, vectors, their IDs, 8-bit copies of the vectors
  and the names of indexed properties and labels were written without the
  database's key. Vectors stay on disk and are decrypted one by one as a search
  reads them. The vector graph of an encrypted database with its vectors on disk is
  linked by its 8-bit copies of the vectors; results are still ranked by the vectors
  themselves unless a query sets `rescore: false`. A file that was changed, cut,
  exchanged or replaced by an older one is not used; saved relationship vectors are
  matched one by one with the text they were made from. A saved relationship file
  that cannot be read no longer keeps a database from opening, encrypted or not:
  its vectors are made again. The unencrypted files of an earlier version are removed at the
  first start and the indexes are built once again; copies of them in backups of
  the data directory stay readable. Unencrypted databases keep their files.
- Keep vectors on disk readable after a write to their file was cut off, for example
  by a full disk (N152-1117). Part of a vector stayed in the file, all later vectors
  were read shifted and not found, and nothing was logged. The rest is now cut off,
  and vectors written afterwards are found. The log names the cause; vectors written
  while the file took none are missing from vector searches until they are written
  again or the server is restarted.

### Performance

- Avoid repeated full-label scans in explicit MATCH/SET and MERGE writes after
  another client commits; use the retained changed-node scope when complete.
- Answer writes while an ordered or range read sorts the committed keys of a
  property index, and merge changed keys into the sorted list instead of sorting
  every key again after each write.
- Stop comparing a node with every other node that shares its key in a
  multi-property index when the node is committed or loaded.
- Keep the time and memory of a statement that writes the nodes it matches, or
  stores one aggregate in them, proportional to their number instead of its
  square. An aggregate handed on through a further `WITH`, a map or a second
  aggregation to many rows still costs the square.
- Look up a key in an explicit transaction by the entries of that key instead of
  by all nodes that other clients changed since its BEGIN. Property and composite
  indexes keep the entries that open transactions still read and release them
  when the last of those transactions ends, so clients that MERGE new keys beside
  each other no longer run into their time limit.
- Become ready for searches after a start although clients never stop writing
  (N152-1070). The build looked for new writes until it found none, and with
  saved search indexes it saved all of them again each time, so such a server
  never became ready and its vector queries read every stored node until their
  time limit. The build now ends with the writes made until then and no longer
  saves again for later ones, and it refuses vector queries as building until it
  is ready. A save no longer makes
  writes and searches wait for the disk. Vectors written while the compressed
  index was built are found.
- Use saved search indexes after writes (N152-662). Any write since the last
  build made the next start build all of them again. A start now reads the stored
  nodes, compares them with the saved indexes and indexes only what differs. A
  database without vectors took up to four times as long to start with saved
  indexes as without: it loaded its text twice and saved it before it was ready.
  It now starts as without them, and saves its text after it is ready. An
  orderly stop saves the indexes, as documented (N152-1016): the search service
  had already ended when it was asked to. A server started from saved indexes
  that hold no node with a `type` property no longer crashes on the first one.
- Embed relationships again when what makes their vectors has changed (N152-1116).
  Saved vectors of relationships were used on with another model, another endpoint,
  other pooling or another chunk size, and with the model that stands in when a
  database's own one cannot be loaded. Now they are used only with the model that
  made them, whatever changed the model, also while the server runs. All
  relationships are embedded once more at the first start of this version. The
  vectors of a database whose relationships were embedded before its search indexes
  were first saved are kept now.
- Remove the private files of a build. A build of saved search indexes writes them
  beside the published ones. They stayed until the server stopped, so a running
  server held its vectors twice on disk, and those of a killed process stayed for
  good. They now go as soon as the build has published its files, and a start removes
  what a killed process left.
- Answer commits, vector searches and logins while the vectors of a long text
  go into the vector graph. They waited until all of them were in: 37 seconds
  for a text of 4,940 chunks, and two minutes when it was embedded again.
- Read of a search hit's node only what the statement uses (N152-1068).
  `db.retrieve`, `db.rretrieve`, `db.index.fulltext.queryNodes` and
  `db.index.vector.queryNodes` no longer read whole nodes for `count(node)`, a
  score or an ID, and read `node.a` without the node's other properties.
  `db.retrieve` and `db.rretrieve` read them for all hits together and keep them
  cached for up to `badger_node_cache_max_entries` hits. The `types` filter of a
  word search no longer looks up the labels of every node that contains the word.
  A search cancelled while it reads its hits returns the cancellation instead of
  fewer hits.
- End a search with the cause when a candidate or a hit cannot be read, not only
  when its results are built. Filters, limited rights, relationship searches,
  `db.index.vector.queryNodes` and `db.index.vector.queryRelationships`, `MATCH`
  ordered by `vector.similarity.cosine` and Qdrant searches left such a hit or its
  payload out, or answered with another search. MMR and reranking went on without
  it. One that was deleted meanwhile is no failure and is treated as before: most
  searches leave it out, a Qdrant search returns the point with an empty payload,
  and a page of a continued search ends as invalidated.
- Answer exact vector searches from the vector file when the vectors are kept on
  disk, instead of reading and decoding every node (N152-1110). Vectors on disk
  and in memory now go through the same search and give the same scores and the
  same order; hits with equal scores come in the order of their node IDs. A
  vector whose length is 1 needs no read of its node. Of the others only the
  nodes are read that can be hits, or lie so close to the last one that the file
  cannot tell. Exact searches also find a write that was committed before them and
  is not in the index yet; they read the nodes of such writes. With a filter, or
  when it returns payload or vectors, such a search takes score, filter, payload and
  vectors of a hit from one read of its node, so they are of one state. A Qdrant
  search with an `offset` reads and keeps the nodes of the page, not those in front
  of it, unless a filter or an exact score needs them. The scores of a
  search on disk can differ from earlier ones in the last digits. The index keeps
  the key and the length of each vector in memory, and the length, four bytes, in
  its `.meta` file, which earlier versions still read. For clients with access
  rules the search reads the node of each hit, and every node of the label when
  the rules hide a part of the graph.
- Do not read the node of each hit when a Qdrant search, query or recommendation
  says that it wants no payload (`with_payload: false`), as the official clients
  do with every such request (N152-1113). A `score_threshold` below 0 is applied;
  it was taken for none.
- Reduce idle and peak memory during vector ingestion, indexing and point scans by bounding scans and buffers and avoiding eager vector copies.

### Experimental

- Use [explicit relationship endpoints](docs/user-guides/experimental-edge-links.md) in Cypher to link a node or relationship to a specific relationship with `[r]`.

## [1.5.5]

### Fixed

- Keep the caret and every keystroke in the Cypher editor and every URL-backed text field (searches, filters, Lifecycle and Knowledge Policy inputs); typing no longer jumps to the end, drops characters or adds a browser history entry per keystroke, and a cleared query stays empty.
- Keep ordered WITH rows paired with their expression scopes so filters after SKIP/LIMIT evaluate the selected rows, including aliases, DISTINCT and aggregation.

### Performance

- Avoid general type classification when ordering native integer or string pairs while retaining exact mixed-type comparisons.
- Reuse exact numeric comparison for equality and decode each operand once when comparing signed and unsigned integer representations.

- Stop chained traversal expansion at safely pushed-down LIMIT budgets after complete paths are admitted.

- Avoid copying immutable in-memory candidate vectors during exact query scoring while preserving detached vector reads and raw score magnitudes.
- Reuse Metal query buffers during HNSW construction to reduce transient allocations.
- Reduce temporary top-k selection allocations during Metal HNSW construction.
- Avoid unused ordering scopes for RETURN DISTINCT without ORDER BY.
- Stop bound EXISTS traversals after the first path satisfying correlation and WHERE, including multi-segment and variable-length patterns.
- Count bound paths incrementally without retaining the complete path list, and omit binding maps when only the starting node needs qualification.
- Reduce chain-join allocations while preserving independently owned path metadata.


## [1.5.4]

- Bound vector and metadata work during large commits and concurrent updates, reducing measured peak live memory and latency on the S28 and S63 workloads while preserving rollback and recovery (N152-417, N152-597).
- Select recovery snapshots by WAL sequence, preserve schema and namespace retirements through replay, and allow an intact encrypted store to start when an older retained snapshot is damaged (N152-606, N152-607, N152-608).
- Require completion proof for newly written native backups and reject incomplete online and offline restores before replacing live data; retain read compatibility with legacy raw backups.
- Encrypt newly created persistent stores by default using an operator-supplied external key. Existing stores retain their encryption state; AES-256 remains the default live-store cipher and XChaCha20-Poly1305 is selectable for new live stores, WAL, snapshots, and backups.
- Accept per-database encryption values for shared and isolated stores, validate key and cipher choices, and document that shared databases use the same encrypted root and key.
- Reject truncated or malformed native restore inputs before replacing live data, and keep the server responsive after restore failure (N152-603, N152-604).
- Return a server error when a stored node or property cannot be encoded as JSON, instead of committing an HTTP success response (N152-367).
- Report a damaged stored node encountered during a valid scan as a database error through HTTP and Bolt (N152-366).
- Preserve the request context when reading pending embedding counts so a failed read does not appear as a successful zero.
- Complete authorized one-step upgrades of historical encrypted stores while keeping normal encrypted WAL reads strict (N152-598).
- Keep the loopback bind when a configuration file omits `server.host`, while preserving explicit bind settings (N152-599).
- Preserve spatial and temporal property types across admin CSV export and import; reject lists the CSV format cannot represent without loss (N152-600).
- Allow asynchronous schema changes to finish while automatic WAL snapshots run, preserving snapshot recovery (N152-602).
- Reject a guarded revision update when another transaction committed a newer revision before its write lock request (N152-601).
- Return independently mutable replayable result pages, including nested values, without changing retained rows (N15-109).
- Report composite participant access failures from aggregate namespace, schema, embedding-count, graph-revision and lifecycle reads, and checked event subscriptions, instead of returning partial results (N15-113).
- Return participant admission errors from individual storage event registrations and surface failed event wiring to GraphQL subscribers (N15-113).
- Add optional native TLS policies for hybrid ML-KEM key exchange, RSA certificate denial, and ML-DSA certificate authentication.
- Add opt-in XChaCha20-Poly1305 protection for new recovery snapshots and native database backups.
- Revoke the presented account token on logout and provide an audit receipt. Rotate one account's JWT signing key from Security or User Management to revoke all of its issued tokens.
- Support account-owned Ed25519 JWT issuers and optional WebAuthn sign-in with platform passkeys or FIDO2 security keys.

## [1.5.3]

- Default new user-created databases on persistent standalone servers to isolated storage, with an explicit shared option and per-store WAL and recovery.
- Stage native CSV imports beside a running server, publish the sealed store through the catalog, and back up and restore installations with shared and isolated stores.
- Apply planner-proven property projection on existing stores. Add independent options for experimental SST encoding and physical property projection on new isolated stores.
- Overlap WAL sync with graph processing, acknowledge write-behind WAL entries through the shared worker, and use ordered Badger writes.
- Preserve the types of mixed-value node and relationship properties across admin CSV export and import (N152-370).
- Stream grouped ordered first-value projections without retaining every intermediate traversal row (N145-2, N145-34).

- Reduce write-behind ingestion overhead by sharing the endpoint read view across each commit and reusing the compressed WAL output buffer.
- Recover matching nodes from the graph when a property index has known incomplete postings (N152-299).
- Reject truncated stored node metadata maps before allocating their declared capacity.
- Detect legacy database identities from native storage keys so startup can inspect qualified stores with unreadable record bodies (N152-352).
- Keep the existing label counts after an unclean stop when a damaged node prevents a complete recount and the persisted ledger is readable (N152-350).
- Keep healthy nodes searchable when the initial search build encounters unreadable node bodies, and report the omission in search status (N152-358).
- Wait for rotated write-behind generations before applying later physical WAL records during recovery (N152-333).
- Preserve colons in node and relationship property keys when reimporting Neo4j CSV exports.
- Keep pending embedding counts accurate for healthy namespaces during unrelated DROP cleanup, and report queue read failures when waiting for embeddings to drain.
- Keep committed property matches visible when an index is dropped or is rebuilding during a planned lookup.
- Detect native backup framing before legacy JSON restore so valid backups whose length prefix starts with JSON punctuation restore reliably.
- Publish a fresh recovery snapshot before serving an upgraded historical WAL where automatic rebuilding is supported, and refuse rebuilding while that snapshot is pending so older transaction-only journals cannot silently lose acknowledged graph changes.
- Report failed `apoc.periodic.commit` batches and their errors in Neo4j-compatible result columns, while keeping successful execution counts separate from attempted batches.
- Recognize native backups whose binary length prefix starts with `{` or `[`, so restore does not misroute them to the legacy JSON reader.
- Refresh accounts and database change-capture settings after an online restore so the restoring server uses the restored security and catalog state without a restart.
- Restore indexed node lookups, revision-scoped full-text views and result caching, and Bolt streaming for eligible fine-grained reads while preserving policy checks; authorize restricted property vectors before scoring and reuse stable admission decisions.
- Reuse shared full-text field provenance and revision-scoped visibility statistics for restricted search, preserving visible-only hits and scores without rebuilding BM25 on every stable query.
- Reuse authorized vector candidate decisions across stable policy and graph revisions, with fresh reads when decay or manual suppression can change visibility independently.
- Use declared relationship RANGE indexes for selective equality in a MATCH `WHERE` clause, preserving complete results for ordinary indexes and transaction reads.
- Read indexed two-label ordered WITH pages before a later join without scanning the full label, while preserving the WITH sort and window semantics.
- Use complete unique-constraint lookups from every pattern label in multi-label MERGE, so label order does not force scans of large node populations.
- Seed fixed Cypher relationship chains from a single-candidate indexed inline right endpoint, avoiding a full left-side scan for selective two-hop matches.
- Keep change-feed bounds and resumed event reads fast after retention by recording snapshot-visible first and last event positions.
- Reuse successful parameterized semantic validation for repeated statements with the same bound type classes, while rechecking new types and request-local values.

- Reject truncated binary property payloads before allocating their declared size.
- Reuse one stored node-head read for both MVCC and native conflict checks during concurrent commits (N145-5).

## [1.5.2-hotfix]

- Apply caller graph authorization to MCP related results and resolve scoped recall IDs in the selected database.
- Preserve sequential graph writes under fine-grained access control and limit detail in scoped uniqueness errors.
- Rank restricted keyword searches using readable graph data while preserving the shared scoring path for unrestricted searches.
- Require source-property read access before scoring managed vectors under fine-grained access control.
- Evaluate node visibility from complete snapshot properties before applying the requested field projection.
- Document container authentication, TLS setup, and supported environment settings.

## [1.5.2]

- Reuse database search indexes under fine-grained access control and filter node and relationship hits by traversal, property and managed-vector permissions.

- Avoid rebuilding bound-type scopes when a Cypher statement only returns its parameters, while preserving type checks for expressions and composed queries.

- Correct APOC text cleaning, camel-case conversion, URL/Base64 encoding and decode errors, Unicode index offsets, empty capitalize errors and null decapitalize results. Regex split/replace compatibility remains separate.

- Preserve quoted Cypher in autocomplete suggestions through model-response cleanup and browser selection, and connect the endpoint to the bundled Watcher action.
- Match Neo4j final-sigma casing in `lower()` and `toLower()`, including long strings and supplementary Unicode characters.
- Return EXPLAIN headers for SHOW PROCEDURES and SHOW FUNCTIONS, and reject malformed index targets without executing schema changes or binding OPTIONS values.

- Report failed native node or relationship count reads through statistics endpoints and Heimdall instead of returning successful zero counts.

- Accept map projections in correlated pattern-property comparisons while preserving scalar correlation and invalid projection receiver errors.

- Reject unknown declared procedure YIELD outputs before RUN, PROFILE, or EXPLAIN invokes a handler, while preserving dynamic procedure result headers.
- Preserve the original composite HTTP statement failure when its remote transaction already aborted, while retaining real cleanup failures and accurate transaction metadata.

- Preserve caller-owned embedding metadata when oversized node writes add the stored chunk count.
- Give cached embedding results independent vectors so caller mutation and duplicate batch entries cannot corrupt later cache hits.
- Apply bound parameter types through query scopes while preserving Neo4j uncertainty for floating-point parameters, so typed consumers reject invalid bindings and valid empty-input list expressions remain accepted.
- Make catalog-publication test probes tolerate registered fixture cleanup after an explicit manager close.
- Preserve continuation-owned rerank windows in `db.rretrieve`, returning all qualifying hits before completion while keeping caller ceilings and provider-once ordering.
- Use declared relationship RANGE indexes for single-match inline equality reads through the existing derived index owner; preserve complete results for duplicate values and unsupported read views.

- Match Neo4j admission of `timestamp()` in quantifiers and other typed expressions by preserving its pre-semantic property type uncertainty, while keeping ordinary scalar list-source errors.
- Admit CASE expressions containing COUNT subqueries as DELETE targets while preserving undefined-variable checks and null-target behavior.

- Preserve forwarded write cancellation and the original deadline during leader preparation, while accepted writes retain their durable completion owner.

- Preserve inherited columns returned unchanged by Cypher 25 conditional arms while retaining user-written nested CALL restrictions and inactive-arm guards.
- Stop correlated EXISTS/COUNT traversal from reading suffixes rejected by an already-bound predicate, while preserving complete-path error handling and fresh row/parameter bindings.

- Route native CALL bodies with importing `WITH ... USE` through the same graph-selection reader as composite queries, preserving imported variables and existing graph errors.

- Preserve possible list element types when adding an unknown property to temporal values, so incompatible string consumers reject before execution while valid list consumers remain accepted.

- Keep Adamic-Adar and resource-allocation scores bit-identical for equal contribution multisets by adding their common-neighbour terms in degree order, so repeated link-prediction queries keep the documented target-ID tie selection and top-K candidates.

- Preserve relationships and every promoted source label in the documented Neo4j migration, keep reruns idempotent, and reject incomplete target batches.

- Reject composed procedure `YIELD *` during admission with the Neo4j diagnostic before downstream missing-variable errors or procedure execution.

- Add optional fine-grained access control with scoped role entitlements, Cypher privilege administration, and individual actions for managed embeddings, Heimdall, and knowledge policies.

- Return composite participant access failures from error-returning storage operations instead of reporting incomplete success or missing entities.
- Remove the standalone Cypher detector and optimizer APIs. Go callers should use StorageExecutor.Execute.
- Detach caller-owned nested evidence and configuration in the in-memory inference stores: `EdgeMetaStore` append/import/read/export and `NodeConfigStore` set/import/get/export no longer share mutable maps or slices with callers or retained state.
- Reject Neo4j CSV labels that would split, disappear, or be trimmed on import before writing package files; report localized delimiter guidance.
- Return the union of all requested node types from MCP recall instead of filtering on the first type, and document discover's depth hop semantics.

- Stop cancelled graph neighborhood and path requests from waiting behind unrelated reveal work.
- Allow remote database factories to reenter the catalog without deadlocking storage selection.
- Allow accepted-write settlement callbacks to close the WAL engine without waiting on their own completing join.
- Report a definite Raft log discard to its settlement observer outside the accepted work and shutdown drain that observer may re-enter, and bound Raft's accepted commit waiter by the recorded decision instead of the delivered settlement.

- Preserve transaction cleanup failures alongside BEGIN setup errors.
- Preserve all result-map keys in the browser's Bolt and HTTP responses, including nested maps, and update the JavaScript driver to 6.3.2.
- Keep admitted namespace discovery complete while storage closes.

- Allow exported Go `apoc.Call` to invoke the registered import-result and multi-statement-result signatures, preserving handler results and errors.

## [1.5.1]

### Security

- Update the Go build toolchain to 1.27.4 and `golang.org/x/net` to v0.63.0.
- Update klauspost/compress to v1.20.2 to fix a panic reported by the Go vulnerability scanner in the WAL compression dependency.
- Use patched Node.js versions for UI builds, documentation, and CI.

## [1.5.0]

- Keep cycle-safe result inspection allocation-free for scalar and shallow results.

- Preserve local bindings in CALL UNION branches after nested CALLs.

- Restore clean UI dependency installation and consolidate Heimdall prompt construction into `BuildFinalPrompt(PromptMode)`; Go callers/plugins must rebuild.
- Fix composite-index estimate undercounts when write-behind flushes between committed and pending reads.
- Align grouped numeric literal statement classification with execution without changing permission requirements.
- Return declared empty results for successful native procedure handlers that produce no result object.

- Return relationship storage read failures from streams and retained search reads instead of silently omitting unreadable records; honor buffered replacements before reading older bodies.
- Keep deferred search refreshes progressing during continuous writes instead of waiting for an idle interval.
- Read current relationships for mutation guards and reject invalidated write-owned absence decisions before acceptance.

- Separate temporal-index derivation from its write owners while preserving schema staging and release audit verification.

- Periodic iteration honors configured parameters and returns failed-batch messages instead of empty error maps.
- Stop repeated-endpoint traversals once LIMIT is satisfied by qualifying self-loop paths, rather than materializing the whole population.
- Evaluate volatile chained-pattern predicates only on complete paths, including spaced, quoted and plugin function calls.
- Preserve exact 64-bit integer tool arguments in native and prompt-based assistant actions, including nested values, quoted braces and escaped text.
- Projected node streams apply property filters to the same selected map on cold and cached reads.

- Use the normal server storage profile for full CSV import so exported large values remain importable. Explicitly smaller embedded and low-memory capacities are unchanged.
- Reduce temporary identity-table allocations when copying large cached query results while preserving detached mutable outputs.
- Property-only journal updates reference exact anchored managed vectors instead
  of repeating them; recovery rejects missing or mismatched predecessor images.
- Historical WAL upgrades reconstruct damaged derived keys only when the journal
  proves their complete contents; unprovable records leave the source untouched.

- Property updates reuse matching managed embedding sidecars instead of rewriting
  unchanged vector chunks and dropping their sidecar metadata.
- Scoped CALL subqueries retain their imported variables inside FOREACH, and
  transactional CALL bodies preserve wildcard imports.

- Prepared write-behind commits reserve memory before journal acceptance, so
  refused writes cannot reappear during recovery. Accepted accounting uses the
  completion lifetime even after request cancellation.
- Native automatic snapshot compaction releases the mutation barrier before file
  serialization while preserving the captured population and post-cut recovery.
- Admin CSV round trips distinguish absent properties from empty strings and
  preserve float64 list coordinates without narrowing them to float32.

- Property-index reads keep pending deletions and relabels hidden when an older
  write-behind generation retires its final candidate entries.

- Refused WAL records no longer advance snapshot cuts or sealed ranges.
  Restarts preserve declared historical range floors so subsequent acknowledged
  writes are not assigned snapshot-covered sequence numbers.

- Rebuild rejected vector populations from their pinned database source instead
  of reusing stale live entries. Earlier producer certificates are invalidated
  once; current certified checkpoints retain warm loading. This changes derived
  search-index policy, not Badger data, WAL encoding or storage versions.

- Reject commits whose physical keys exceed the backend limit before buffered or
  prepared journal acceptance, preventing acknowledged writes that cannot flush
  or recover. Stored key encodings and storage versions are unchanged.

- Prepared commits reuse transaction-owned after-images rather than copying
  every vector again. Before-images, diagnostics and listener payloads retain
  their required detachment; diagnostic deletion facts are now detached too.
- Bound-endpoint relationship MERGE prepares its MERGE action mutation targets before deciding
  whether to create, preventing a stale ON CREATE branch after a lock wait.

- Statement cancellation now interrupts materialized ranges, reduce folds and
  recursive expression admission instead of finishing their remaining work.
- Persist each newly journaled semantic commit's admitted CDC mode so recovery
  preserves DIFF/FULL/OFF decisions across pending catalog-option changes.
  Settle the recovered catalog before new statements. No Badger storage migration.
- Load persisted change-capture options before journal replay so recovered
  commits publish their change events. Streaming snapshots now include
  separately stored vectors instead of restoring stale or missing embeddings.
  Embedding resets keep their journal records ordered with concurrent node
  updates, and snapshot images remain consistent across cold and cached reads.
  Catalog reloads retain persisted database options even when the metadata node
  is suppressed from ordinary graph reads.

- Embedding resets publish committed per-node search refreshes instead of
  clearing the entire index, preserving refused and unrelated vectors.
  Replacement search services report a failed build as a failed vector index.
  Successful per-index populations retain their own state across unrelated
  global build failures; stored reads and lazy startup keep their existing paths.

- Temporal epochs support a null start (unbounded past) or null end (unbounded
  future), with at least one bound required. Malformed bounds and non-positive
  finite spans are rejected. Node and relationship constraints, blocks, indexed
  lookups and deprecated interval reads share the same bounds rules. Existing
  finite index-key encoding and storage payload formats are unchanged.

- Temporal no-overlap constraints accept the epoch spelling
  `CREATE CONSTRAINT name FOR (n:Account) REQUIRE temporal.epoch(n.starts_at, n.ends_at) GROUP BY n.accountId`,
  with one or more grouping key properties and both node (`FOR (n:Account)`) and
  relationship (`FOR ()-[r:OWNS]-()`) contracts. It compiles to the existing
  temporal constraint definition, so declaration-time validation, write-time
  enforcement and persistence are the same; `SHOW CONSTRAINTS` and the Neo4j CSV
  schema export now spell a temporal constraint this way. The earlier tuple
  spelling `REQUIRE (n.accountId, n.starts_at, n.ends_at) IS TEMPORAL NO OVERLAP`
  is deprecated and stays accepted, and stored definitions need no migration.

- Go USE/clause preparation scanners now require operation contexts and explicit
  errors across thirteen existing Cypher APIs. Fabric keyword-name and import
  readers are context-first stateless callbacks; canceled preparation is not
  cached. See [the migration guide](docs/development/cypher-preparation-context-api.md#use-and-clause-scanner-migration).
- Go `search.SearchOptions.Where` and `RelationshipWhere` filters now receive
  the context of the search that asks and return an error. An error admits
  nothing and fails the search with it, marked `search.ErrFilterEvaluation`:
  no vector, full-text or query-chunk fallback replaces it.

- Go search integrations now install `CrossEncoder` through `Service.SetReranker`.
  The separate `SetCrossEncoder` entry point is retired; provider changes invalidate
  search and Cypher result caches through the canonical installation owner.

### Fixed

- Enforce Bolt read requests across transaction statements and dynamically executed queries while allowing nested reads and EXPLAIN.
- Preserve quoted property chains, quoted schema names and mixed map-projection selectors; reject malformed maps before execution rewrites.
- Report MVCC lifecycle startup as enabled only when retention actually enables it.

- Historical WAL upgrades stage every converted file before publishing their
  recovery backup. Failed preparation leaves source files unchanged and cleans
  its staging directories; interrupted publication still resumes from backup.

- Clustered entity writes that exceed replication journal capacity are rejected
  before queue acceptance instead of reporting an unknown committed outcome.
  Fitting writes retain asynchronous publication and existing recovery semantics.

- Embedded Cypher transactions now retain their WAL publication owner when
  committing native storage. Durable create, update, delete and relationship
  changes can be rebuilt from the journal instead of leaving only transaction
  begin/commit markers. Existing WAL and storage formats are unchanged.

- Two or more concurrent journal writers (client transactions, write-behind
  commits, the embedding worker, checkpoints) no longer write records out of
  sequence order. Each record now takes its sequence number under the journal
  lock that orders the writes. Before, a roll-over between two records written
  out of order could seal a segment that overlapped the previous one: the
  journal refused it ("unlisted segment ... overlaps the manifest"), every
  later append failed with "file already closed", and the store did not
  reopen. Records the batch writer commits now count toward the active
  segment, so a segment's name covers them. The journal format is unchanged.

- An HTTP transaction canceled before commit admission returns a structured
  failure instead of empty success. Cancellation after commit admission still
  waits for the accepted outcome.
- Upgrading an old WAL now preserves the complete record prefix when the
  active file ends inside an oversized historical frame. Complete corrupt
  frames and incomplete sealed segments remain rejected; normal WAL readers
  and integrity checks keep their existing strict behavior.

- Relationship uniqueness indexes preserve distinct escaped UTF-16 property names, preventing a duplicate value from bypassing its constraint in a native transaction. Existing stored data and storage formats are unchanged.

- A store rebuilt at start from its latest snapshot and the journal
  (automatic recovery, after the store fails to open with an error that
  looks like corruption) now replays the journal's embedding records. At
  each record that names a node, the rebuild removes the node's managed
  vectors and embedding metadata restored so far and keeps its named
  vectors; a later journaled update that carries the node's vectors restores
  them. On a journaled store, "regenerate embeddings" and the embedding
  clear now write one such record, without vectors, for each node they
  clear. Before, the clear wrote nothing to the journal and a rebuild
  ignored the record, so a node whose vectors were stored inside its record,
  as a `WITH EMBEDDING` statement stores them, came back with the vectors it
  had before the regeneration. If the journal refuses a node's record, the
  clear stops at that node and returns the error with the number of nodes
  cleared: the HTTP clear answers 500, the GraphQL
  `triggerEmbedding(regenerate: true)` mutation returns the error, and the
  regenerate route logs a failed clear or a skipped regeneration and returns
  before its wake of the embedding worker. Not fixed: when an ordinary
  update of the same node is journaled between the clear's record and its
  write of the node, a rebuild restores that node's old vectors.

- A single-node server commits a transaction whose journal record is larger
  than one 16 MiB write-ahead-log frame: the record is written across several
  frames, up to 4 GiB of data per record. Before, such a commit was refused
  with `wal: entry exceeds maximum WAL frame size of 16777216 bytes`: one
  property change on a node with 1,800 chunk vectors of 2,048 dimensions, one
  statement over 2,000 nodes with a vector each, or a create of 10,000 nodes
  of 2 KB. For a commit whose record needs more than one frame, a value larger
  than the store holds in one value (its value-log file size: 256 MiB with
  the default storage profile, 32 MiB with the low-memory one) is refused at
  commit with that limit in the error. The snapshot that automatic compaction
  takes now records a node or relationship whose snapshot record is over
  16 MiB. A cluster member keeps the one-frame limit. A server built without
  this change refuses a journal that holds a multi-frame record
  (`unsupported WAL version 7`).
- Collection/document traversals consider candidate and adjacency work before
  reversing onto an indexed endpoint. Inline start keys participate without
  a `WHERE` clause, and known final endpoints avoid unrelated node hydration.

- A labelled pattern with an unindexed property in braces that returns
  properties, such as `MATCH (n:Label {p: $v}) RETURN n.id`, reads the
  label's nodes again instead of every node in the database, in auto-commit
  and in an explicit transaction.
- `n.has_embedding` no longer reads false through a label scan for a node
  that has stored vectors. `MATCH (n:Label) RETURN n.has_embedding`, the same
  with `WHERE n.id IN $ids`, and a filter or a count on the flag now give
  what a read by id gives, in auto-commit and in explicit transactions. The
  flag is not a stored property: it is read from the node's embedding
  metadata, which a scan that decoded only the returned properties left out.
- A statement that looks a node up by a property once per row without an
  index, such as a correlated `EXISTS { MATCH (:Label {id: row.id}) }`, no
  longer reads every node of the label from the store for every row. A label
  scan with a property filter now settles the filter on the nodes the node
  read cache holds, and a scan that repeats on a label the cache can hold
  keeps the nodes it reads (without their stored vectors). A scan uses a
  cached node only while no write has reached the cache since the scan began,
  so its rows are those of its own view of the store. A first scan is
  unchanged. So is the scan of a label the cache cannot hold, by its entry
  limit or by its byte budget, after the one scan that finds this out, and a
  scan with decay visibility on. A label that fits is kept again after the
  cache has evicted or invalidated its nodes. A read of a node without its
  vectors is served from either copy of the node the engine caches, so
  `db.retrieve` with a `where` filter no longer decodes its candidate nodes
  again on every call.
- A match that runs once per row, such as a correlated
  `EXISTS { MATCH (a)-[:R]->(b) }`, no longer reads its pattern an extra time
  per row to look for a relationship pinned by `id(r)` or `elementId(r)` when
  its WHERE compares no id. A match that pins a relationship returns the same
  rows; each id comparison of its WHERE is now read before the pin is chosen,
  which is one more allocation per row for one comparison and more for each
  further one.
- Long Cypher statements no longer take seconds to read. The first run of a
  statement of tens of kilobytes parsed it twice, the second time in the
  grammar's slow prediction mode, and every later run reread the statement
  once per word for two of its entry checks. The grammar now chooses each
  clause, operator and dotted function name from the token it starts with, and
  the per-word text lookups share one index of the statement. A 67 KB
  statement's first run goes from 36 s to 3 s and allocates 1 GB instead of
  16 GB; results are unchanged. The grammar rules `singlePartQ`, `multiPartQ`
  and `existsSubquery` are gone (a query is its clauses in order;
  `EXISTS { ... }` is the atom `subqueryExist`). A constraint contract block's
  entries are read with the grammar after the statement, one after another,
  and are part of the statement's parse tree as before; the blocks accepted
  are unchanged. A malformed entry that follows a well-formed one is now
  reported once, at the malformed entry: `REQUIRE { n.a IS :: LIST<INTEGER>
  n.age > }` reports line 1:72, where the error was reported at the block's
  first entry (1:40), and after an entry with a contract of its own the
  second of two reports is the one that stays.
  A shell command's arguments (`:param`, `:use`) are read by the grammar as
  balanced tokens with maps as map literals: the command that runs them still
  reads their expressions, but a syntax check of the text alone no longer
  reports a malformed expression in them.
- Concurrent Cypher writers of an existing node or relationship wait for the
  owning transaction, then apply their changes to its committed image instead
  of failing with Transaction.Outdated. Waits retain cancellation, timeout and
  deadlock handling, and overlapping BEGINs no longer retain every published
  MVCC reservation (NOR-213).

- Explicit-transaction label and equality reads apply live suppression consistently
  with point reads while preserving the pinned data population. Native indexed
  transaction reads reuse their actual pinned snapshot, reducing repeated history
  registration, allocations and read cost (NOR-160).

- Isolate APOC graph/warmup and Cypher query-cache results from retained state:
  embedded callers can change returned containers without changing later reads.
  Live streamed node/relationship property lists no longer change subsequent
  rows when a consumer mutates an earlier row, with decay enabled or disabled.
  APOC Go property updates now use `PropertyUpdate{Set, Remove}` so explicit
  renames remove the old key while preserving unrelated properties. Go callers
  and plugins must rebuild; stored formats are unchanged. See the
  [migration guide](docs/development/apoc-result-ownership.md).

- Keep embedding WAL audit records independent of document and vector size.
  Large multi-chunk documents can persist their embeddings without exceeding
  the 16 MiB WAL frame limit; permanent failure markers use the same bounded
  audit path instead of repeatedly re-embedding a node whose save was refused.
  Existing oversized embedding audits are authenticated as streams and exposed
  as bounded omissions during upgrade, recovery, inspection and compaction,
  preserving every valid later record without raising the WAL frame limit.

- Preserve request/job trace context in WAL read diagnostics. WAL recovery and
  snapshot reader Go APIs, replay/undo and snapshot visitors now take contexts
  explicitly; embedding callers must migrate and rebuild. Recovery retains its
  independent completion lifetime. WAL and snapshot encoding, Badger keys and
  storage version are unchanged. See [the migration notes](docs/operations/recovery-format-compatibility.md#local-validation).

- Bound `db.cdc.query`, `db.cdc.current` and `db.cdc.earliest` inside a
  transaction to that transaction's snapshot. Changes committed after the
  transaction began are no longer listed, so every listed change is visible to
  the same transaction's lookups; a cursor taken inside the transaction resumes
  at the later commits.

- Stop MVCC history pruning from holding back new transactions, writes and
  logins. With history retention on, a prune used to make every BEGIN, write
  and uncached login wait for its whole walk over the history, and a login
  waiting on storage froze every authenticated HTTP request. One open
  transaction also stopped pruning in every database. Readers now register
  without waiting, a reader protects only the versions it can see in its own
  database, automatic prune cycles are bounded and resume where they stopped,
  and a login no longer holds the authenticator lock across its storage write.
- Require exact database identity for qualified textual element IDs in MATCH
  predicates and graph functions. Arbitrary database prefixes no longer resolve
  to local entities; raw local-ID inputs remain supported.
- Stop false "changed after transaction start" conflicts on observed relationship
  updates in databases with storage limits. Managed and routed write preparation
  now scope the observed relationship exactly like the database's own writes.
  Ordinary commits without write-behind or unique constraints skip predecessor
  validation again before doing any work, and mixed imports no longer record
  their creates as predecessors (NOR-418).

- Keep lightweight CALL-subquery and metadata reads lightweight after full node
  reads warm the cache. Full and query node images now share an estimated
  256 MiB byte budget, including vectors, with individual eviction instead of
  whole-cache clearing. Full-vector reads remain cached within that budget.
  See [NOR-413 verification](docs/performance/nor413-call-reads-and-node-cache.md).
- Exclude internal nodes consistently from indexed and bound MATCH rows and
  counts, preserving visible ordering and pagination without scanning a visible
  population merely because unrelated internal metadata exists.
- Require every pattern label before filling ordered index pages and evaluating
  relationship-cosine endpoints; keep one-hop relationship-ID reads independent
  of endpoint degree while retaining bound and composite source identities.
  See [count-store visibility and Go API notes](docs/development/count-store-visibility.md).

- Keep accepted replication transactions distinct across databases when Go callers
  reuse a logical ID, while preserving retry identity across journal reopen.
  Transaction envelopes, rather than transport request IDs, define that identity.
  Scope pending WAL receipts to the database too, so an overlapping commit in
  another database cannot return success for a write that was never applied.
- Publish vector compaction checkpoints with recoverable payload/ordinal metadata.
  Reject corrupt or stale search checkpoints and rebuild from the current database;
  explicit disk mode reports file failures instead of silently using memory.
  Uncertified live-update checkpoints rebuild once after restart, avoiding a
  durable acknowledgement ledger on normal writes. See
  [vector checkpoint recovery](docs/architecture/vector-checkpoints.md).

- Keep the creation time of a node or relationship that is created and then
  edited in the same Cypher statement or transaction (`SET`, `SET +=`,
  `MERGE ... ON CREATE SET`, `REMOVE`, label changes). Such entities were stored
  with a zero `CreatedAt` in every named database, so creation-time decay,
  retention and ordering treated them as ancient.

- End an idle explicit transaction at once when `TERMINATE TRANSACTIONS`
  targets it, and when it has stayed idle for the configured transaction
  timeout (`database.transaction_timeout`, 30s by default; a Bolt client's
  `tx_timeout`, zero included, replaces it for its transaction). Its staged
  writes are rolled back and its node keys and write admission are released
  without any message from its client, so waiting MERGEs and schema changes
  proceed. Its later statements, on every route (a statement on a composite
  database's constituent included), and its COMMIT fail with
  `Neo.ClientError.Transaction.Terminated` or
  `Neo.ClientError.Transaction.TransactionTimedOut` until its client ends it
  (a statement of the other transaction type, such as an administration
  command after data statements, fails first with
  `Neo.ClientError.Transaction.ForbiddenDueToTransactionType`, as it would in
  any open transaction of that type); over HTTP, until its transaction session expires (30s after its last
  request): a request after that gets `TransactionNotFound`. A refused
  statement no longer lets a later write auto-commit, and a statement running
  when `TERMINATE TRANSACTIONS` arrives is cancelled, a composite one
  included. This holds for every explicit transaction: on a composite
  database, whose parts on its constituents end with it (`TERMINATE
  TRANSACTIONS` on the id SHOW TRANSACTIONS lists for a local part ends the
  composite transaction), and after its first administration command. A
  transaction that keeps running statements is not ended by the timeout. HTTP
  and embedded-Bolt transaction sessions no longer end a client transaction on
  their own fixed 30s expiry: they close a session only after its transaction
  has ended, so with the timeout disabled (`0`) an idle HTTP transaction stays
  open until its client ends it. A composite transaction's part on a remote
  server is ended by its coordinator, not by that server's timeout: the
  coordinator renews the part's HTTP transaction session while the composite
  transaction lives, and the remote server ends a part whose session expires
  unrenewed (its coordinator is gone); over Bolt, a part ends when its
  coordinator's connection closes. Follow-up of the MERGE wait bound below
  (NOR-284).

- Bound a MERGE's wait for a uniquely constrained node key that another
  transaction holds by the configured transaction timeout
  (`database.transaction_timeout`, `NORNICDB_TRANSACTION_TIMEOUT`, 30s by
  default; 0 disables it), so a holder that never ends no longer blocks it
  indefinitely: the MERGE fails with
  `Neo.ClientError.Transaction.TransactionTimedOut` and releases its keys, and
  an explicit transaction ended by a timeout or `TERMINATE TRANSACTIONS` is
  rolled back at once. A wait longer than the slow-query threshold logs one
  `storage.transaction.lock_wait_prolonged` warning naming the waiting and
  holding transactions. Client deadlines, cancellation and deadlock detection
  end the wait as before. `NORNICDB_TRANSACTION_TIMEOUT=0` now disables the
  timeout instead of being ignored (and suppresses the legacy
  `NEO4J_dbms_transaction_timeout`), and `NORNICDB_SLOW_QUERY_THRESHOLD=0`
  now disables slow-query reporting (that warning, the Cypher slow-query log
  and metric, and the HTTP slow-query log, which used to log every query at
  a zero threshold). A negative or invalid value for either setting, in any
  source, stops startup.

- Apply the `where` of a ranked `db.retrieve` / `db.rretrieve` continuation on
  every page as on the first. A graph pattern in the `where` stopped matching
  once the request that started the search had ended (`EXISTS` read false and
  `NOT EXISTS` true), so later pages returned rows the `where` excludes and lost
  rows it admits. Later pages read the graph through their own statement, so
  a search started in an explicit transaction keeps paging after COMMIT. A
  cancelled page, or a `where` that cannot be evaluated, now fails the page
  instead of returning rows (no full-text fallback replaces it); a cancelled
  page can be pulled again. A traversal stops only on its own context's
  cancellation and always reports it as an error.

- Preserve quoted dotted property names in constraints and projected reads.
  Keep quoted commas inside composite constraint properties and reject property
  references to a variable other than the declared FOR variable, including list
  constraints and primitive contract entries. Reject empty schema-list members
  without discarding quoted punctuation. Keep quoted variable identities distinct
  from property accesses during ordering and grouping validation.

- Keep CSV export values under their matching property headers by selecting
  the column order once and reusing it for every row.

- Keep other vector indexes working when one is dropped. `DROP INDEX` removed
  the stored vectors of every node on the index's property from search, so
  another vector index on the same property returned nothing until a rewrite
  or rebuild, and an index created again started empty. Dropping a vector
  index now removes only the index: other indexes on the property keep
  serving, an index created or created again serves the stored nodes at once,
  including writes whose search refresh is still queued, and search work
  queued before the drop installs each node's current vector. A search
  refresh decides a node's text and vectors separately: a text beyond the
  BM25 memory budget is refused on its own and the node's vectors stay
  served, and a vector the index memory budget or the index dimensions
  refuse is not served in place of the stored one, during a running build
  too. Vector indexes have Neo4j's lifecycle: a new one is `POPULATING` until
  its population completes, queries wait for it to be `ONLINE` (up to 30
  seconds), and one whose population cannot serve every stored node of its
  label is `FAILED`, refusing queries until it is dropped and created again;
  `SHOW INDEXES` reports the state. A query
  naming a dropped vector index answers as if it never existed. If an index
  was dropped on an earlier release, other vector indexes on its property may
  need one search index rebuild to serve their nodes again.

- Reconcile recovered label and relationship-type counts with replayed graph
  bodies after single-entry WAL replay and mixed physical/semantic recovery.
  Prevent relabel-then-delete recovery from failing with a count underflow.
- Complete APOC calls containing relationship-pattern COLLECT subqueries
  without recursive evaluator handoff, including RETURN, CASE and WITH forms.
  Preserve statement cancellation while evaluating their subquery arguments.
- Preserve recreated node and relationship identities when rebuilding MVCC
  heads, so later version pruning keeps live compact relationships readable
  across database restarts.
- Reject stale relationship property updates under write-behind, including
  peers whose commit version was reserved before BEGIN. Preserve the observed
  relationship namespace across implicit and explicit query updates.
- Require the existing APOC export capability for Go file exporters and share
  the rooted destination writer with native procedures. File helpers are now
  context-first; redundant Go aliases are retired in favor of canonical writers.
  See [the migration guide](docs/development/graphml-go-api.md).

- Preserve XML-special characters and Unicode in GraphML export; reject text XML
  cannot represent and report file export failures. Go `GraphML` now returns
  `(string, error)`; see [the migration guide](docs/development/graphml-go-api.md).
- Normalize labels by their complete first codepoint, preserving multibyte
  Unicode and admitted UTF-16 name units. Avoid unnecessary allocations when
  the initial character is already unchanged by uppercase mapping.

- Return the normal syntax error for zero-argument `normalize()` calls instead
  of closing the Bolt connection. Preserve ambiguous-aggregation diagnostics
  for invalid ORDER BY expressions following RETURN or WITH grouping.
- Reject repeated relationship removals when a peer reserved its version before
  BEGIN but published its deletion afterward, preserving write-behind counts.
  Report invalid nested CALL composition before Fabric participant execution.

- Keep composite query parameters separate from same-named imported variables,
  including dynamic graph selection. Preserve keyword-named imports through
  graph routing and type validation without rewriting them into parameters.

- Keep CALL import visibility separate from wildcard output membership across
  UNION branches, nested scalar subqueries, and empty results. Preserve implicit
  input values through updates, sequential LET dependencies, and DISTINCT/ORDER
  BY followed by CALL when a column is named `next`.

- Preserve user `_pathResult` fields and ordinary map types over Bolt while
  continuing to encode typed Cypher paths as path structures.

- Read comments and quoted names consistently across function calls, indexed
  receivers, aggregate map values and native vector expressions. Preserve
  predicate precedence and DISTINCT grouping while avoiding repeated prefix
  scans for ordinary subscript receivers. Keep deleted-entity read errors and
  property-null tests consistent across comments and quoted identifiers.

- Report WAL snapshot admission interrupted by shutdown as a closed WAL,
  consistently with snapshots that acquire the barrier during shutdown.
  Cancellation on an open engine still returns the caller cancellation error.

- Preserve quoted relationship type identity in correlated COUNT and EXISTS
  subqueries, including literal pipes and escaped backticks. Keep quoted spaces
  in graph identifiers used by schema declarations and full-text type filters, and retain whitespace-only
  property keys in retrieval filters instead of dropping their constraints.
  Ignore arrow spellings inside quoted endpoint names when determining
  relationship-cardinality constraint direction.

- Reject a node cascade when a peer has already deleted one of its staged
  relationships, including after the peer's write-behind generation is flushed.
  Prevent duplicate relationship-count decrements that made valid backups fail
  restore with a derived-count underflow.

- Reduce continued retrieval scratch allocations by reusing the exact-stage
  membership proof during HNSW candidate selection. Retain repeated bound-chain
  predicate syntax per statement while rebinding current parameter values.

- Consolidate schema DDL readers and transaction property ownership without
  changing admitted syntax or storage formats. Preserve parser-specific
  rejection boundaries and command-specific result scope.

- Reject stale write-behind node updates when a peer reserved its version before
  BEGIN but published its image afterward, preserving acknowledged increments.
  Unchanged stored NaN properties remain valid mutation preimages. Settle
  direct-commit replay ordering before WAL acceptance so rejected mixed-mode
  writes remain retryable without stranding later writers. Preserve the existing
  snapshot/rebase criteria and cascade relationship counters. Property/label
  preimage validation avoids loading separately stored embedding chunks.

- Preserve acknowledged write-behind updates and increments by validating
  unflushed competing writes. Complete snapshot/semantic WAL writes before
  physical replay and reconcile recovered label/relationship counts, preventing
  stale restore images and a later delete from making the database unreopenable.
  Preserve UNIQUE, deletion and restart behavior without a storage format change.
- Reuse bounded complete node snapshots for repeated explicit-transaction reads,
  and avoid copying already-owned relationship properties twice during namespace
  projection. Preserve caller-owned storage values and vectors; buffered
  relationship reads no longer expose acknowledged mutable property maps.
- Align CREATE DATABASE and EXPLAIN CREATE DATABASE with Neo4j's empty result
  schema, including replacement and supported composite forms. EXPLAIN returns
  a plan without catalog changes. Reject bare schema OPTIONS consistently,
  bind map parameters, and apply typed vector options without substring parsing.
- Maintain scoped full-text scoring documents between queries instead of rebuilding
  the entire corpus. Preserve exact case-sensitive indexed fields, deterministic
  relationship-property order, per-field phrase matching, committed snapshots and
  cancellation; release optional copies under the existing memory limits.
- Northwind benchmark seeds now check terminal write results and every generated
  relationship population, and retry CREATE batches only for typed retriable
  server statuses. Unknown commit outcomes are surfaced without replay.
- Reuse retained syntax through CALL, projection and iteration readers to avoid
  repeatedly parsing generated query fragments. Preserve Neo4j DISTINCT
  rejection and comment/newline-separated projection aliases.
- Filter property-restricted scans before materializing rejected nodes, resolve
  property names at the scan snapshot, and preserve embedding sidecar read
  contracts. Malformed node bodies now fail scans instead of silently returning
  an incomplete population.
- Read-only auto-commit statements whose only `CALL`s are `CALL { }`
  subqueries no longer load the stored chunk vectors of the nodes they match,
  like the same statement without the subquery. A statement that calls any
  procedure, runs a subquery `IN TRANSACTIONS` or under `USE`, or calls a
  plugin function outside the bundled APOC library keeps its full node reads,
  as do statements that write.
- Batch Graphify relationship inventory by at most 200 source nodes per request,
  retaining complete fan-out, repository isolation and stale-deletion guards.
- Honor the host's per-database result-cache size and TTL for Bolt, including
  `--query-cache-size 0`, using the same executor configuration as HTTP.

- Preserve runtime type errors for duration-plus-property expressions, avoid
  redundant reveal-lease and non-recording trace allocations, and honor optional
  Bolt peer-probe cleanup callbacks in the cross-platform regression test.

- Preserve exact JSON INTEGER values and whole-FLOAT kind through import, public results, remote parameters, export and supported backup/recovery boundaries. Numeric text and typed wire output retain accepted value and kind.
- Match equal INTEGER/FLOAT CDC selectors without rounding adjacent large integers; preserve native unsigned event values and observable numeric-kind changes.
- Decode float32 extrema and midpoint decimals at destination precision, avoiding rejected valid values and double rounding.

- Go query metadata and permission readers now require an explicit raw or accepted source stage; see [the source-stage migration guide](docs/development/cypher-source-stage-api.md).
- Require Go 1.27.3 (go.mod, CI, release and Docker builders). Go embedders and
  `.so` plugins must rebuild with Go 1.27.3. Roll up dependency updates: gqlgen
  0.17.98 (regenerated GraphQL executor), godog 0.16.0 (cucumber messages v34),
  gRPC 1.85.0, OpenTelemetry 1.47.0, qdrant client 1.20.1, google.golang.org/api
  0.310.0, docker/login-action 4.7.0, and UI dependencies.

### Added

- Add opt-in CUDA and Vulkan HNSW qualification beyond 4 GiB of resident
  1,024-dimensional vectors, sharing the full-scale Metal construction fixture.

- Heimdall plugin actions can opt into the public MCP server with `External: true`; combined tool registration retains the first name and logs collisions. Default examples remain internal. Plugins compile independently of the optional local inference adapter and load with the agentic harness disabled.
  Failed starts roll back; exported tools retire with their owners; server shutdown
  stops plugin-only installations; standalone MCP shutdown drains active requests
  without holding the registry lock.
- Normalize duration seconds/nanoseconds and preserve TIME offset versus DATETIME region identity in canonical temporal equality. Use typed temporal keys for allocation-free collection lookup.

### Changed

- Reduce native ingestion allocations by compacting physical cache facts.
  Preserve emitted facts and ordering, durability and storage formats.
- Go grammar consumers now pass an original-source byte offset to
  `StatementSyntax.LeadingCall(from)`; standalone callers pass `0`. See
  [retained syntax](docs/architecture/cypher-parser-modes.md#retained-syntax-in-shared-readers).
- Reduce per-record MessagePack metadata allocations using private decode state;
  failed decoders are discarded and large payloads remain supported without
  retaining their scratch buffers in the pool.
- Reduce temporary path, binding and predicate-row allocations while preserving
  retained path ownership and statement-context lifetimes.
- Revoke large-commit cache facts once at final publication instead of repeating
  the full projection for preparation batches; preserve snapshot and rollback
  semantics and conservative invalidation for unknown scopes.

- Go callers of `cypher.FormatFloat` now call the canonical `convert.FormatFloat` owner directly. Numeric JSON callers select the property or external-input domain; see [the numeric JSON contract](pkg/convert/numeric_wire_contract.md).

- Search candidate serving and local/LLM reranking require the supplied operation
  context instead of retaining test-only nil-to-background compatibility.
- Go storage, search, Bolt, Fabric, transaction-session, replication, auth, MCP
  and lifecycle APIs touched by this release require a non-nil context; nil
  no longer falls back to `context.Background()`. Embedders passing nil must
  pass their operation or owner context and rebuild. Accepted compensation and
  post-acceptance completion (session-close rollback, accepted replication
  apply, namespace index cleanup, server stop) now detach from cancellation with
  `context.WithoutCancel` of the owning context instead of a fresh background.
- Go parser and MERGE retry classifiers take an explicit operation context;
  canceled classification preserves the original commit error. See the
  [preparation API guide](docs/development/cypher-preparation-context-api.md).
- Go label-count capabilities receive the caller context through native metadata
  and wrapper scans; see [label counts](docs/api-reference/storage-label-counts.md).
  Reveal-lease inheritance uses an opaque `RevealScopes` handle instead of
  retaining a statement context; see [reveal handles](docs/development/reveal-scope-metadata-api.md).

- Plugin host configuration uses typed `heimdall.SubsystemHost` metadata;
  registration work retains its own context. Go hosts and plugins must rebuild
  and migrate loader calls and keyed literals; see [the migration guide](docs/development/plugin-host-metadata-api.md).

- Owned shutdowns join the existing completion channel with `WorkLifetime.JoinStopped`; bounded waits retain their caller budgets. See the [lifetime guide](docs/development/work-lifetime.md).

- Composite index and node-key tuple hashes frame each property separately, so
  delimiter-shaped values cannot collide before hashing and reject valid bulk
  writes. These hashes are process-local; persisted temporal keys are unchanged.

- Embedded Go index discovery, candidate/ordered reads, unique-value, transaction
  pending-merge, composite-key and keyed-digest APIs take the caller context and
  return errors. Migrate callers
  using the [index-read guide](docs/development/index-read-cancellation.md).

- Storage-backed Go APOC helpers use immutable `New(backend)` instances instead
  of module storage globals. Backend replacement publishes a new registry for
  future lookups; retained handlers and warmup caches stay bound to their
  original backend. `apoc.SetStorage` now returns an error. Rebuild Go consumers
  and plugins using the [APOC migration guide](docs/features/apoc-functions.md).

- Retire the graph-free Go `apoc/algo.PageRank` stub and bundled scalar
  registration. Native `CALL apoc.algo.pageRank` remains the supported graph
  ranking entry point; Go consumers/plugins must rebuild without the removed API.
- Go bulk storage readers and Louvain APIs receive the caller context; bulk
  read callers and custom storage implementations must rebuild against the
  [bulk-read API](docs/development/storage-bulk-read-go-api.md) and
  [Louvain API](docs/development/louvain-context-go-api.md) guides.
- Both Cypher `apoc.load.binary` and `apoc.load.stream` return serializable
  bytes read and closed within the statement. The Go `Stream` reader remains
  available; the canonical `Binary` loader accepts one optional config map.

- Registered Go Cypher functions receive an explicit caller context; bundled
  APOC I/O loaders are context-first and share the native file/URL capability.
  Rebuild embedding consumers and plugins using the [function migration guide](docs/development/function-context-go-api.md)
  and [APOC loader guide](docs/features/apoc-functions.md).

- Go write-behind mutations use `Append(BufferedMutation)`; index visibility
  markers use `SetIndexTombstones(keys, present)`. Flushes and retained authority
  accept the caller context directly. Retired per-kind and context forwarding
  entry points have migrated canonical callers; see the
  [transaction guide](docs/development/replicated-entity-commits.md).

- Go full-text and vector index creation use canonical `AddFulltextIndex` and
  `AddVectorIndex` operations with an explicit entity kind. Property-type
  creation uses `AddPropertyTypeConstraint` with typed options; parallel
  forwarding entry points are retired. See the [Go migration guide](docs/development/schema-fulltext-go-api.md).

- Go account state changes use `ChangeUserState(username, UserEnable | UserDisable | UserUnlock)` in place of separate enable/disable/unlock methods. User edits share one durable publication and audit boundary; see the [account mutation guide](docs/development/account-state-api.md).

- Go node runtime provenance and flags use `RuntimeMetadata` / `SetRuntimeMetadata`
  and immutable shared records. Stored and replication wire formats stay unchanged;
  see the [Go migration guide](docs/development/node-runtime-metadata.md).

- Go native transaction schemas use `Schema(SchemaPurpose)` for ordinary DDL or
  knowledge-policy edits. Composite participant callbacks bind their complete
  terminal contract together. Fabric terminal callbacks are context-first;
  commits require explicit `TerminalContexts` and rollbacks an explicit cleanup
  dispatch context. Rebuild Go consumers using the
  [participant lifecycle guide](docs/development/fabric-participant-lifecycle.md).

- Go entity commits use typed preparation, publication and encoding requests.
  Replication encodes accepted snapshots directly; public diagnostic operation
  images are detached. See the [transaction migration guide](docs/development/replicated-entity-commits.md#typed-go-admission-and-publication).

- Persisted relationship-search vectors use MessagePack with packed float32
  values. Authorized upgrades convert the active historical snapshot without
  rewriting Badger records; see the [recovery format guide](docs/operations/recovery-format-compatibility.md#persisted-relationship-search-vectors).

- WAL snapshots transcode eligible stored relationship properties through the shared
  frame writer, reducing temporary allocations while retaining stored visibility,
  buffered writes and recovery types. Values that normalize use the strict reader.

- Standard Go database creation uses `DatabaseCreateRequest{Name, Options}`.
  CREATE DATABASE initial options now publish atomically with its name through
  one authoritative catalog commit; standalone ALTER options remain separate.

- Go catalog construction and all catalog mutations now take an explicit context.
  Custom catalog storage must expose authoritative commit receipts; migrate
  callers and adapters using the [catalog API guide](docs/development/catalog-context-api.md).

- Go access-metadata reads use `ReadAccessMeta(AccessMetaReadRequest)` with
  `AccessMetaReadPoint` or `AccessMetaReadAll`. Migrate `GetAccessMeta` results
  to `.Entry` and `ScanAccessMeta` results to `.Entries` on the typed result.

- Transaction Go node updates use `UpdateGraphNode(node, policy)` with per-operation
  `ClientNodeEdits` or `StoredNodeImages`. Manual visibility uses
  `SetManualSuppression(kind, id, suppressed)` for nodes and relationships.
  Migrate removed methods and optional capabilities using the
  [storage Go migration guide](docs/development/transaction-node-deletion-api.md).

- Go batch WAL replay uses the canonical `ReplayWALEntry` applier and
  `ReplayResult.Record`; migrate the removed `ReplayWALEntries` convenience
  wrapper using the [WAL replay guide](docs/architecture/wal-property-bindings.md#go-batch-replay).

- Retire low-level raw Cypher, property and legacy batch replication commands;
  use normal Bolt/HTTP APIs or prepared entity transactions. Preserve their numeric
  slots as explicit errors. See the [replication migration guide](docs/development/replicated-entity-commits.md).

- Transactional Go node deletion now uses `DeleteGraphNode(id, mode)` with
  `CascadeEdges` or `RejectConnected`. Migrate the removed transaction methods
  and custom deletion capabilities using the
  [transaction deletion migration guide](docs/development/transaction-node-deletion-api.md).

- Embedded Go query readers now take explicit request contexts, and executor cache
  policy is configured on `NewStorageExecutor`. Migrate callers using the
  [Go API migration guide](docs/api-reference/README.md#embedded-go-query-readers-v144-migration).

- Update llama.cpp libraries and headers to v0.7.0, the Windows yzma adapter
  to v1.30.0, and Vite to 8.3.5 from Dependabot PR #1626.

### Cluster upgrade requirement

- Replay protection is always enabled for signed cluster traffic: every message requires a nonce and
  SignatureV2, and repeated messages are rejected. Old-format (v1 or nonce-less) messages are rejected.
  Upgrade every node in a cluster before resuming replication with this version. During a mixed-version
  window, peers reject messages and close connections; heartbeats, WAL replication, fencing, promotion, Raft consensus and
  forwarded writes across the version boundary fail. Plan a coordinated upgrade with a replication
  interruption; see [Securing Replication Traffic](docs/user-guides/clustering.md#securing-replication-traffic).

### Fixed

- Preserve authoritative wrapper admission and namespace preparation for WAL
  entity mutations, including accepted-failure outcomes and replay identity.
- Finish pending-index bookkeeping with its staged write so cancellation cannot
  make transaction point, label and property reads disagree.
- Retain caller cancellation, values and the existing default timeout through
  remote storage operations.

- Preserve the caller's cancellation error when a `CALL` fragment is read
  after its transaction opens; do not report an empty procedure name instead.
- Keep acknowledged replay, token persistence and post-durable count updates on
  one explicit completion lifetime, independent of client cancellation.
- Preserve transaction-memory inheritance when process defaults change or a
  database override is removed, including overrides equal to inherited values.
  Go configuration callers use per-setting optional overrides described in the
  [memory-limit guide](docs/operations/transaction-memory-limits.md).
- `gds.graph.project` retains request cancellation through node and relationship
  streams and checks it before publishing the graph projection.
- Transaction streams cancel lock reacquisition after a visitor returns, preserve
  intentional prefix completion, and never release another operation's lock.
- Explicit composite transactions see their own staged index drops in
  `USE ... SHOW INDEXES`; leading comments no longer route that statement through
  a different transaction when query normalization is disabled. Comment-only
  prefixes before Fabric subqueries are not executed as empty statements, and
  comment-led `WITH ... USE` prefixes retain their real row bindings.

- Snapshot/read-view admission observes caller cancellation while waiting for
  the write-behind retirement lock, including completed-cache admission.
- Sorted property-index readers retain their rebuilt key cache through an atomic
  write-to-read lock handoff, preventing repeated rebuild starvation under writes.

- Keep namespace-scoped label reads complete during index rebuilding and retain
  snapshot property names and node identities across database DROP/recreate.
  Low-memory backfills reduce their transaction batch after a size rejection.
- Stop indexed statement preparation on caller cancellation, retain accepted
  work until shutdown completion, and preserve terminal cleanup errors across
  repeated Close calls. Stored keys, payloads and storage version are unchanged.

- Escape CSV export identifiers, relationship types and headers containing
  commas, quotes or line breaks while preserving ordinary export bytes.
- Stop native bulk and buffered-overlay enumeration when its caller cancels;
  never publish a partial bulk collection after cancellation.

- Preserve warm graph caches when an explicit read-only transaction commits;
  actual or unclassified writes retain their cache publication and invalidation.
- Stop materialized candidate scans, projection and stable ordering when the
  caller cancels; retain stable ties without a second graph-sized sort buffer.
  Account for each keyed row reference against the query memory limit.
- Return cancellation instead of panicking when a canceled WITH scope flows
  into UNWIND.
- Apply the configured file/URL capability to bundled scalar APOC loaders and
  reject prohibited default-transport socket destinations after DNS resolution.
  Local loader reads observe caller cancellation at their I/O boundaries.

- Keep durable cache publication scoped to affected entities, publish final
  relationship images, and detach nested mutable read values. Preserve accepted
  native commit ownership when a waiting client checks activity or rolls back.

- Classify concurrent non-key updates as ordinary retryable write conflicts,
  preserve genuine unique-key claim violations, and prevent stale cached key
  images from overwriting acknowledged renames. Native commit validation refreshes
  endpoint heads after metadata callbacks, and buffered begin snapshots retain
  their target-presence cut across flushes. Infrastructure commit-read failures
  preserve their cause and database-level transaction failure status. Preserve
  UNIQUE ownership across prefix deletion, restart, buffered key reuse and crash
  recovery. Typed Go update requests retain observed images without read tracking;
  rejected observed updates never enter the WAL (#1655).

- Unify database-info metadata projection and range/vector index creation while
  preserving their public result, schema-transaction and vector-registration contracts.

- Preserve canonical parse diagnostics for malformed statements under both parser
  modes, including extra UNWIND aliases; standalone validator diagnostics retain
  their API identity.
- Composite statements claim their sole write database at the first actual
  storage mutation, so zero-row updates do not block a later write. Readers end
  before the writer commits; failed cleanup and unknown remote commit outcomes
  remain distinguishable. Issued transaction storage rejects nested transaction
  control, and transaction scripts retain bound parameters. No storage-format
  migration is introduced. See [participant lifecycle](docs/development/fabric-participant-lifecycle.md).

<!-- Author: Codex NOR-184 implementation lane, 2026-10-29. -->
- Share one checked integer owner for APOC math/number GCD and LCM. Return
  nonnegative values, apply the zero identities, and reject unrepresentable
  results without signed-magnitude or multiplication overflow. Registered calls
  reject null, fractional and out-of-range integer arguments through the existing
  checked numeric policy. The four Go exports now return `(int64, error)`;
  published handler fields now use admitted `registry.Callable` values, so
  registry and plugin consumers cannot silently discard an error result. Ordinary
  and error-bearing functions share the same checked callable invoker; root APOC
  and Cypher retain their argument policies without separate scalar invokers.
  See [the integer API and handler migration](docs/api-reference/apoc-integer-values.md).

- Preserve ordinary query text in `db.stats.retrieve('QUERIES')` while excluding
  administration and system history, matching Neo4j collection behavior.
- Recheck transaction detachment under the publication lock and detach returned
  before-images so client calls cannot mutate accepted commit ownership.

- Align remote composite database administration across native and ANTLR parsers,
  preserve quoted catalog names in SHOW/DROP commands, and reject trailing input
  before an existing database or alias can be changed.

- Preserve named single-node CREATE path bindings and their node labels, properties
  and publication atomicity.

- Preserve keyword-shaped ORDER BY operands and comment-separated ORDER BY spans
  without introducing additional query parsing.

- Accept whitespace and comment separators between `DETACH` and `DELETE` in
  row-scoped mutations when query normalization is disabled.

- Read compound keyword spans consistently for OPTIONAL MATCH, DISTINCT,
  MERGE actions and string/null predicates when query normalization is disabled.

- Report invalid Fabric CALL scopes before missing parameters; retain parameter
  checks before execution and EXPLAIN's existing missing-parameter behavior.

- Qdrant point deletion reports rejected storage mutations instead of returning
  `Completed` while the point remains stored. Missing points remain idempotent.

- Accept flexible whitespace in CREATE OR REPLACE DATABASE and reject malformed
  IF NOT EXISTS suffixes before creating or replacing catalog state.

- Reject malformed database DROP targets and invalid trailing clauses before
  catalog deletion. Standard and composite commands share quoted-name handling.
- Reduce Unicode lexer-input allocations and repeated Fabric keyword scans.

- Fix recursive graph-component JSON encoding while preserving exact admitted UTF-16 identities through an opt-in decoder policy.

- Encrypt saved remote constituent credentials and resolve runtime identities
  through the database manager. Enforce constituent access modes before remote
  dispatch, including dynamic graph selections and execution without a grant
  resolver; preserve read-only alias reads and writable-alias writes.

<!-- Author: Codex, NOR-180 implementation lane, updated 2026-10-29. -->
- Report logical WAL commit and abort record failures from explicit and implicit
  transactions through HTTP, Bolt, GraphQL and the CLI shell, retaining primary
  statuses, localized diagnostics and the actual native graph outcome across
  cleanup, cancellation, callback and procedure aggregation, and response
  formatting. Keep independently failed terminal records visible together.
  <!-- Author: Claude, NOR-180, 2026-10-30. -->
  A transaction start, commit or rollback failure without a more specific
  status now reports Neo4j's `Neo.DatabaseError.Transaction.Transaction{Start,Commit,Rollback}Failed`
  on every route, auto-commit statements included (previously `ClientError`,
  or `Statement.SyntaxError` on some routes).
  A failure after a transaction's work was committed (a failed post-commit
  step, or a failed WAL commit record), or a WAL failure of one part of an
  operation whose other parts committed, is never reported with a status drivers
  retry, alone or combined with other failures in any order: a retryable status
  becomes `Neo.DatabaseError.Transaction.TransactionCommitFailed`, and each
  combined failure keeps its own status in the message (previously, for example,
  `Neo.TransientError.General.DatabaseUnavailable`, so a managed transaction
  repeated stored work).

- Finish native application of accepted entity commands after transient commit
  conflicts, without another log entry. Release entity authority at successful
  publication and preserve explicit pending outcomes for recovery when native
  completion is unavailable. Keep pending replication work attached to its
  original receipt after uncertain WAL acknowledgement. Accepted errors expose
  their cause separately from their non-retryable public outcome. (Author:
  NOR-288 implementation lane, Codex.)
- Accepted native replay materializes stored timestamp images without stamping
  new creation times or normalizing the Unix epoch. Semantic transaction version 3
  preserves unset and real epoch timestamps separately for nodes and relationships,
  including nanosecond precision and instants outside the UnixNano range. Version 2
  payloads retain their existing decoding. New compact V2 relationship bodies
  preserve unset creation/update times with reserved flag bits; existing bodies
  retain their meaning and header size. No storage key change or in-place
  migration is required; readers must be upgraded before writing the new flags.
  (Author: NOR-288/NOR-292/NOR-303 implementation lane, Codex.)
- DROP DATABASE whose intent was accepted but whose acknowledgement failed
  now reports its applied or recovery-pending state as a non-retryable outcome, and
  the server finishes the drop itself, also when the client stopped waiting
  (timeout, disconnect, replication wait). Drivers honoring the non-retryable
  status no longer automatically replay the accepted DROP by name against a
  replacement database; an explicitly submitted new DROP remains a new command. Every DROP
  form, CREATE OR REPLACE and Qdrant collection delete finish a drop left pending
  by a failed final sync.
  (Author: NOR-288 implementation lane, Claude.)

- Keep typed relationship counts scoped through WAL, tracing, replication and
  managed database views. Journal catalog DROP intent before deleting data;
  retry or reopen completes interrupted cleanup without reopening an empty
  database as live. Preserve accepted write outcomes when acknowledgement fails.

- Keep a failed database DROP unavailable until durable cleanup completes, with
  recovery on retry, reopen and Restore. Refresh attached quota accounting before
  writes resume after Restore, preserving configured limits and accepted reservations.

<!-- Author: Codex implementation lane for NOR-207, 2026-10-26. -->
- Match APOC word-initial capitalize/decapitalize values, including ASCII-space
  boundaries and trimming. Plain capitalize changes only its initial character;
  camelCase and upperCamelCase retain their existing outputs.

- Publish each replication command to the in-memory WAL once; complete transport
  shutdown without holding admission locks or missing late connections.
- Prevent native node-deletion/relationship lock cycles and retain temporal
  uniqueness through commit completion.
- Clearing an absent database configuration succeeds when storage wraps its
  not-found error.

- Publish derived storage indexes and caches in commit order for overlapping
  entities and unique values, while allowing disjoint publications to progress
  independently. Preserve replacement property-index entries after deletion.
- Persist replacement transaction embedding chunks and remove obsolete chunks
  across repeated updates, rollback and database reopen.

- Preserve hidden stored node and relationship identity, quota usage and cascades.
  Order buffered, direct and maintenance writes together so flushes and restarts
  retain acknowledged graph changes, counts and indexes. Go storage reads normalize
  integers to `int64`; identical hidden relationship retries preserve the stored record.

- Preserve public parser RETURN items, aliases and DISTINCT through the shared AST
  owner, and keep quoted clause keywords inside their expressions.

- Propagate request cancellation through shared query readers, semantic validation,
  result metadata and cache admission, preserving live query and permission behavior.
- Share retained FOREACH bodies and CALL/UNION projection owners while preserving
  declared null fields, statistics and variable scope.

- Migrate the Go URL validator to `ValidateURL(url, URLPolicy)` with production
  defaults and explicit development/eval policies; update callers and examples.

- Register WAL recovery, snapshot and replication test databases with the shared
  fixture lifetime owner so assertion failures still close their resources.
- Keep generated plugin test sources outside repository package discovery.

- Keep configured credentials out of CLI help, startup and configuration errors,
  diagnostic URLs, logs, traces, profiler command-line output and provider errors,
  while preserving runtime authentication and explicit command-line precedence (#1505).

- Keep registered and dynamic procedure writes in the caller's rollback owner,
  enforce one writable composite database, and preserve periodic autocommit batch boundaries.

- Retain declared UNION branch schemas when participant metadata is absent, align both branch streams before DISTINCT, and keep nested planning on the UNION-aware entry.

- Preserve remote CALL imports, outer bindings and typed Bolt/HTTP values, including exact integer numbers and temporal offsets. Reject invalid scope imports before writes and retain scoped imports across constituent WITH clauses.

- Keep the compile-time type check of nested list comprehensions, quantifiers and reduce linear in their nesting: each
  local scope types its arguments once, and enclosing scopes no longer type arguments that read its variables.
  Deeply nested reads in new explicit transactions no longer spend seconds in validation.

- Keep transactional CALL batches independent while rolling back ordinary outer writes; preserve CREATE read phases, list element admission, and pagination opening order.

- Keep transaction adjacency reads local to incident pending relationships and reuse bounded snapshot equality candidates for row MERGE. Reuse newly created edge bodies during same-transaction cascades instead of repeatedly sorting pending Badger writes.

- Select only usable compiled GPU backends, and close replaced vector-file
  stores and slow-query log files through their owning lifecycle.
- Preserve pre-pin MVCC scan visibility at tied clock timestamps and use the
  shared platform directory-sync policy when writing recovery manifests.
- Deliver Bolt memory-pressure and HTTP body-limit responses before transport
  teardown; detect queued-client disconnects on Windows without reading payloads.
- Compute AMD64 vector norms with a correctly rounded square root, retaining
  SIMD reduction and multiplication without changing unit-axis vectors.
- Install Windows llama DLLs with the pinned yzma module and llama version,
  including the supported Vulkan installer wrapper.
- Build reusable CUDA llama archives without host-native CPU instructions.
- Distinguish invalid WAL directory paths from absent WAL data on Windows.
- Use device pointer mode for CUDA vector norms and wide coordinate offsets.
- Keep Vulkan push-constant data alive across the native binding and Go stack
  movement; cover normalization, search, and HNSW construction under forced
  stack relocation and garbage collection.
- Read pooled sequence embeddings through the Windows yzma adapter so BGE-M3
  returns normalized embeddings rather than zero token-output vectors.
- Resolve HNSW construction coordinates from its supplied file store when
  memory mapping is unavailable. Correct Windows test paths, resource cleanup,
  system database fixtures, and clock-dependent continuation deadline coverage.
- Run Windows build GPU detection from a PowerShell file so shell expansion
  cannot corrupt its variables; support Windows documentation virtualenv paths.
- Drain rejected GraphQL WebSocket messages within the transport limits before
  closing so Windows delivers the memory-capacity close frame instead of a reset.
- Isolate evaluation file-error fixtures and restrict native Go plugin and
  POSIX self-signal tests to platforms that support those operations.
- Recognize native Windows drive paths as local APOC files. Parameterize file
  paths in procedure tests and normalize documentation line endings when
  extracting executable Cypher examples.
- Make deferred-log outcome tests independent of clock resolution, calibrate
  cold-scan timing batches, and retain positive elapsed-time checks using
  collection work that spans a clock tick.
- Correct legacy Bolt DateTime seconds for clients that do not negotiate the `utc` patch, including properties on relationships inside paths. Named-zone parameters share the temporal constructor's DST resolution: choose the earlier overlap instant and shift gaps forward. Offset and named-zone values, nanoseconds and nested lists/maps retain their proper representation. UTC-patched Bolt 4.4 and Bolt 5.x retain their existing encodings.

- Concurrent identical `MERGE` statements on a uniquely constrained key now all succeed when they write the node they match (`ON MATCH SET`, or a later `SET`/`REMOVE`/`DELETE` of it), as in Neo4j: a later writer waits for the earlier one and writes on top of its commit, instead of failing with a UNIQUE violation. MERGEs that only read the node do not wait.
- Keep fresh nodes stable during traversal differential tests while retaining old-node decay and promotion controls.
- Preserve node properties and source metadata in retrieval procedure rows, graph
  hits and continuation pages when property decay is enabled.
- Evaluate EXISTS, COUNT and COLLECT subqueries through one expression owner in every clause. Preserve statement context for NOT EXISTS and reuse the cached indexed lookup for correlated predicates without OPTIONAL-row materialization.
- Share retained statement syntax, bound variable scopes and ordered result
  columns across execution, EXPLAIN, PROFILE and empty CALL results. Decode
  quoted YIELD aliases, preserve comment boundaries and bind every clause's
  input expressions before effects. Expand wildcards from the known scope and
  procedure registry, and expose complete facts to composite query planning;
  unresolved metadata is a terminal error rather than a guessed or empty header.
- Close internally allocated stores and WAL resources when recovery or startup fails; propagate malformed WAL manifests without panicking. Check test package boundaries for leaked stores and follow allocator identities through fields and call parameters.
- Preserve property names when buffered WAL records are replayed after snapshot
  restoration, including stores with different property-token assignments. Ambiguous
  historical records report missing name bindings instead of silently exchanging values;
  original-store upgrades retain verbatim recovery through the constructor; foreign
  records require their own bindings or lossless named properties. Durable dictionary
  identity and explicit dictionary epochs preserve names across repeated rebuilds
  and writes. Ordinary buffered records keep their existing v3 bytes; name tables
  are written only at dictionary and snapshot boundaries.
  Keep provenance and import under the engine lifetime owner: late replay returns
  the closed-engine error, and admitted work drains before teardown.
  Clean shutdown and successful snapshot compaction seal dictionary controls into
  v3 checkpoints so the previous release can reopen the store, including native
  backup restoration with write-behind disabled and no snapshot compaction. After an unclean
  stop, that release refuses without truncating the log with
  `unsupported WAL version 4 (max supported: 3)`. Start this release once and stop
  it cleanly, then the older release can open the store. The storage version is
  unchanged. This prevents new corruption; it cannot repair data already corrupted
  by an older binary during cross-store recovery.


- Configure sampler recovery spacing and unleased rearm with positive-millisecond
  `NORNICDB_MEMORY_RECOVERY_INTERVAL_MS` / `NORNICDB_MEMORY_RECOVERY_REARM_MS`
  and matching YAML keys; preserve the 5000 / 30000 ms defaults.

- Snapshot transaction-pool ceilings for each statement so hot reload applies
  only to newly starting work. Keep usage counters shared across generations.

- Preserve serving databases' process-wide transaction-memory settings when a
  later embedded `Open` fails; publish defaults only after a successful open.

- Bound upgraded GraphQL WebSocket messages by available application-policy
  capacity before JSON decoding, and admit GraphQL GET variables. Use gqlgen's
  supported adapter hook with an unconditional handler lifetime owner, including
  invalid initialization and cancellation. Charge full query/header bytes
  independently of body limits; retain the default transport when admission is off.

- Admit Bolt client payloads while accumulating chunks and before decoding, and
  admit HTTP metadata before all application middleware through the same policy,
  including Bolt's HTTP upgrade parser. Preserve bodyless control requests only
  with an empty raw query; retain credit through timed-out decoder workers.
  Admit all routed HTTP request bodies through the shared owner.
  Permit only bodyless h2c upgrades before admission; process body-bearing or
  chunked upgrade proposals as HTTP/1.1 through normal admission and body limits.
  Preserve bodyless upgrade, prior-knowledge h2c and TLS h2 request ownership.
  Release queued/disconnected reservations; preserve default unlimited Bolt
  framing when the opt-in application policy is disabled.

- Rearm application memory reclamation after 30 seconds without a released lease,
  allowing later unleased allocations to recover admission. Collection remains
  sampler-only, single-flight and conditional on fresh physical pressure.
- Preserve local variable bindings inside correlated subqueries in quantified
  path predicates, so nested list predicates count only qualifying paths.
- Bound retained traversal endpoint bodies to the requested fields after canonical visibility checks.
- Match Neo4j 5.26/APOC pair-list coercion, map keys and argument errors across embedded, HTTP and Bolt queries.
- Match Neo4j 5.26 vector similarity argument descriptions to their list-only signatures.
- Reuse bound nodes in MATCH before discovering candidates, preserving bounded WITH/MATCH streaming and avoiding unnecessary scans.

- Recover application memory admission after rejected queries leave idle Go heap
  pages resident in the cgroup. The shared sampler performs bounded, rate-limited
  reclamation and requires a fresh physical reading before reopening admission
  for HTTP, Bolt and buffered commits. Opt-in transaction/application limits keep
  their existing unlimited defaults (#1618).

- `recall-bench ingest` enables embedding when an embedding provider is set and
  fails when no corpus vectors were stored. It previously left embedding
  disabled, so hybrid runs silently fell back to BM25. Add OpenAI-compatible
  embeddings, Cohere-compatible HTTP reranking and `--embedding-workers`, and
  record the SciFact Titan V2 + Cohere Rerank 3.5 result in the README.

- Preserve issued search continuation qids when page production is canceled or
  exceeds a request/search-step deadline, allowing the same position to be
  retried before the fixed expiry. Other producer errors and failed delivery of
  a produced page still retire the stream and release capacity (#1580).
- Preserve typed-list parameters and stored list properties across collection
  functions and plugin adapters through one shared runtime-list reader.

- Stream fixed-length relationship MATCH inputs into aggregation and Bolt output,
  and preserve canonical query visibility before selecting scalar endpoint properties (#1496, #1497).

- Register existing quantization localization IDs in the typed catalog and repair
  benchmark-guide links required by strict release verification.

- Restore the list-index error source catalogs and existing translations so
  localization generation succeeds; check every typed message for source coverage.

- macOS installer/settings: preserve provider/startup configuration, replace old executable payloads safely, enforce one tray instance, and review existing settings after install. Configure independent AI services and Advanced overrides; confirm server stop/restart actions.

- Avoid allocating and filling an unused predicate scope for streaming WITH
  projections without WHERE; preserve ordered WITH scope handling (#1472).

- Reuse recovery encoding buffers across snapshot frames and WAL appends without changing their formats.
  Reclaim interrupted automatic snapshot temporary files at startup and compaction while retaining completed snapshots.
- Bound slow-query log redaction to avoid parsing large statements, reuse
  exact-text grammar verdicts, and redact hex/octal integer literals (#1358).
- Share syntax-verdict and upper-cased statement caches with Bolt and HTTP
  transactions, authenticated requests, GraphQL requests, USE and Fabric
  clones through a stable owner to avoid repeated validation. Release cached
  statement text after database, alias or constituent removal and shutdown (#1371).
  Keep live owners warm, evict dropped execution views, and key Fabric results
  by target identity and selection generation to survive retargeting.
- Find cgroup memory limits through mountinfo roots and namespaces, including
  inherited v1 limits, without reading unrelated cgroups (#1390).
- Derive the Go soft memory limit from the container's cgroup limit by default,
  and clamp configured limits above it with a startup warning (#1369).
- Own embedding providers through initialization, foreground/background use and
  shutdown. Join actual batch calls before model release and remove the locale
  test's shutdown-race workaround (#1487).
- Bound aggregate ANTLR prediction generations with an exactly counted ledger,
  and detach completed parsers so idle validators and kept trees release retired
  prediction state (#1382).
- Preserve the prompt wire format for custom legacy Ollama endpoints during batching and use array input for scalar calls to modern /api/embed endpoints.

- Batch Voyage text documents and Ollama inputs in real HTTP arrays, split provider requests within input/token budgets, and retain returned embedding usage without changing the public API (#1488).
- Parse transactional CALL batch clauses structurally and share static size/context admission between execution and EXPLAIN.
  Include every expression position in shared graph-effect and chain-dependency analysis, including graph-reading projections and predicates.
  Bind runtime sizes at the resulting chain boundaries and preserve every earlier committed batch when a later batch fails.
- Use canonical temporal equality for APOC collection membership and set operations, including typed Go parameters and temporal values nested in lists and maps.
- Idle automatic embedding workers wait for enqueue notifications. Recovery scans have a 30-second minimum
  interval, and all embedding batch paths honor foreground-pressure pauses. Model readiness and resume
  wake the worker pool; skipping deleted candidates continues draining pending work (#1230).
- Reuse pending embedding candidates between active claims so deleted index markers are not traversed again for every document. Durable markers and atomic storage writes remain authoritative across replay and restart.
- Keep a node findable by its indexed key while a concurrent write publishes it.
  Property, composite and uniqueness-backed node postings replace entries under
  one lock and retain unchanged keys. Transactions publish their committed-before
  and final node images, including repeated updates, label remove/restore, drain,
  recovery and replay. Cache and claim publishers consume that selected frame;
  their policies and operation-based counts and notifications are preserved.


- Require Go 1.26.9 and align the 1.26 CI/release/build pins with its upstream
  macOS 27 plugin-linker fix. Real Heimdall and function/procedure plugin loading
  tests retain their assertions and debug information (#1366).
- Enforce database node, relationship, byte and write-rate quotas when committing
  implicit and explicit transactions, including HTTP and Bolt. Reject an entire
  over-quota transaction before publication and keep cached byte usage in sync
  with committed updates and cascading deletes. Release admission/accounting
  before ordered synchronous listener delivery, allow concurrent unlimited
  transactions, honor cancellation while waiting, and preserve explicit quota
  statuses and Bolt connection reuse after rejection (#1366). Preserve the
  managed system-database owner for routed administration commits and canonical
  byte accounting across propertyless staged/point/stream representations.
- Reject unfinished comments consistently before HTTP, Bolt and native execution; preserve comment-aware CYPHER options, EXPLAIN schemas and PROFILE FINISH completion through re-entry.

### Added

- Optional local code-intelligence Git hooks: block staged reuse/refactor findings, refresh the
  existing code graph after main pulls, and align Graphify ingestion with the reference action.
  Supports standalone global installation, per-repository databases, every local main-ref update,
  and complete cursor-driven function scans. Endpoints and credentials use environment
  configuration with setup guidance.

- Default application HNSW traversal to scalar int8 with original-vector rescoring;
  `NORNICDB_VECTOR_HNSW_QUANTIZATION=none` retains full-precision traversal.
- Add HNSW scalar int8, product (4×–64×), and binary coordinate compression
  (with binary or 4/8-bit scalar queries),
  preserving original-vector construction, lexical hints, exact rescoring and checkpoints.
  Persist Qdrant collection quantization policies and honor request ignore/rescore/oversampling.
  Extend the full-corpus ANN benchmark to exercise the same compressed modes on both engines.

### Fixed

- Keep scoped CALL imports available after WITH while excluding unprojected imports from DISTINCT and grouping keys.
  Use structural value comparison for DISTINCT, grouping and collection deduplication without serializing lists or maps.
- Treat CALL (*) as a scope clause and keep imported variable types, including aggregate imports, in static validation.
  A CASE result keeps every alternative through list, function, operator and binding checks, which reject it only where none fits.

- Use store-owned read-only mappings for file-backed query rescoring and final
  vector selection, avoiding repeated file reads and internal vector copies.
  Keep public owning-copy semantics and retire mappings on growth, reload,
  compaction and close. The portable ReadAt path remains available (`nommap` build tag).

- Separate cached search responses by effective quantization ignore/rescore/oversampling
  and HNSW beam settings; retire cached responses when compression policy changes.
  Drop/recreate clears collection-owned compression overrides while embedding regeneration
  preserves them, so reused services return to their configured defaults.

- Build IVF-HNSW graphs for every nonempty cluster, retire minimum-size/maximum-count
  build filters, and return an error for missing routed graphs instead of exact scans.
- Search selected IVF-HNSW cluster graphs concurrently with at most four workers per
  query, retaining full per-cluster candidate budgets and merging in route order.

- Resolve named/property/chunk lexical HNSW seeds using indexed identities while preserving
  direct document anchors in insertion order.
  Train PQ codebooks with the same squared-distance assignments used by encoding, retaining
  subvector magnitudes; coarse IVF routing keeps cosine training. Pool CPU build scratch and
  encode HNSW coordinates while construction can borrow the existing mapped read lease.

- Honor the configured logger for unary/streaming gRPC request completion: successful requests log at debug,
  client failures at warning, and internal/service failures at error. Suppressed requests avoid log formatting/output.

- Accelerate ARM64 CPU dot-product scoring with independent NEON fused multiply-add accumulators,
  preserving block/tail handling and normalized signed-vector accuracy.

- Admit managed model-space chunks before dimension validation and restrict persisted exact queries to admitted
  vector identities. Retire fulltext and capacity accounting through both default Qdrant server constructors on drop.
  Serialize the first GPU brute-force snapshot/upload/publication with live index mutations before pipeline locking.
  Successful compressed pipelines avoid an unused flat GPU copy; compressed fallback uploads only after selection.

- Preserve global IVF-HNSW candidate budgets when nearest neighbours concentrate in one cluster, and retain lexical
  cluster selection when a small list falls back to exact scoring. Resolve BM25 document hints to named, property and
  chunk embedding IDs consistently for HNSW construction, k-means/PQ seeds and cluster lexical profiles.
- Complete Qdrant shared-index lifecycle handling: warm lazy reads, reject incomplete builds and provider failures,
  order acknowledged mutations after population/checkpoint restoration, retain Dot/Euclid magnitudes with file-backed
  vectors, and purge memory and persisted ANN state when an embedded server drops a collection.
- Delete Qdrant storage before final shared-index removal, so population cannot restore a point while its durable
  deletion is in flight.
- Honor Qdrant `params.exact`, forward `Query` search parameters, and report configured HNSW collection settings.
- Retain inserted HNSW build vectors on CUDA and Vulkan devices as well as Metal. Shared shard ordering and top-K
  merging reuse the existing kernels. Graph search explores the retained beam completely instead of truncating it
  at a round cap; the candidate-depth setting remains effective above the construction-quality floor.
- Recreate the cluster backend when an unfixed collection adopts a new vector dimension, retaining its k-means policy.
- Support `--gpu-backend cpu` / `NORNICDB_GPU_BACKEND=cpu` to disable all GPU-manager paths, including clustering.
- Replace a full HNSW result beam's worst heap member with one sift rather than a push/pop pair.

- Run Qdrant gRPC searches on the collection database's search index, the same index, ANN strategy and query as Cypher's
  `db.index.vector.queryNodes`, instead of a separate in-memory HNSW graph per collection. `NORNICDB_VECTOR_ANN_QUALITY`
  (including `compressed` IVF-PQ), k-means routing and exact rescoring now apply to Qdrant searches. `hnsw_ef` sets the
  request's HNSW beam, and a search without it uses the configured preset's `efSearch`, as Qdrant does. Selective payload filters widen the search instead of returning short. Points stay searchable
  across a restart. A database with vector search disabled returns no hits. Vectors are no longer indexed twice (#1370).
- Rebuild a search index from storage with the dimension of the first stored vector, not of the first stored node, when
  the dimension isn't fixed by an embedder, so a database storing its own vectors (such as a Qdrant collection) keeps
  them searchable after a restart.
- Drop a Qdrant collection's search index with the collection, as Cypher's `DROP DATABASE` does.
- Fix the GPU-assisted HNSW build (on by default on macOS) building a poor graph: on 88k 1024-d vectors recall@10 fell
  to 0.60. Every query of a GPU graph search started from the global entry point and searched two hops inside one
  4,096-node set shared by 512 queries. Each vector's search now starts at its own level-0 entry point (the upper-layer
  descent an insert makes), adds inserted vectors sharing a BM25 lexical signature band as seeds when hints exist,
  expands until its beam stops changing, and groups queries by entry point so each group keeps its own region; equal
  distances are ordered by lexical closeness. Vectors of one build batch also get each other as candidates (the batch
  scored against itself), which the graph search cannot see. CUDA, Metal and Vulkan share the fixed search.
- Use resident inserted vectors for native GPU HNSW construction. Metal scores its contiguous buffer with Metal
  Performance Shaders; CUDA and Vulkan score immutable device shards with their existing kernels. Their graph-search
  implementations remain available. Construction time and recall are workload/hardware measurements, not a universal
  speedup guarantee; see the vector ANN benchmark and hardware handoff.
- Build HNSW indexes on the CPU in parallel: each batch's level-0 candidate searches run concurrently (the insert's own
  search), then vectors are linked in order. Construction regressions compare recall with one-at-a-time inserts.
- Keep exact-search results in a bounded heap and score in parallel instead of sorting the complete scored population.
- Lower the default IVF-PQ exact re-rank depth (`NORNICDB_VECTOR_IVFPQ_RERANK_TOPK`) from 2000 to 200. This reduces
  exact rescoring work and can affect recall; compare explicit depths on the same corpus before choosing the tradeoff.
- Probe an eighth of the k-means clusters (at least 16) per query instead of a fixed 3, the rule IVF-PQ already used
  (recall@10 was 0.80 with 210 clusters); `NORNICDB_KMEANS_NPROBE` overrides it.
- Cluster a database with k-means soon after a bulk load finishes instead of at the next
  `NORNICDB_KMEANS_CLUSTER_INTERVAL` tick (15 minutes by default): a check every 10 seconds clusters a database whose
  vectors grew by a fifth since its last clustering and then stopped changing. `NORNICDB_KMEANS_GROWTH_RATIO` (0
  disables) and `NORNICDB_KMEANS_GROWTH_CHECK_INTERVAL` tune it.
- Build the GPU brute-force copy of the vectors only when a search first chooses GPU brute force. Attaching the GPU
  built it for every database, which held every vector again in host and GPU memory (about 690 MB for 88k 1024-d
  vectors) even when the vector count was outside the GPU brute-force range and it was never searched.
- Report IVF-PQ, k-means and IVF-HNSW strategies by name in a database's `searchStrategy` instead of `unknown`; runtime
  strategy transitions still only move between brute force and HNSW.
- Keep a Qdrant collection usable after its metadata is read back from storage. Stored numbers decode as the smallest
  integer type that fits (`int8` for 4 dimensions), which the collection reader rejected once roughly 10,000 points had
  pushed the metadata out of the node cache: the collection then reported "not found", or a Dot/Euclid collection fell
  back to Cosine. `convert.ToInt64` now accepts `int8`, `int16`, `uint8` and `uint16`.
- A statement stopped at its deadline reports Neo4j's `Neo.ClientError.Transaction.TransactionTimedOut` (server-configured
  limits) or `TransactionTimedOutClientConfiguration` (a Bolt client `tx_timeout`) instead of
  `Neo.ClientError.Statement.SyntaxError` (#1339).

## [1.4.3] - 2026-10-15

### Fixed

- Restore Neo4j zero-precision rounding for negative ties when no rounding mode is supplied;
  retain positive-precision and explicit `HALF_UP` behavior. Reuse shared rounding modes to preserve
  adjacent half values, large integers and positive zero in both one- and two-argument calls.

- Correct path-carrier regression fixtures to cover typed paths and ordinary boolean-marker maps separately,
  retaining public-query type-name and Cypher 25 rendering controls. Make the total-count recovery fixture
  enable WAL explicitly and verify its durable ACK record independently of test order.

- Preserve a transitive order for mixed native and remote graph values, and use entity identity consistently for
  snapshot equality and grouping. Keep ordinary maps with `_pathResult` keys classified as maps (#1325).
- Carry lexical predecessor state through cold map validation and repeated subquery-brace readers, retaining
  comment-separated subqueries without rescanning every query prefix (#1325).
- Validate existing node and relationship UNIQUE values through shared exact value comparison, avoiding list-key
  panics, scalar numeric duplicate acceptance, composite collisions and large-integer cache rounding (#1325).
- Publish buffered total node and relationship counters with their matching pending-delta retirement before
  callbacks, while retaining entity overlays and excluding updates from creation counts (#1325).

- Recognize comment-separated COUNT, EXISTS and COLLECT subqueries consistently when query normalization is
  disabled, using the shared lexical reader for execution and semantic variable checks (#1323).

- Return the shared runtime TypeError for numeric predicates in all/any/none/single quantifiers across row, compiled
  and context evaluation while preserving null, empty-input and short-circuit behavior (#1315 follow-up).

- Honor the already-accepted explicit Dijkstra missing-weight fallback instead of ignoring its fifth argument (#1316).

- Bind existing APOC node, relationship, path and temporal functions to native query values and the current graph;
  retain compatible custom plugin handlers and document unsupported capabilities separately (#1316, #1318).
- Propagate live link-prediction graph read errors and cancellation, and join owned graph-builder workers before
  returning so failed or canceled reads cannot produce a partial successful graph (#1316).

- Enforce node and relationship list-property uniqueness across typed and generic list representations, preserving
  exact large integer identities, composite values, transaction checks and buffered recovery (#1316).

- Keep buffered adjacency reads stable while a flush publishes caches: pending edges shadow the same persisted IDs,
  and acknowledged writes retain their query-cache revision when becoming durable. This prevents duplicate grouped
  counts and repeated cold `products_per_category` executions during the publication tail (#1316).
- Apply shared property visibility before search/similarity/Qdrant result formatting, continuation reuse, GraphQL
  subscription events and MCP/Heimdall related-node display fields, retaining explicit raw-read exceptions (#1316).
- Separate confirmed APOC procedure names from scalar plugin exports and document supported procedure capabilities
  rather than advertising unimplemented handlers as callable functions (#1316).
- Keep buffered label, relationship-type and endpoint counts consistent as a generation becomes durable, including
  count reads from publication callbacks. Retire each derived-count overlay with its matching persisted counters
  rather than counting both during the cache-publication tail (#1316).
- Preserve recovered update/delete before-images when releasing UNIQUE values, validate procedure migration
  destinations before removing legacy definitions, and preserve decoded plugin names through shared readers (#1316).
- Reuse verified property views within read-only statements and share active query reveal scopes with nested result
  services, avoiding repeated projection work and recursive read-lock acquisition (#1316).
- Resolve nonexistent named-zone local times consistently in datetime map constructors while preserving the distinct
  map/string overlap preferences. Preserve numeric CASE union types during static argument validation (#1316).
- Stop traversals when parent cancellation precedes the statement relay and return cancellation errors before an
  implicit write can commit. Retain stored identity during whole-path MERGE and apply visible properties when
  sorting entity collections without losing mutation bindings (#1316).
- Preserve remote entity kinds through list access and ordering, emit requested HTTP REST provenance with numeric
  relationship endpoints, and reject inconsistent sidecars with localized errors (#1316).
- Preserve typed MERGE/SET map and list parameters, temporal offsets, parameter isolation, and list ownership (#1239).
- Validate expression patterns and subqueries in their local scopes, preserve dynamic-label error timing and argument
  bytes, and distinguish nested map projections from pattern maps and `EXISTS`/`COUNT`/`COLLECT` bodies. Preserve
  imported subquery ordering and validate original nested syntax before binding substitution (#1263, #1284, #1289,
  #1290, #1291, #1295, #1307, #1308).
- Correct mixed CASE/numeric-union inference, comprehension/reduce/quantifier local types, composed list indexes,
  `WITH` type constraints, nullable-path argument errors, safe DELETE targets, and row-dependent string predicates
  (#1260, #1271, #1302). Distinguish CASE keywords from variable, property, map-key and iterator names (#1270, #1298).
- Keep qualified plugin function calls on their registered handlers across argument, Boolean and path readers,
  including spaced and quoted name components and calls beside builtin names (#1279, #1303).
- Honor inclusive GraphQL path bounds and shortest-path correctness through shared Cypher authorization, filtering,
  traversal and cancellation. Stop safe bound-endpoint traversals at parameterized LIMIT without truncating before
  ordering or row joins. Cancel plain DFS promptly without per-edge Context.Err calls (#1238, #1268, #1275, #1297, #1304).
- Cancel active statements when a client disconnects behind a full Bolt message queue on Linux and macOS,
  including sockets with unread data (#1276).
- Retain pending writes and pinned snapshots in label/REVEAL caches; bypass result caching in explicit transactions,
  procedure callbacks inside implicit writes, and while decay can change visibility (#1254, #1267, #1272, #1301).
- Apply property visibility consistently to projections, paths and inline patterns while retaining stored fields needed
  by mutations and REVEAL. Avoid repeated storage-wrapper discovery during ordinary property reads (#1272, #1300).
- Resolve decay/policy lookups using database-qualified IDs, retain visibility metadata through storage caches,
  migration and anonymization, and use relationship update time for VERSION decay (#1228, #1229).
- Initialize entity timestamps without overwriting supplied times. Advance timestamps only for actual SET/REMOVE
  and vector changes; preserve creation/no-op times, sidecar embedding metadata, conflict detection and rollback
  (#1259, #1292). Remove separately stored embeddings when deleting nodes or moving vectors inline (#1228).
- Preserve exact recovery property types and metadata through WAL v3 sidecars and NDS2 v2 snapshots; retain legacy
  integer precision and report snapshot vector metadata from the data actually exported. Reject unknown WAL
  versions without destructive repair (#1262, #1296). Rebuild buffered recovery caches and retained MVCC history
  from typed bodies, keep distinct versions across multiple unflushed commits and repeated mutations, and clear
  unavailable-vector metadata when exported named vectors are nil or empty (#1311).
- Preserve genuine remote node/relationship identity through transport decoding, nested HTTP result positions,
  Fabric bindings, property readers and graph functions. Ordinary maps retain their own properties and never acquire
  identity from entity-shaped keys. Keep null projections and context/collection/COALESCE reads consistent
  (#1273, #1293, #1299, #1305). Preserve remote numeric/element identity and ordered path values across
  HTTP and Bolt output, including nested maps, without exposing private identity metadata (#1312).
- Resolve database entitlements consistently across transports and Fabric. Require administrator permission to
  install, replace or drop custom procedures; preserve exact-case catalog identity and CALL grammar; restrict
  nonadministrator connection listings to the caller's own connections; reject unsafe system SHOW tails and
  unauthorized results in open HTTP transactions. Preserve differently-cased procedure records across interrupted
  migration, install/drop operations and retryable storage failures (#1235, #1277, #1283, #1294, #1310).
- Invalidate cached Basic credentials after password changes and reject stale in-flight cache writes while preserving
  public cache setter signatures. This does not revoke existing JWTs or sessions (#1283).
- Publish embedder readiness/replacement to cached executors and native transports, with one provider snapshot per
  request. Return retryable search_not_ready HTTP 503 when readiness changes during embedding. Chunk long input
  for OpenAI-compatible embedders as for other providers (#1286).
- Preserve native GDS numeric values and list defaults, validate unsafe Long-to-Double imports, respect graph-drop
  permissions and align existing FastRP behavior. Declare vector similarity arguments as LIST<INTEGER | FLOAT>.
- Keep verification path gates correct for large/renamed changed-file lists, relative overrides and Makefile/workflow
  changes, and compare allocation workloads at the actual merge base (#1241, #1288).

### Compatibility

- Go API: genuine RemoteEngine.QueryCypher entities and paths use storage.RemoteEntityValue and
  storage.RemotePathValue. Direct unnamed-map or driver-path assertions must adapt; forwarding must preserve
  markers. Use storage.PublicRemoteMap for plain-map interoperability: an explicit map cast discards custom JSON
  marshaling. See
  [remote entity values](docs/architecture/remote-entity-values.md).
- Go API: cypher.GraphProjection.NodeProperties values preserve their projected types (int64, float64, []int64 or
  []float64); direct consumers must handle those types.
- Older binaries ignore WAL v3 sidecars and recover the prior lossy JSON projection; they reject NDS2 v2 snapshots.
  Keep pre-upgrade snapshots and matching WAL for full-fidelity rollback. See
  [recovery format compatibility](docs/operations/recovery-format-compatibility.md).

### Development and documentation

- Align rapid develop integration, release branches, and scoped maintainer operational/documentation PRs into main,
  including verification and synchronization requirements. Keep GHA verification/nightly/canary workflows disabled;
  manual runs require administrator approval. Existing main push and tag publishing triggers remain unchanged.
- Through October 31, 2026, record local verification results on each PR. A maintainer-approved release batch may
  merge focused-validated fixes and use one combined full verification, with its exact head/base/result shared on
  participating PRs. Preserve canceled/failed-run records and fix integration regressions through follow-up PRs.
- Split pipeline orchestration, projection, mutation and value helpers without changing package declarations or behavior;
  each extracted file and the remaining executor fit the 2,500-line limit (#1306).

## [1.4.2]

### Added

#### Cypher language

- Cypher 25 query structure: `NEXT` chains query parts
  (`RETURN 1 AS a NEXT RETURN a + 1 AS b`), `WHEN c THEN q … ELSE q` picks a
  branch, `{ q }` braced query parts group UNIONs (also inside subquery
  bodies), and `RETURN` / `WITH … GROUP BY keys` groups explicitly, with
  Neo4j's implicit-grouping error. Results match Neo4j 2026.09 (#1028).
- Cypher 25 expressions: `RETURN ALL` / `WITH ALL`, interpolated strings
  (`s"{p.name} is {p.age}"`), map comprehensions
  (`{k: v IN m WHERE v > 1 | k: v}`), `n IS [NOT] LABELED <label expression>`,
  dynamic label and type tests (`WHERE n:$(e)`, `n IS $any(l)`), `allReduce(...)`
  and `PROPERTY_EXISTS(n, key)` (#1028).
- Any clause (`WITH`, `MATCH`, `UNWIND`, `CALL { }`, `FILTER`, writes, `UNION`)
  may follow a `SHOW` command's `YIELD`, and sees only the yielded columns
  (`RETURN category` after `YIELD name` is now "Variable not defined") (#1028).
- GQL path selectors and path modes: `ANY SHORTEST | ALL SHORTEST |
  SHORTEST k [GROUPS] | ANY [k] | ALL [WALK | TRAIL | ACYCLIC]`, with the
  pattern's own predicates choosing candidate paths and the clause's `WHERE`
  filtering the selected ones, and Neo4j's SyntaxErrors for invalid
  combinations (#907).
- Quantified path patterns, `(a)((x)-[r:T]->(y) WHERE r.w > 1){1,3}(b)`, and
  parenthesised path patterns, `MATCH p = ((a)-->(b) WHERE …)`. Variables
  inside a group bind lists, the group's `WHERE` applies to each iteration, and
  parameters and functions work in group predicates (also under `SHORTEST k`)
  (#907).
- Match modes `MATCH REPEATABLE ELEMENTS` and `MATCH DIFFERENT RELATIONSHIPS`.
  A relationship variable named twice in one `MATCH` matches nothing under
  `DIFFERENT RELATIONSHIPS` and joins under `REPEATABLE ELEMENTS`; without a
  mode it is the openCypher TCK's SyntaxError (#907).
- Dynamic labels, relationship types and property keys as in Neo4j 5.26:
  `$(expr)`, `$all(expr)` and `$any(expr)` in `MATCH`, `CREATE` and `MERGE`
  patterns, `SET` / `REMOVE n:$(expr)`, `SET n[key] = v` and `REMOVE n[key]`,
  including `MERGE` actions and `FOREACH` (#907).
- Cypher 25 `VECTOR` and `UUID` values: `vector(value, dimension, type)`,
  `vector_dimension_count`, `vector_distance`, `vector_norm` (float32, bit for
  bit with Neo4j), `uuid()` (v7), `uuid(text)`, `uuid(msb, lsb)` and
  `uuid.mostSignificantBits` / `leastSignificantBits`, with equality, ordering,
  `IS :: VECTOR(n)` / `IS :: UUID`, storage as properties, Bolt and HTTP
  encodings, and Neo4j's compile-time type errors (#907).
- Property type constraints accept every Neo4j property type: unions
  (`IS :: INTEGER | STRING`), `LOCAL TIME`, `ZONED TIME`, `DURATION`, `POINT`,
  and synonyms such as `TIMESTAMP WITH TIME ZONE` or `VARCHAR`. `SHOW
  CONSTRAINTS` reports the normalized type (#907).
- Support `LIST<T>` property type constraints (`REQUIRE n.tags IS :: LIST<STRING NOT NULL>`)
  for scalar element types, as primitives and inside `REQUIRE { ... }` contracts.
  `LIST<T>` is stored as Neo4j's canonical `LIST<T NOT NULL>`; every element must
  match `T`, and creation validates existing data.
- Every spelling Neo4j 5.26 accepts for a uniqueness or key constraint
  (`IS [NODE | RELATIONSHIP | REL] UNIQUE | KEY`, on one property or a
  parenthesized list) creates the constraint; most were rejected as invalid
  syntax (#1028).

#### Functions and procedures

- Cypher 25 functions: `coll.distinct`, `coll.flatten`, `coll.indexOf`,
  `coll.insert`, `coll.max`, `coll.min`, `coll.remove`, `coll.sort`,
  `string.indexOf`, `string.join`, `string.regexReplace`, `cardinality()` and a
  fourth `limit` argument to `replace()`, with Neo4j 2026.09's ordering,
  equality and errors. `coll.*` and `string.*` are also accepted in Cypher 5
  statements as extensions (#907, #1028).
- GQL function aliases (`ceiling`, `ln`, `local_time`, `local_datetime`,
  `zoned_time`, `zoned_datetime`, `duration_between`, `path_length`,
  `collect_list`, `percentile_cont`, `percentile_disc`, `stdev_samp`,
  `stdev_pop`) call the function they name; the result column keeps the name as
  written. Under Cypher 5 they are NornicDB extensions (#1028).
- `format(value [, pattern])` prints temporal values and durations with Java
  `DateTimeFormatter` / Neo4j duration patterns, and in Cypher 25 statements
  `date()`, `datetime()`, `time()`, `localtime()` and `localdatetime()` parse
  text with a pattern (`date('1986-11-18', 'yyyy-MM-dd')`), checked against
  7,000+ answers recorded from Neo4j 2026.09 (#907, #1028).
- `db.schema.nodeTypeProperties()` and `db.schema.relTypeProperties()` derive
  the property schema from the data, with Neo4j 5.26 type names in Cypher 5 and
  2026.09 names in Cypher 25 statements (they were ProcedureNotFound) (#1028).
- `SHOW [ALL | NODE | RELATIONSHIP] UNIQUE | EXISTENCE | KEY | PROPERTY TYPE
  CONSTRAINTS` lists constraints of that kind (every kind but `ALL` was
  "unsupported query type"). Under Cypher 25 the listing uses Neo4j 2026.09's
  type names and columns, and a constraint's `id` is stable across listings
  (#907, #1028).
- `SHOW TRANSACTIONS` has the `currentQueryProgress` column in Cypher 25
  statements, where a null transaction id matches nothing instead of raising a
  TypeError (#1028).
- `apoc.custom.installProcedure`, `declareProcedure`, `dropProcedure` and `list`
  install a parameterised statement with a typed signature, called as
  `CALL custom.<name>(...)` and portable to Neo4j with APOC. Installed
  procedures survive a restart; custom functions are not provided (#1066).
- `text.locate(text, quote, {line, tolerance, from, to})` finds a cited quote's
  span in a text and returns `{start, end}` in code points, or null. It
  tolerates case (including `İ`), whitespace runs, typographic quotes and
  dashes, markdown emphasis and links, reply markers, JSON escapes and a copied
  line label. A NornicDB extension.
- `uuid.v5(namespace, name)` returns the name-based (version 5) UUID, so the
  same arguments always give the same UUID and `MERGE` can deduplicate on it. A
  NornicDB extension.
- `kp.suppress` / `kp.unsuppress` hide a node or relationship from reads on
  demand, and undo it (#1064).

#### Search and retrieval

- Relationship search: with `NORNICDB_SEARCH_RELATIONSHIPS_ENABLED=true` (YAML
  `search.relationships_enabled`), relationship properties get their own
  keyword and vector indexes, embedded in the background. Search them with
  `CALL db.retrieveRelationships({query: '...'})` or `relationships: true` on
  `POST /nornicdb/search`; results carry the relationship, its type and its
  `start` / `end` nodes. Off by default; node search is unchanged. With
  `NORNICDB_PERSIST_SEARCH_INDEXES` the vectors survive a restart (#1065, #1150).
- Relationship search has its own property lists:
  `NORNICDB_SEARCH_RELATIONSHIP_BM25_PROPERTIES` for keyword text and
  `NORNICDB_EMBEDDING_RELATIONSHIP_PROPERTIES_INCLUDE` / `_EXCLUDE` for
  embedding text, each falling back to the node list when unset. Changing a
  list re-embeds saved relationship vectors (#1154).
- `db.retrieveGraph` ranks matching nodes and relationships in one list (`kind`
  is `'node'` or `'relationship'`), and `db.rretrieveGraph` reranks that fused
  pool with the configured reranker in one call. Both return rows or, with
  `n` / `maxResults`, one page (`YIELD page` works after other clauses), with
  the query chunk counts and `matches` (#1065, #1139).
- Every search hit says what matched and where: a `matches` column on
  `db.retrieve` / `db.rretrieve` / `db.retrieveGraph` rows and a `matches` field
  on page results, HTTP and gRPC hits. A vector hit lists its best embedding
  chunks with their scores; a keyword hit lists up to 32 query-term
  occurrences, rarest terms first. Each gives the property and `[start, end)`
  code-point offsets, so `substring(node[m.property], m.start, m.end - m.start)`
  is the passage. Existing embeddings need no re-embedding; `matches: false`
  skips the work (#1060, #1152, #1157).
- `db.retrieve` takes `where`, any Cypher predicate on the candidate (bound as
  `node`, with the statement's parameters), checked before `limit` so `limit`
  counts only passing results:
  `CALL db.retrieve({query: $q, where: 'node.current IS NULL OR node.current <> false'})`.
  Patterns (`EXISTS { (node)<-[:HAS_SOURCE]-(...) }`) work. In `db.retrieveGraph`
  and `db.retrieveRelationships` a relationship candidate is bound as
  `relationship`, `start` and `end` (#1133, #1135).
- `NORNICDB_SEARCH_BM25_LABELS` (YAML `search.bm25_labels`) limits keyword
  indexing to nodes carrying one of the listed labels, as
  `NORNICDB_EMBEDDING_LABELS_INCLUDE` does for embeddings (#1067).
- Long search queries: `NORNICDB_SEARCH_QUERY_MAX_CHUNKS` (default 32) sets how
  many 512-character chunks of a query are embedded and searched. Rows, pages
  and HTTP responses report `query_chunks_searched` and `query_chunks_total`;
  dropped chunks set `fallback_reason: query_chunks_dropped`, and
  `NORNICDB_SEARCH_QUERY_CHUNK_OVERFLOW=error` fails such a query instead.
  Previously the extra chunks were dropped silently (#907).
- `NORNICDB_SEARCH_RERANK_TRUNCATION=false` (YAML `search_rerank.truncation`)
  makes a Voyage rerank over the model's token limit fail visibly instead of
  being shortened by the provider. The default stays `true` (#907).

#### Storage, durability and operations

- Opt-in write-behind commit buffer (`NORNICDB_ASYNC_WRITES_ENABLED=true`, YAML
  `database.async_writes_enabled`). Auto-commit statements are acknowledged once
  validation, constraints and receipts have run and the commit is written to
  the WAL; a background flusher writes them to Badger. Reads, index lookups,
  counts and constraint checks see acknowledged writes before they are flushed.
  These writes survive a process kill but not a power loss. Per statement:
  `CREATE` 60 µs → 21 µs, relationship `CREATE` 134 µs → 42 µs.
- The write-behind buffer sizes itself. `NORNICDB_ASYNC_FLUSH_INTERVAL` (`auto`
  by default) sets only the initial delay, which then follows the measured
  flush latency (5 ms–1 s). `NORNICDB_ASYNC_MAX_OPS` (YAML
  `database.async_max_ops`; `0` / `auto` = 100,000 ops) caps the batch size, and
  a log warning explains when a manual cap or interval doesn't fit the measured
  throughput. `StrictDurability` keeps the buffer off.
- Over HTTP, a write accepted through the write-behind buffer returns
  `202 Accepted` with `X-NornicDB-Consistency: eventual` and the same commit
  receipt a durable write gets.
- Change Data Capture in Neo4j's event format. Turn it on per database with
  `txLogEnrichment` (`OFF`, `FULL`, `DIFF`) in `CREATE` / `ALTER DATABASE ...
  OPTIONS`, then read changes with `db.cdc.current()`, `db.cdc.earliest()` and
  `db.cdc.query(from, selectors, limit)`. Changes are written in the same commit
  as the data and kept for `NORNICDB_CDC_RETENTION` (`48h`). Events carry
  NODE KEY / RELATIONSHIP KEY values, which `key` selectors match. See
  docs/user-guides/change-data-capture.md (#937).
- Bolt `tx_metadata` on `BEGIN` or on an auto-commit `RUN` becomes the
  transaction's metadata, visible in CDC events and `SHOW TRANSACTIONS`.
- `nornicdb-admin database check-ids [--repair]`, an offline check that finds
  nodes and relationships that lost their ID-dictionary entry or were
  renumbered (see the rolled-back-ID fix below), and with `--repair` restores
  those their index keys identify unambiguously (#907).
- `NORNICDB_BOLT_MAX_CONNECTIONS` (YAML `server.bolt_max_connections`) caps
  concurrent Bolt connections on every transport; rejected connections are
  logged, at most once every 30 s (#1018).
- The Northwind benchmark script can also run FalkorDB, Memgraph and LadybugDB
  on the same data and writes one combined report, with `--nornic-only`,
  `--falkor-only`, `--memgraph-only` and `--ladybug-only` flags and a
  `NORTHWIND_GOGC` setting.

### Changed

#### Behaviour

- Writes are durable by default: `NORNICDB_ASYNC_WRITES_ENABLED` now defaults to
  `false` (it was `true`). Every Cypher write commits through the transaction,
  so constraint violations, receipts and visibility are settled at commit, as
  in Neo4j. Single-statement writes are slower than with the old async default;
  turn on the write-behind buffer to trade some durability for that speed.
- The Bolt server no longer caps connections at 100 by default:
  `NORNICDB_BOLT_MAX_CONNECTIONS` defaults to `0` (no cap) (#1018).
- `vector.similarity.cosine` and `vector.similarity.euclidean` return Neo4j's
  scores, bit for bit: `max((1 + cos) / 2, 0)` and `1 / (1 + d²)` in float32,
  both in [0, 1] (they returned the raw cosine and `1 / (1 + d)`).
  `db.index.vector.queryNodes` / `queryRelationships` score COSINE and EUCLIDEAN
  indexes on the same scale; candidates are ranked cheaply and only the returned
  hits are scored exactly, so these queries don't slow down (#907).
- Statements written `CYPHER 25` follow Neo4j 2026.09's rules where they differ
  from 5.26, and Cypher 5 statements keep 5.26's: in Cypher 25 `$` always
  starts a parameter (`L$props` is label `L` plus `$props`) but may appear
  inside a name in Cypher 5 (`a$b`); `toString()` writes lists, maps and
  entities; strings concatenate with any value but a map or entity; negative
  `substring()` bounds are ArgumentErrors (#907, #1028).
- Cypher 25 statements reject forms Neo4j 2026.09 removed: `SET x = e` and
  `SET x += e` with a node or relationship `e`, and a property value that reads
  an entity the same `CREATE` or `MERGE` creates (#1028).
- `db.index.vector.queryNodes` / `queryRelationships` with a text query fail
  when the query has more chunks than `NORNICDB_SEARCH_QUERY_MAX_CHUNKS` or a
  chunk's embedding fails, instead of silently averaging the rest (#907).
- `search_method` ends in `+rerank` only when the reranker actually ordered the
  results. A failed provider request, an unusable answer or flat scores set
  `fallback_triggered` with `rerank_failed`, `rerank_scores_flat` or
  `rerank_no_candidates`, and a failed rerank isn't cached. `db.rerank` fails
  with "rerank failed" instead of returning the input order (#1019, #1141).
- The graph rerank is given each candidate's matched passage within a character
  budget instead of its first characters, and sends a relationship only the
  properties on relationship search's list (#1154, #1159).
- Rename the knowledge-policy and decay procedures to the `kp.*` namespace:
  `kp.info`, `kp.profiles`, `kp.policies`, `kp.resolve`, `kp.deindexStatus` and
  `kp.decayInfo`. The functions `reveal()`, `decay()`, `decayScore()` and
  `policy()` keep their names (#1064).
- Built-in procedures (fulltext, vector, index, RAG, APOC load/export/periodic,
  `apoc.algo.*`, `gds.*`) read their evaluated arguments, so variables,
  expressions and parameters work where only literals did
  (`WITH […] AS c CALL db.rerank({query: 'q', candidates: c})`). A null required
  argument fails with `ProcedureCallFailed` and a wrong-typed value with
  `TypeError`, as in Neo4j (#907).
- Some built-in procedure signatures declare what they read and yield:
  `apoc.algo.pageRank(nodes :: ANY, config :: MAP)`, `apoc.algo.wcc(nodes)`
  (yields `componentId`), `gds.linkPrediction.*.stream(graphNameOrConfig,
  config)`; `gds.linkPrediction.predict.stream` yields `score` instead of the
  declared `probability`, and `apoc.algo.louvain` no longer declares a `score`
  it does not yield (#907, #1164).
- `db.temporal.asOf` and `db.temporal.assertNoOverlap` take evaluated arguments
  with real signatures, so `datetime()`, `date()`, variables and expressions
  work, and read validity bounds the way `TEMPORAL NO OVERLAP` constraints do.
  Bounds stored as `datetime()` values could return nothing before.
- A plugin function overrides a built-in of the same name in every evaluator;
  when the plugin cannot take the call the built-in answers, and any other
  plugin error is the statement's error. Plugin functions are found by their
  name as written (`apoc.text.camelCase`); another letter case is an unknown
  function, as in Neo4j with APOC (#1163).
- Functions the engine evaluates itself (`apoc.coll.*`, `apoc.map.*`,
  `apoc.convert.*`, `apoc.text.join`, `date.*` / `datetime.*` accessors,
  `point.*`, …) are callable without the APOC plugin loaded, for example on
  Windows where plugins cannot load (#907).
- `apoc.cypher.runMany` numbers each statement's rows from 0, follows them with
  a row `-1` holding the statement's statistics, and accepts APOC's config map
  (`{statistics: false}`). `apoc.coll.frequencies` returns `[{item, count}]` in
  first-seen order and `apoc.coll.frequenciesAsMap` returns `{item: count}`,
  counting equal numbers together, in the built-in and the plugin (#1164).
- The APOC, feature-parity and plugin docs say which `apoc.*` and `gds.*` names
  are NornicDB extensions rather than APOC or GDS (#1105).
- The WAL is much smaller: new records store their payload as raw bytes instead
  of base64 JSON, and write-behind payloads are zstd-compressed. On the
  Northwind seed the WAL dropped from 743 MB to 62 MB. Existing WAL files still
  replay.
- `NORNICDB_ASYNC_MAX_NODE_CACHE_SIZE` and `NORNICDB_ASYNC_MAX_EDGE_CACHE_SIZE`
  are deprecated and default to `0` (auto). If `NORNICDB_ASYNC_MAX_OPS` is unset
  and either is set, their sum is the cap. `auto` is accepted for the async
  settings in env and YAML.

#### Performance

- Bulk loads under `UNIQUE`, `NODE KEY` and `TEMPORAL NO OVERLAP` constraints
  and `REQUIRE { ... }` contracts no longer slow down as data grows
  (#1114, #1120, #1126):
  - Checks within a transaction compare only pending nodes with the same key
    value: 16,000 nodes under one `UNIQUE` constraint, 10.3 s → 161 ms.
  - Multi-property `NODE KEY` / `UNIQUE` constraints use an index of their own
    instead of a label scan: 1,000-row `MERGE` batches had grown from 1.2 s to
    5.2 s within 8,000 nodes and now stay at about 0.13 s.
  - `TEMPORAL NO OVERLAP` reads only the written key's history: 200-node
    `MERGE` statements stay at ~41 ms instead of growing to 217 ms, including
    after a clean restart; a constraint created over existing data fills its
    index at creation.
  - Committing many temporal nodes in one transaction takes linear time: 8,000
    nodes, 79 s → 98 ms.
  - Under write-behind, the checks look up only buffered nodes with a matching
    key: 8,000 buffered writes, 8.5 s → 106 ms.
- `MERGE` of new relationships from a highly connected node walks the smaller
  endpoint's relationships instead of every edge of the busy node: 200-row
  batches, 2.87 s → 8.6 ms.
- Concurrent writes contend less: node and relationship ID lookups are spread
  across 64 locks (batched `UNWIND` node creation with 16 writers, 69k → 148k
  nodes/s), label and relationship-type counts no longer serialize commits
  (~31% faster with 16 durable writers), and statements with inline literals
  no longer contend on shared caches.
- `UNWIND ... CREATE` without other clauses writes all rows in one bulk
  operation, `UNWIND ... MATCH (a:L {id: p[0]}), (b:L {id: p[1]}) CREATE ...`
  batches reuse their prefetched lookups, and relationship batches reuse
  endpoint labels already read by `MATCH` (2,000-row batches: 35.0 → 27.5 µs
  per row).
- Statements that differ only in literal values share cached validation
  verdicts (literal `CREATE` about 30% faster), and creating many entities in
  one statement no longer tracks their IDs in quadratic time (50,000 IDs:
  seconds → ~8.5 ms).
- Long string parameters (1,024 bytes or more) stay parameter references in
  pipeline statements instead of being written into the text and rescanned per
  row: a 200,000-character statement went from ~315 ms and 2.05 MB to ~170 ms
  and 0.21 MB (#1094).
- A node pattern whose property map holds null (`{id: null}`) matches nothing
  without scanning the label: 500 `OPTIONAL MATCH` lookups over 4,000 nodes,
  ~900 ms → ~3 ms (#1130).
- A typed one-hop match from an anonymous node (`MATCH ()-[r:T {id: $id}]->()`)
  starts from the relationship type index instead of every node (200 lookups,
  0.95 s → 2.3 ms), and a match whose relationship is pinned by `elementId(r)`
  or `id(r)` starts from that relationship's endpoints.
- Traversals load labelled endpoints whose properties are never read by ID and
  labels only, and typed chains filter adjacency by type before reading
  relationship bodies or endpoints (#1110, #1113).
- Label scans read their counts only when a scan gets large: a
  `MATCH` / `CREATE` / `DELETE` benchmark ran ~1.7x faster.
- Under `NORNICDB_PARSER=antlr` a repeated valid statement skips the ANTLR
  parse, about doubling throughput on repeated statements (9K → 18K ops/sec in
  the direct-executor benchmark); the default parser is unchanged (#907, #1028).

### Deprecated

- `nornicdb.knowledgepolicy.info`, `.profiles`, `.policies`, `.resolve`,
  `.deindexStatus` and `nornicdb.decay.info` are deprecated aliases of the
  `kp.*` procedures: same arguments and results, listed by `SHOW PROCEDURES`
  with `isDeprecated` true and `deprecatedBy` naming the replacement (#1064).

### Removed

- `AsyncEngine`, the old write-behind cache, and the routing that sent some
  query shapes past the transaction. The write-behind commit buffer replaces it.
- User statements can no longer call NornicDB's internal `__nornic_*`
  functions, directly or through `apoc.cypher.run*`, `apoc.periodic.*` or
  `apoc.export.*.query`; such a call is an unknown function (#1105).

### Fixed

#### Cypher semantics

- A pattern predicate works wherever Neo4j allows a boolean: `FILTER`,
  `exists(pattern)`, `NOT` / `AND` / `OR`, `CASE WHEN` and a comprehension's
  `WHERE` (it was "only valid as predicates in WHERE"). `WHERE false OR (NOT
  EXISTS {…} AND …)` no longer drops every row (#907).
- Subquery expressions (`EXISTS`, `COUNT`, `COLLECT { }`) are evaluated where
  they stand, with the variables in scope there, so they work inside
  comprehensions, quantifiers, `reduce`, `coalesce` and `CASE`. An aggregation
  inside a subquery body is the body's own (`COLLECT { UNWIND [] AS x RETURN
  count(*) }` is `[0]`), `EXISTS { }` with several clauses or a comma list of
  patterns finds rows (it never did), `COUNT { (a)-[r]->() }` with `r` bound
  counts that relationship, and `COLLECT { … }[0]` subscripts work. All 109
  subquery-scope differential statements match Neo4j 5.26 (#907, #1028, #1055).
- A pattern comprehension accepts `IN` in its `WHERE`
  (`[(c)<-[:COMPANY]-(a) WHERE a.role IN ['owner'] | a.role]`), binds its own
  variables inside a `MATCH` / `WITH` `WHERE`, and is evaluated inside
  comparisons, `CASE`, lists and function arguments (#1109).
- Variables bound by `WITH`, `UNWIND`, `LET` or `CALL` subqueries carry one
  static type for every check, so type errors match Neo4j 5.26 (all 712
  projection-type differences resolved). A `CASE` nested in an expression no
  longer types the whole expression as Boolean (#1055).
- `ORDER BY`, `SKIP` / `OFFSET` and `LIMIT` work as clauses of their own
  (`MATCH (n) ORDER BY n.v LIMIT 2 RETURN n`) instead of silently matching
  nothing, `OFFSET` is a synonym of `SKIP`, and `RETURN k, count(*) AS c ORDER
  BY count(*) DESC` orders by the aggregate however it is spelled (#907, #908).
- Arithmetic inside function arguments, aggregate inputs and path expressions
  binds by precedence and associates left: `10 - 3 - 2` gave 9, `2 ^ 3 ^ 2`
  gave 512. `NOT (NOT a OR b)` is no longer read as `a OR b`, and `XOR` in a
  `MATCH` `WHERE` no longer swallows the comparison before it (#907, #1028).
- `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `atan2` and `log10` use a musl
  port and match Neo4j far more often (all of 4,000 random inputs for the
  inverse functions, about 96% for sin/cos/tan; Go's versions differed for
  6–40% of inputs) (#907).
- Function argument types follow Neo4j: a wrong-typed argument known only at
  run time (`toUpper(n.i)`) is a TypeError, not a SyntaxError or `'5'`, and a
  `$parameter` or literal argument of known type is checked at compile time.
  `tail()`, `range()`, `isEmpty()`, `abs()`, `sign()`, `head()`, `last()` and
  `reverse()` handle wrong types as Neo4j does (#907, #1028).
- An unknown function fails in every clause (`WHERE`, `WITH`, `UNWIND`,
  `ORDER BY`, `CALL` subqueries, write clauses and `SHOW` command tails)
  instead of evaluating to null or text. A dotted name is known only as a
  built-in or a loaded plugin's function, without spaces around its dots
  (#1166).
- All `date.*` / `datetime.*` accessors (including `date.hour`,
  `datetime.week`, `quarter`, `dayOfWeek`, `dayOfYear`, `ordinalDay`,
  `weekYear`) are known in every clause and agree across evaluators;
  `date.year('0001-01-01')` returns 1 instead of null (#1105).
- Temporal values: `datetime({epochSeconds: …})` / `epochMillis` build the
  instant (was "year must be specified"); `UTC+01:00` / `GMT-05:30` zones are
  read; signed ISO durations (`-P1D`) and years past 9999 (`+12021-01-01`) are
  read and written as Neo4j does (#907).
- `format(template, values…)`, NornicDB's printf form, fails on a template that
  doesn't fit its values instead of returning Go's `%!…` markers (#907).
- At run time a string joins a number, boolean, point, temporal value, duration
  or `VECTOR` as its text (`'a' + m.b` is `'atrue'`) (#907).
- `SET` writes the value `RETURN` would project (`SET n.p = [1 > 2]` stored
  `true`, `SET n.p = n.l[0] + 1` stored null), and counts properties set to null
  the way Neo4j does, for embedded and Bolt sessions alike (#907).
- Rows that bind the same entity see and write one entity: `UNWIND [1, 2] AS k
  MERGE (m {k: 1}) ON MATCH SET m.m = k RETURN m.m` returns 2 on both rows, and
  a later row's `SET` no longer overwrites an earlier row's write with stale
  data (#907).
- `CASE` reads variables, map keys, properties and labels named after keywords
  as names, as Neo4j does: `end`, `case`, `when`, `then`, `else`, `and`, `or`,
  `xor`, `as`, `is` and clause keywords (`CASE match WHEN 1 THEN match ELSE 0
  END`, `ELSE end.id END`). A `CASE` inside `reduce`, a list predicate or a
  comprehension sees that scope's variables, an operator inside a `CASE` no
  longer splits the outer expression, and a type parameter's `>`
  (`x IS :: LIST<INTEGER> THEN`) is not read as an operator
  (#907, #1136, #1144, #1145, #1162).
- A variable whose name ends in a keyword is no longer read as the keyword
  (`... AS reason MATCH` is not `ON MATCH`).
- A `WHERE` inside a list comprehension or list predicate belongs to it, list
  literals split only at top-level commas (`[f(a, b)]`), and a comparison inside
  a list or map literal stays inside it (#907).
- Pattern property maps may read the same pattern's variables
  (`MATCH (a)-->(b {foo: a.foo})`, and `MERGE (a:W {foo: 1})-[:T]->(b:W {foo:
  a.foo})`, which stored the text `'a.foo'`). A `MERGE` of a relationship
  pattern with unbound endpoints matches every existing path or creates the
  whole pattern, as Neo4j 5.26 does (#907, #1028).
- A variable named twice in one chain binds one node:
  `MATCH (a)-[:R]->(b)-[:S]->(b)` matched any `S` relationship out of `b` (#908).
- `MATCH (:A)-[r:T]->(:B) RETURN count(r)` counted every `T` relationship from
  `A` nodes whatever the end label. Counts answered from store counters apply
  Neo4j's rules and, inside an explicit transaction, include its own writes
  (#1076).
- `UNWIND n.p + n.q AS x` (or a slice or backticked property) unwound nothing;
  any expression starting with a property is evaluated (#1127).
- A void procedure called first (`CALL tx.setMetaData({...}) MATCH … SET …`,
  `CALL db.awaitIndexes() RETURN 1`) keeps its row, so the clauses after it run.
- A qualified function call works beside a variable with its first name
  (`WITH 'x' AS text RETURN text.locate(text, 'x')`), and an aggregate can be a
  namespaced function's argument (`apoc.coll.sort(collect(x))`).
- `MATCH p = (:L {k: 1})` (a single-node path without a node variable) can be
  planned, `WITH x.node AS m MATCH (m)` is accepted, and `size(kinds)` in an
  inline pattern `WHERE` is no longer read as a node pattern (#907).
- Backtick-quoted relationship types work in `CREATE`, `MERGE` and `MATCH`
  (CREATE rejected them, MERGE stored the backticks, MATCH searched for the
  quoted text) (#907).
- `CREATE (n $props) RETURN n` binds `n`, `CREATE ()-[r:R $props]->()` takes
  the map, and a non-map parameter there is Neo4j's SyntaxError (#907).
- Whitespace inside a relationship arrow is ignored: `(b) <-[r]-(a)` matched
  both directions and `(a) - [r] -> (b)` couldn't be planned (#907).
- `AS` glued to a bracket, quote or backtick (`RETURN [1, 2][0]AS w`) is the
  alias keyword, and quoted column names keep their spaces (#907).
- Names follow Neo4j's Unicode rules (`a€` is a name, `€a` is not), and
  relationship arrows accept Neo4j's Unicode dashes and heads
  (`(a)—[r]—>(b)`) (#907, #908).
- Statements Neo4j rejects at compile time are SyntaxErrors instead of running
  or failing per row: `RETURN n.`, `RETURN a $b`, `'it''s'`, an arrow head that
  ends no relationship, extra words after a `DELETE` target or `DROP` name, and
  mixing `:A:B` with label expressions in one `MATCH` clause (#907, #908, #1028).
- `n.v <-1` is `n.v < -1`, not an incoming arrow; `{a:0.01}` no longer fails as
  an invalid numeric literal; `count('a)b')` and `CALL () { RETURN '}' AS y }`
  read the quoted text as text (#907).
- Under `NORNICDB_PARSER=antlr`: parameter names starting with a digit
  (`$0hello`), `CREATE VECTOR INDEX … ON n.e` without parentheses,
  `IS :: LIST<STRING NOT NULL>` and `VECTOR(n)` types now parse (#907).
- `EXPLAIN` / `PROFILE USE <graph>` resolve the graph as the statement does,
  and a failing statement fails its `PROFILE` (#907).
- An OPTIONAL MATCH reusing a variable that an earlier OPTIONAL MATCH bound to
  null enumerated its pattern as if the variable were unbound: a full node scan
  per null row (seconds per row on a server holding other databases). Such a
  pattern cannot match, so the row is null-extended without reading storage.
- `MATCH … WHERE … MATCH … OPTIONAL MATCH … RETURN` returned no rows. The
  pipeline's separate optional-match plan sliced the statement text, so the
  second MATCH became part of the first clause's WHERE. That side path is
  removed: such statements run through the main pipeline (MATCH clauses applied
  one by one, OPTIONAL MATCH applied in one batched left-outer join).
- A temporal type name followed by "(" was read as a function call by the
  static arity check: a `REQUIRE { }` contract with `n.at IS :: ZONED DATETIME`
  (or DATE, LOCAL DATETIME) before a `( … ) IS TEMPORAL NO OVERLAP` entry failed
  with "Too many parameters for function 'DATETIME'". Names after `::`, `TYPED`,
  `ZONED` or `LOCAL` are types, not calls.
- Procedure permission checks consider every `CALL` in a statement.

#### Functions and procedures

- `apoc.coll.subtract`, `.contains` and `.flatten` read their arguments
  correctly (they returned nothing), `apoc.coll.sort` sorts strings in Cypher's
  order, `apoc.coll.flatten(list, recursive)` flattens one level unless
  `recursive` is true, and `apoc.map.clean` removes only values of the same kind
  (`2` is not `2.0`) (#907, #1164).
- `apoc.algo.pageRank` ranks only the given nodes over the relationships
  between them, returning rows in the given order (#1164).
- `apoc.convert.toJson` writes `<`, `>`, `&`, U+2028 and U+2029 as themselves,
  matching APOC byte for byte; `apoc.convert.fromJsonMap` / `fromJsonList` keep
  integers, fractions, nesting and large numbers (#907).
- `apoc.xml.escape` / `unescape` give the same result for the same input and no
  longer double-escape `&` in `&lt;` (#1163).
- Link prediction orders equal scores by target node ID, so results are stable
  between runs, and the `ensemble` algorithm with `topK: 0` returns every
  prediction instead of none.

#### Constraints and schema

- `DROP DATABASE` now removes the database's schema (constraints, contracts,
  indexes) along with its data. Previously the schema survived the drop, so a
  database recreated under the same name came back with every constraint of the
  dropped one, including after a restart.
- `DROP CONSTRAINT <contract>` now drops a constraint contract together with the
  primitives compiled from it. Previously it reported that the constraint did not
  exist while `SHOW CONSTRAINT CONTRACTS` still listed it, so contracts could not
  be removed.
- Contract creation now rejects boolean entries the engine cannot evaluate (for
  example `n.x IS NULL OR n.x IN [...]`). Previously such a contract was created
  on an empty label and then rejected every later write to that label.
- Contract property predicates (`x.p IN [...]`, `x.p > v`) are satisfied when the
  property is absent, matching primitive domain/type constraints and SQL `CHECK`
  semantics. Previously `IN` rejected a missing property, and comparisons against a
  missing property compared the string `"<nil>"`.
- Node `TEMPORAL NO OVERLAP` constraints accept a composite grouping key, like
  relationship temporal constraints: every property before the trailing
  `(valid_from, valid_to)` pair forms the key
  (`REQUIRE (n.k1, n.k2, n.valid_from, n.valid_to) IS TEMPORAL NO OVERLAP`), as a
  primitive and inside `REQUIRE { ... }` contracts. Previously node constraints
  failed with "TEMPORAL constraint requires 3 properties".
- Creating a constraint no longer reads every database on the server. Relationship
  constraints (`UNIQUE`, `IS NOT NULL`, `KEY`, `TEMPORAL`, `DOMAIN`, type,
  `MAX COUNT`, `ALLOWED`/`DISALLOWED`) and relationship contracts now stream only the
  constrained relationship type of their own database, one edge at a time, and the
  `UNIQUE` value cache rebuild streams only the constrained labels and properties.
  Previously creation loaded every edge (or node) of every database into memory, so
  DDL on an empty database took hundreds of milliseconds to seconds on a server
  holding large databases (benchmark with 100k edges in another database: 55 ms →
  0.13 ms per relationship constraint; 22.6 ms → 2 ms per `UNIQUE` refresh). Engines
  expose the new optional `storage.EdgeTypeStreamer` interface and
  `storage.StreamEdgesByType` helper.
- A `UNIQUE` entry in a `REQUIRE { ... }` contract builds its unique-value
  lookup when the contract is created. Before, every write to the label scanned
  all of its nodes until the next restart, which made bulk loads quadratic (a
  100k-node load never finished) (#1114, #1120).
- Uniqueness, temporal and cardinality checks look at the transaction's final
  state: deleting a relationship or changing a node's key and then creating
  another with the same value in one transaction no longer fails with "already
  exists" (#907).
- Temporal history index keys were hashed with a key generated per process, so
  index entries written before a clean restart could not be found after it.
  Keys now hash the same in every process, and a store written by an earlier
  version rebuilds its temporal index once at startup.

#### Storage, durability and transactions

- `TERMINATE TRANSACTIONS` and client disconnects stop an auto-commit
  statement's constraint validation at commit. Before, such statements could
  keep running for minutes; a cancelled commit writes nothing (#1115).
- A node or relationship created with a fixed ID (such as a `MERGE`d
  relationship) in a rolled-back transaction, then created again and committed,
  lost its ID-dictionary entry at the next restart and was no longer traversed
  or found by label. Use `nornicdb-admin database check-ids --repair` for stores
  affected before this fix (#907).
- `/admin/restore` takes the store offline while it swaps data. Under load,
  restores could crash the process ("concurrent map read and map write") or
  show readers a half-restored store. Reads and transactions that start during a
  restore fail with a retryable `DatabaseUnavailable`; the restore waits up to
  30 s for open ones and changes nothing if they don't finish (#1020).
- A read could put an outdated copy of a node or relationship into the cache
  while a write was updating it, so later reads returned the old version until
  the entity was written again (#1024).
- Auto-compaction ignored `NORNICDB_WAL_RETENTION_MAX_AGE`,
  `NORNICDB_WAL_RETENTION_MAX_SEGMENTS` and
  `NORNICDB_WAL_LEDGER_RETENTION_DEFAULTS` and deleted every WAL segment, so
  `db.txlog.entries()` came back empty seconds after a write. Segments are kept
  for the configured retention.
- Concurrent updates could crash the process with a Badger assertion when two
  cleanup timestamps were published out of order.
- A statement that rewrites a node twice (`REMOVE n:Embedded, n.text SET …`)
  no longer stores back the managed embeddings it just invalidated, so the node
  leaves vector search, also after a restart (#907).
- Search indexes stopped receiving storage events once the server's GraphQL
  handler subscribed to them; storage events reach every subscriber (#1086).
- A cached query plan no longer skips validation of `SKIP` / `LIMIT`
  expressions whose values are invalid.

#### Search and embeddings

- Vector and hybrid search could break for the life of the server when nodes
  with numeric list properties (e.g. `page_starts = [0, 30]`) were indexed before
  the first embedding: the index took their length as its dimension and rejected
  every real embedding. The index keeps the configured dimension, and
  `db.rretrieve({..., failClosed: true})` returns a failed search as an error
  instead of no rows.
- A node embedded during a bulk write could lose its vector from the search
  index for good, later chunks of a multi-chunk node never reached a live HNSW
  graph, and a large transaction's cache update could hide an embedding stored
  meanwhile (#1116).
- A node embedded while the HNSW index was first being built was found by
  keyword only until a rebuild; it now reaches the index.
- Vector search with `types` or property filters stopped at the HNSW candidate
  limit, so it returned fewer results when nearer vectors were rejected.
- A vector query during indexing could crash the process with a concurrent map
  read and write (#1117).
- A search whose matches came from one ranking returned at most 40 results
  whatever the limit (default `minRRFScore` 0.01, RRF k 60), with no reason. A
  page that the threshold leaves short reports `fallback_reason: min_rrf_score`;
  `minRRFScore: 0` keeps deeper results (#1092).
- An embedding provider answering with an empty, missing or wrong-dimension
  vector is a failed embedding: it is reported (`query_embedding_failed`), never
  cached, and not searched as if valid (#907).
- `group_by` in ranked continuation mode (or with no mode) is an error instead
  of being silently ignored; use `ranked_then_id` for grouped results.

#### Protocols and configuration

- Bolt sent lists and maps of 65,536 or more entries with the wrong size, and
  returned stored `LIST<BOOLEAN>` properties as null.
- Bolt's documented `server.bolt_*` YAML settings (TLS, timeouts, WebSocket) were
  never read; they take effect (#1018).
- The HTTP API writes floats in Neo4j's text form (`1.0E20`, not `1e+20`)
  (#907).
- British and other non-US English locales (`en-GB`, `en-AU`) no longer select
  the `en-XA` pseudo-locale, which showed messages as `[!! … !!]` (#907).

## [1.4.1]

### Added

- Add the shared Cypher 5 / 25 grammar foundation: `LET`, `FILTER`, and
  `FOR` reading clauses execute in the existing pipeline with an optional
  `CYPHER 5` / `CYPHER 25` header. The SRD parser accepts the new clauses
  without a header; the ANTLR parser requires `CYPHER 25` for them and
  parses the header itself. `LET`/`FOR` redeclaration, aggregates and
  non-boolean predicates in `FILTER`, and conflicting `CYPHER` versions are
  rejected as in Neo4j. This is the foundation slice of the Cypher 25
  conformance plan, not full 2026.09 conformance.

- Pin MCP tools to a database through the URL path: `/mcp/{database}`,
  `/mcp/{database}/initialize`, `/mcp/{database}/tools/list` and
  `/mcp/{database}/tools/call` target `{database}` for every tool call. The
  pinned database is injected as the tool's `database` argument, so a
  `database` value in the payload cannot override it. Without a pin, the
  payload database, request context, and finally the configured default
  database apply, and MCP now defaults to the configured default database
  instead of the namespace of the single DB instance.

### Changed

- Fold the standalone `task` MCP tool into `tasks`: management arguments
  (`id`, `title`, `status`, `priority`, `depends_on`, `assign`, `complete`,
  `delete`) create, update, complete or delete a task, while filter arguments
  list tasks with stats. Task mutations require write access to the request
  database; listing remains read-only.

- Harden Cypher regression controls for string SUM rejection and invalid query
  syntax across both parsers without depending on parser-specific messages.

- Reduce transaction label-scan cache overhead: stop populating the bounded
  label cache once full, and reuse validated prefix sizes and sidecar checks
  when indexing cached nodes. Preserve snapshot reads and embedding hydration
  (#911).

- Reuse candidate binding contexts across MATCH product legs only on cache
  misses, avoid empty-seed context wrappers, and remove a captured per-scan
  label predicate. The WITH LIMIT benchmark now verifies successful execution
  and exact relationship create/delete counts (#911).

- Preserve FINISH-terminated MATCH reads through shared pipeline admission
  and reject unquoted FINISH identifiers consistently in both parsers.

- Decline independent MATCH hash joins when inline properties depend on
  variables bound by other parts of the same MATCH. The shared sequential
  product resolves those bindings before applying WHERE, while independent
  parameter and external-row lookups retain hash joins (#907).

- Finish #908 execution ownership: graph reads and mutations use terminal
  shared pipeline dispatch; retire independent MATCH, CREATE, mutation,
  OPTIONAL MATCH, FOREACH, CALL composition and aggregation interpreters.
  Keep bulk CREATE publication and indexed candidate prefetch in shared
  operators, consume borrowed rows without redundant copies, propagate
  traversal read failures, and preserve correlated stale-index recovery.
  Reject scalar SET targets before writes while keeping null targets as
  no-ops. ANTLR now accepts ORDER BY, SKIP and LIMIT after SHOW YIELD.

- Restore one-pass reads for large, high-coverage label scans, preserving
  label-index order, projections, early stopping and transaction snapshots.
  Bound the buffered tail to 1,024 candidates and use streaming point reads
  for larger tails. Unreadable records now fail scans and explicit transaction
  constraint validation instead of being silently skipped (#930).

### Fixed

- Make `^` and `power()` return Neo4j's correctly rounded result instead of
  `math.Pow`'s value, which is 1 ulp away for inputs such as `3 ^ 2.5`.
  The exponential, logarithmic, power and hyperbolic functions now run on a
  musl-derived libm (`pkg/math/libm`, Arm optimized-routines under MIT) that
  matches Java's `Math.pow`/`exp`/`log` (#981).
- Resolve the 17 reopened #908 write, WHERE and MATCH reproductions: reject
  null MERGE keys and malformed CREATE patterns, preserve ON-action/SET order
  and nullable counts, share predicate precedence and complete seed constraints,
  respect constrained OPTIONAL MATCH and zero-length paths, and enforce comma
  relationship uniqueness and anonymous multiplicity. Hash joins now use shared
  Cypher value keys so integer and floating-point equivalents match.
- Plan STARTS WITH, ENDS WITH and CONTAINS in the shared row predicate owner,
  and reuse a predicate plan for streamed counts instead of reparsing each node.

- Fail storage scans, batch reads and constraint checks on record read or
  decode errors. Only missing records (stale index entries) are skipped, so
  corruption no longer silently reduces query results or bypasses constraints
  (#930).

## [v1.4.0]

### Added

- Clear deleted entries out of the scanned ranges after a mass delete. Badger
  keeps a delete marker for every deleted node and relationship until a
  compaction it never runs on a small or idle database, and every scan steps
  over them: a 40,000-node property lookup went from 13 ms to 55 ms after
  140,000 nodes were deleted and stayed there. After 50,000 deletes, once
  deletes have stopped for 30 seconds, the engine has Badger compact them
  away (0.6 s; commits wait meanwhile), and the lookup takes 8 ms. Dropping a
  key prefix, which this and `DROP DATABASE` use, now makes commits wait
  instead of failing them with Badger's blocked-writes error (#911).
- Log classified Cypher syntax rejections at INFO with a bounded redacted
  statement shape, allowlisted statement class and stable grouping hash.
  JSON logs can be grouped into an optimization backlog without retaining
  rejected queries in memory.

### Changed

- Delete the legacy procedure dispatch switch entirely: every built-in
  procedure is now served by the registry, and unrecognized names are
  rejected at the converged router's terminal chokepoint. The five db.stats
  procedures are registered with their canonical Neo4j 5.26 signatures
  (required section argument, optional config map, canonical output columns)
  and dbms.clientConfig returns the canonical eight-column shape (#908).

- Retire the remaining sixty registry-owned text-dispatch branches: every
  procedure the built-in registry already owns (APOC algo/path/load/export,
  GDS, db.*, vector/fulltext indexes, RAG, txlog, temporal, nornicdb.*) is now
  served exclusively by the registry-first path. The legacy switch keeps only
  the twelve procedures the registry does not yet own (dbms.*, db.stats.*).
  The empty-registry fallback test pins ProcedureNotFound for all retired
  routes (#908).

- Retire the twenty APOC text-dispatch branches (algo, path, load/export,
  import) whose procedures are already owned by the built-in registry; the
  registry-first path now serves them exclusively, and the empty-registry
  fallback test pins ProcedureNotFound instead of legacy success (#908).

- Fold the last computed-row WHERE text splitter into the shared row predicate
  evaluator, so post-WITH WHERE positions evaluate with the same precedence,
  null and unrecognized-text semantics as every other WHERE owner (#908).

- Share one projected-read tail across the Async, WAL and composite engines: a
  projection-capable reader serves the read, any other engine gets a projected
  copy of its full read, and errors propagate verbatim (#521).

- Converge `apoc.neighbors.tohop` and `apoc.neighbors.byhop` on typed node
  arguments and one caller-context traversal. Preserve staged writes, support
  directed relationship alternatives and documented defaults, and match APOC
  empty-filter, hop-bucket and self-loop behavior. Remove their text fallback
  routes and obsolete argument parser. Standalone registered procedure calls
  now resolve typed parameters before formatting text for remaining adapters (#908).

- Make MATCH/procedure dispatch terminal through the shared pipeline and retire
  its private executor. Validate empty-input procedure metadata and arity,
  preserve per-row DBMS execution, and require WITH between updates and CALL
  before executing writes (#908).

- Use canonical typed invocation for procedure clauses instead of serializing
  row arguments or calling write handlers separately. Preserve node/relationship
  identity, nested values, parameters and terminal expression errors. Registered
  vector searches consume resolved inputs through shared search cores (#908).

- Route CALL-subquery compositions directly through the shared pipeline, with
  per-clause procedure/subquery classification and a shared UNION branch merger.
  Preserve correlated rows, typed distinct values, branch write statistics and
  terminal expression errors. Reject undeclared imports even on empty input and
  retire the private MATCH/CALL-subquery executor (#908).

- Make top-level UNWIND, WITH and FOREACH dispatch terminal in the shared
  pipeline. Retire their private entry owners and the duplicate UNWIND CALL
  transaction-batch runner; preserve the shared CALL operator's batch semantics.
  Selected UNWIND rewrite operators stay inside the caller's pipeline context
  and return execution errors instead of retrying. The pipeline now reports its
  own recorded expression failures, without relying on public Execute (#908).

- Retire test-only MERGE-chain projection wrappers and bespoke clause scanners.
  Move their assertions to the shared WITH planner and clause splitter, retaining
  exact node/relationship/scalar scopes, ON-action boundaries, quoted values and
  repeated WITH horizons. Require typed errors for empty projections, unknown
  variables and invalid arithmetic instead of permissive private behavior (#908).

- Route standalone and MERGE-first statements terminally through the shared
  clause pipeline. Retire private standalone, chain, multi-MERGE and segment
  executors. No-op MERGE matches no longer reindex nodes or queue embeddings;
  creation and SET mutations still notify. Preserve unbound relationship
  endpoint creation and idempotent replay in every direction, and reject
  malformed node patterns instead of clearing them into a fallback (#908).

- Route MATCH/MERGE compositions exclusively through the shared clause pipeline.
  Remove private compound MATCH/MERGE and MATCH/UNWIND/MERGE handlers and their
  orphan repeated-MATCH and window helpers. Preserve ON CREATE/ON MATCH actions,
  matched relationship bindings, row multiplicity, WITH windows and typed
  failures through public execution with exact persisted-effect checks (#908).

- Route MATCH/CREATE compositions exclusively through the shared clause pipeline
  and remove private MATCH/CREATE handlers and their orphan predicate helpers.
  Share inherited/explicit parameter preparation across public, internal and
  Fabric routes. Bound relationship predicates read the active transaction and
  propagate storage failures before further writes; WITH predicates distinguish
  relationship patterns from arithmetic. Preserve structured SET-label syntax
  errors and accept YIELD as an ANTLR symbolic name (#908, #894).

- Use shared lexical scanners across CALL, CREATE, schema and hint parsing.
  Route MATCH/CREATE/DELETE through real pipeline writes, preserve matched-row
  counts and write errors, and bound row-local WITH windows and MATCH seeds.
  Reuse immutable syntax and bounded CREATE bindings; avoid physical writes
  for cancelled unconstrained transient relationships while preserving logical
  effects, snapshot isolation, retained-edge order and recreated-ID visibility
  (#908). Historical hot-path throughput acceptance remains open.

- Route CREATE compositions and CREATE SET through the shared clause pipeline.
  Retire private multi-CREATE, CREATE/WITH/DELETE and CREATE SET dispatchers;
  preserve WITH filters, DELETE constraints, result aliases and typed errors.
  Plan adjacent CREATE clauses atomically, preserve async optimistic metadata,
  and evaluate flat CREATE/SET parameters without reconstructing query text (#908).

- Adapt eligible large Cartesian COUNT and integer SUM aggregation to workload
  size, expression complexity and available GOMAXPROCS. Dynamically claim chunks
  with worker-local accumulators and deterministic representative/group merging;
  preserve serial semantics for small, floating, DISTINCT and unsupported shapes.
  Reuse shared RETURN modifiers and avoid materializing every combination (#713).

- Borrow invocation-local native scopes for non-aggregate multi-MATCH RETURN and
  reuse cached projection admission/columns instead of allocating a scope per row.
  Shared consumers retain owned rows when ordering or wildcard projection needs
  them; preserve relationship values, typed errors and pagination (#713).

- Share MATCH/WITH/UNWIND projection, aggregation, ordering and pagination with
  the existing WITH/RETURN planners. Stream invocation-owned scopes instead of
  buffering expanded rows; preserve typed errors, scalar/list/null UNWIND,
  grouped SUM and borrowed-row ownership. Correct MATCH WHERE extraction and
  reuse folded keyword scanning without normalized statement copies. Avoid
  unused node contexts and aggregate ordering scopes; keep single string group
  keys separate from typed keys without regressing numeric grouping (#713, #728).

- Project multi-MATCH aggregates directly through shared RETURN, preserving
  exact integer SUM values above 2^53, floating SUM, grouped windows, and typed
  modifier errors. Remove redundant traversal-row conversion and lossy float
  coercion; retain integer SUM assertions alongside floating AVG controls (#713).

- Route cartesian aggregates through shared RETURN so ORDER BY, expression and
  parameter windows, LIMIT zero, and typed errors apply to aggregate results.
  Borrowed scopes preserve grouping and empty COUNT semantics while removing
  per-combination row maps. Add bitset aggregate-prefix admission and shared
  ASCII folding without allocating normalized copies of expressions (#713).

- Delegate non-aggregate cartesian RETURN, DISTINCT, ordering and expression
  pagination to the shared projector. Stream simple projections through an
  invocation-local borrowed scope; retain owned rows for window/order/wildcard
  modifiers. Preserve the supplied result buffer and stats, propagate typed
  projection/window failures, and avoid context copies for local values (#713).

- Reuse immutable OpenTelemetry span-start options without disabling tracing.
  Cache-disabled public Execute measures 35 -> 32 allocations/op and saves
  48 B/op; enabled span attributes, kinds, and concurrent parent contexts remain
  intact. Matched long-run latency is within noise (#754).

- Archive superseded versions only for other readers or retention. A write
  statement's own transaction counted as a snapshot reader, so every update
  and delete saved a copy of the old version that nobody could read. A
  transaction now stops counting once its conflicts are validated, and all
  archiving happens at commit. Updating and then deleting 40,000 nodes takes
  about 20% less time. While retention keeps history, an update archives the
  old version as an undo record (its metadata plus the properties that
  differ from the next version) instead of a complete copy; reads rebuild it
  from the next version. History for one-property updates takes about a
  quarter of the space (#911).

- Prepare shared cartesian WHERE membership indexes once per filter invocation
  instead of once per candidate combination, preserving parameter-list freshness
  between invocations and avoiding repeated content validation (#728).

- Route cartesian node-context WHERE predicates through shared typed admission
  instead of manual boolean negation and the private binding compiler. Preserve
  null truth and arithmetic failures under NOT, and admit ordinary `count`,
  `collect`, and `exists` property names as compiled scalar operands (#728).

- Read only the properties a statement uses when it scans a label. A `MATCH`
  on a label decoded every node in full, embeddings included, even when the
  rest of the statement read one or two properties. When every later clause
  only reads and the node is used only as `n.property`, the scan now reads
  just those; returning or passing on the whole node, `RETURN *`, a later
  pattern, any write or a temporal viewport keeps the full read. Grouped
  counts, sorts and filters over 40,000 nodes take 6–30% less time (#911).
  A keyword-named variable followed by a property access (`where.id`) is
  now seen as a reference by the statement checks.
- Reuse a node a transaction's label scan just read when the same statement
  writes it: `MATCH (n:L) SET …` and `DETACH DELETE` read every node again
  before writing it. Nodes with worker-sidecar embeddings, or read with decay
  filtering on, are still read again. A bulk `SET` and `DETACH DELETE` of
  40,000 nodes take about a fifth less time (#911).
- Check that a relationship's anonymous end node exists without reading it.
  `MATCH (p:Person)-[:KNOWS]->() RETURN p.id, count(*)` read every end node
  in full; storage now checks that its record key exists, or that it is
  staged, and inside an explicit transaction it uses the transaction's own
  writes and the node's version header at its snapshot. Decay filtering, a
  temporal viewport, labels or properties on the end node, or a path
  variable keep the read. That degree query over 40,000 nodes takes about a
  third less time, in and out of a transaction (#911).
- List relationships from their adjacency entries inside an explicit
  transaction too. The transaction reads each one's header from the entry when
  the relationship's version header in its snapshot is live and not newer
  than the transaction's read version, and its record otherwise; its own
  writes and deletes merge as before. The degree query over 40,000 nodes in
  a transaction takes about a quarter less time (#911).
- Store a copy of each relationship record's compact header (type, endpoints,
  timestamps, confidence, flags) in its adjacency entries, so a traversal over
  anonymous relationships (`MATCH (p)-[:KNOWS]->() …`) no longer reads every
  relationship record. Every write of the record rewrites the copy. Entries
  written by earlier versions keep working through the record; decay
  filtering keeps the full read (#911).

- Preserve tabs, newlines and carriage returns inside quoted WHERE literals and
  identifiers when normalizing clause whitespace. Binding admission shares the
  pipeline normalizer and the central quoted-text scanner (#728).

- Compile arithmetic and `size()` predicate operands through shared typed
  evaluation. Binding filters and complete WITH plans read native scopes without
  per-row parameter copies; membership indexes validate list contents once per
  invocation and preserve concurrent prepared views (#728).
- Compare seven fixed-count benchmark workloads under the Nornic parser in CI, gating
  allocation medians while reporting timing separately. Preserve raw samples
  and separate CPU profiles, resolve baseline commit hashes before checkout,
  and warm/stop the Badger cache-hit benchmark outside measurement. Include
  cache-disabled public Execute with an identical fixture on both revisions;
  exclude ANTLR from allocation checks, not parser correctness checks (#754).

- Seek a single-property uniqueness or node key constraint's own index for
  equality and IN predicates, as an index created with CREATE INDEX is used,
  inside explicit transactions too. A 17,000-node lookup inside a transaction
  drops from about 72 ms to under 0.4 ms (#875).

- Reuse immutable comparison/null evaluation handlers in compiled binding and
  row predicates, preserving unknown under negation. Skip clock scanning for
  complete cached plans and use allocation-free folded byte-prefix clock
  detection instead of per-call lowercasing (#728).

- Unify binding and WITH predicates through shared typed row evaluation, with
  invocation-local scratch and native relationship scopes. Reuse shared quote
  scanning and allocation-free operator bitsets/prefix gates; preserve null
  truth, typed errors, rollback and compiled filtering contracts (#728).

- Compare a label-less property match's string with the stored bytes during the
  node scan, skipping a non-matching node without decoding its properties, and
  reuse one property decoder per scan. A 20,000-node scan takes about half as
  long and allocates per match instead of per node (#857).

- Delegate post-SET UNWIND projection to shared UNWIND and RETURN execution,
  preserving mutation statistics, typed failures, grouping and windows (#713).
- Make projected-entity plan source links usable in the strict documentation
  build without changing the proposed design.

- Retire the traversal projection graph-evaluator fallback. Use the shared typed
  failure boundary for unresolved expressions, preserving null entity bindings
  and transactional rollback instead of projecting raw query text (#713).

- Compile CALL-tail columns from shared RETURN metadata and delegate RETURN
  splitting to the shared quote-aware comma scanner, preserving backtick names,
  escaped strings, DISTINCT columns and cached-plan immutability (#713).

- Use shared typed pagination and canonical projection columns in the simple
  MATCH/LIMIT fast path. Evaluate complete arithmetic/parameter limits without
  truncating tokens, preserving quoted aliases and streaming contracts (#713).

- Execute compiled batch WITH through the shared row projector, so all items
  read the incoming scope before aliases are published. Preserve shared scope
  pruning and propagate typed projection errors for transaction rollback (#713).

- Compile UNWIND-batch WITH assignments from shared projection metadata and
  canonical aliases. Reject aggregate, DISTINCT and modifier plans before batch
  writes so grouping and windows stay on the shared pipeline (#713).

- Compile count-only batch RETURN from shared projection metadata and canonical
  column names. Decline modifiers and unsupported projections before writes,
  retaining pagination and DISTINCT on the shared pipeline (#713).

- Make the MERGE-first annotation regression template valid Cypher by carrying
  node and row scope through WITH before its post-SET MATCH, retaining batch
  and indexed-lookup assertions under both parsers (#754).

- Compile relationship-batch RETURN fields and columns from the shared projection
  plan, preserving quoted, escaped and inferred names without admitting unsupported
  DISTINCT, aggregation or pagination into the compiled batch path (#713).

- Use Neo4j-valid quoted vector option keys in the async schema regression,
  keeping its complete admission and metadata checks valid in both parsers (#754).

- Plan async CREATE RETURN as one shared projection, preserving typed parameters,
  original column names, DISTINCT and pagination. Validate projection before
  publishing the batch so evaluation errors cannot leave created nodes (#713).

- Retire unused traversal aggregate parsing, finalization, SUM and deviation
  implementations. Preserve their regression assertions on the shared
  aggregate parser and collector, including typed localization identity (#713).

- Route plain multi-MATCH RETURN through shared projection planning, including
  parameterized/arithmetic pagination, DISTINCT, hidden sort keys and typed
  projection errors. Remove the superseded reducer and pagination tail (#713).

- Keep bound parameter-map values out of MATCH WHERE expression text. Preserve
  typed indexed lookups and full-row filtering for dynamic-key quantifiers,
  preventing source-body strings from being interpreted as arithmetic (#728).

- Share traversal aggregate RETURN planning and multi-MATCH aggregate bindings,
  preserving parameters, named paths and relationship lists. Use shared
  percentile collectors and retain exact integer SUM values above 2^53 (#713).

- Serialize compound schema admission, mutation, counters and transaction
  staging across executors sharing a schema manager. Concurrent ordinary,
  procedure-backed and constraint creators cannot publish conflicting names;
  guarded creation remains a no-op. Keep vector registration inside the
  successful mutation boundary and explicit commit actions deferred (#531).

- Share DDL index admission with all four procedure-backed vector/fulltext
  creators against their actual transaction schema view. Reject equivalent
  definitions and cross-kind/constraint name collisions before persistence
  or vector-space registration; retain legacy node-vector ProcedureCallFailed
  wrapping and native creator outputs (#531).

- Store multi-property node indexes as durable ordered RANGE definitions rather
  than colliding with an existing first-property index. Decode fulltext node
  label unions with the shared quote-aware target parser, preserving quoted
  literal pipes, and return the database-error class for missing index/constraint
  drops. Cover native profile/policy DDL, invalid options, zero phantom nodes,
  commit and rollback through public HTTP and Bolt routes in both parsers (#531).

- Reserve constraint names under the storage lock for LOOKUP index creation,
  with reference-compatible `ConstraintWithNameAlreadyExists` and guarded
  no-op behavior. Preserve LOOKUP-specific `IndexAlreadyExists` precedence
  and reject without persistence or inventory changes (#531).

- Admit expression type predicates in the strict ANTLR grammar, including
  `IS TYPED`, `IS NOT ::`, shorthand `::`, multiword types, nullable types,
  unions and nested list/array forms. Both parser modes share reference-value
  and invalid-type regressions (#838).

- Reserve shared index/constraint names before schema mutation, including native
  constraints without backing indexes. Report constraint-owned index conflicts
  with constraint schema classes. An index-side `IF NOT EXISTS` is a no-op;
  a constraint reusing an index name still fails, including guarded creation
  (#531).

- Reject unguarded duplicate ordinary/range, vector, fulltext, TEXT and POINT
  index DDL with schema diagnostic classes for equivalent definitions or
  conflicting names. Honor
  `IF NOT EXISTS` without changing stored definitions or registering another
  vector space; compare entity scope, kind, targets and ordered properties (#531).

- Converge decay bundle CREATE/ALTER option decoding: canonical case-insensitive
  keys, typed numeric zero/one, boolean forms, scope updates, and atomic rejection
  of wrong-typed values. Share validated immutable decay option application with
  the storage lifecycle (#531).

- Route compatibility vector/fulltext schema procedures through the same
  isolated transaction mutation contract as DDL. Keep vector runtime changes
  commit-local, preserve relationship fulltext scope, and expose staged native
  definitions through knowledge-policy info/profile/policy procedures. Legacy
  vector creation retains the reference ProcedureCallFailed invocation class
  when called after a data write (#530, #531).

- Stage ordinary index and constraint DDL in explicit transactions. Commit
  publishes successful definitions and backfills, rollback discards them, and
  mixed schema/data writes fail with ForbiddenDueToTransactionType. Preserve
  existing index caches and reject stale schema snapshots after concurrent
  same-database data writes (#531).

- Compile default knowledge-policy bootstrap declarations with canonical APPLY,
  ON ACCESS, WHEN APPLY PROFILE, and prefix Kalman syntax, retaining their actual
  access mutations and promotion clauses instead of silently ignoring them (#531).

- Require explicit native promotion-policy targets and reject targetless FOR
  clauses. Classify native profile/policy CREATE declarations as DDL, preserving
  undirected relationship targets. Stage native definitions in the database
  transaction, publish only persisted snapshots after commit, and discard them
  on rollback; schema-only autocommit no longer looks like an empty transaction
  (#531).

- Reject unconsumed text after native decay/promotion option and binding blocks,
  using a shared end-of-statement check that preserves one optional semicolon
  terminator for valid profile and policy statements (#531).

- Share field-specific CREATE/ALTER promotion-profile option decoding, including
  case-insensitive keys and scope support. Preserve numeric 0/1 values in numeric
  fields and reject wrongly typed updates without changing stored profiles (#531).

- Reject malformed promotion-policy clauses, unconsumed definition suffixes,
  unknown options, and non-boolean enabled values before schema mutation.
  Apply terminal ENABLE/DISABLE flags after validating SET OPTIONS. Route native
  knowledge-policy DDL consistently with either parser backend (#531).

- Replace placeholder `db.stats` rows with bounded, shared query collection,
  real invocation summaries, live graph/token/meta retrieval, canonical
  section/configuration contracts, and uncached lifecycle results (#530).

- Preserve label and relationship-type allocation order in CALL token listings,
  including LIMIT and delete/recreate behavior, with namespace-isolated persisted
  positions. Correct token procedure system flags and rich metadata while
  preserving localized descriptions (#530).

- Correct await-index defaults, ping and database/component metadata, and the
  cache-clearing procedure's `value` result column. Retain native database count
  extensions and truthful product/edition identity (#530).

- Accept empty transaction metadata maps and return void results from
  `tx.setMetaData`; support standalone autocommit calls through an implicit
  transaction and declare canonical MAP/DBMS metadata (#530).

- Return void from await/resample index procedures and validate named indexes
  with the shared IndexNotFound status; correct resample READ/system metadata
  and preserve parameterized index-name support (#530).

- Return void from vector-property setters and declare shared entity/key/vector
  argument metadata, preserving outer RETURN rows and native string-ID inputs
  without claiming a backend-specific storage representation (#530).

- Correct vector node-index creation to return void, consume evaluated arguments,
  and declare SCHEMA/deprecation metadata. Supply rich vector query metadata and
  the analyzer `stopwords` column, retaining native scoring, plugin inventory,
  and documented extension fields (#530).

- Return typed nonpersisted schema-visualization entities with label metadata,
  virtual relationship endpoints, and marginal label combinations. Include
  standalone indexes and native constraint statements without fabricated store
  IDs or duplicate owned backing indexes (#530).

- Supply dbms.listConfig filtering and eight shared result fields from the
  database-scoped settings resolver, preserving secret redaction and native
  inventory while replacing invented transport state with unknown values (#530).

- Populate dbms.listConnections from immutable live Bolt snapshots, including
  server addresses, user agents, acceptance timestamps, user visibility, and
  disconnect cleanup; share the instance inventory with HTTP queries (#530).

- Persist native database/server UUIDs and expose them through SHOW DATABASES,
  Bolt, and HTTP. Replace fixed db.info/dbms.info names and creation dates with
  actual selected/system database metadata; preserve legacy timestamps and
  read-only startup behavior (#530).

- Render SHOW PROCEDURES argument/return descriptions, optional defaults, and
  status flags from canonical procedure metadata. Match pinned Neo4j fulltext
  node/relationship query signatures, field metadata, and system flags, and
  SHOW FUNCTIONS argument descriptions for both range overloads (#530).

- Consolidate all 22 open Dependabot updates into one dependency refresh:

| PR | Dependency | Previous | Updated |
| --- | --- | --- | --- |
| #787 | lucide-react | 1.37.0 | 1.48.0 |
| #788 | github.com/googleapis/gax-go/v2 | 2.23.0 | 2.26.2 |
| #789 | docker/setup-buildx-action | 4.3.0 | 4.4.1 |
| #790 | react-router-dom | 7.18.3 | 7.18.4 |
| #791 | github.com/prometheus/client_model | 0.6.2 | 0.6.3 |
| #792 | github.com/neo4j/neo4j-go-driver/v5 | 5.28.4 | 5.28.5 |
| #793 | autoprefixer | 10.5.4 | 10.6.1 |
| #794 | docker/build-push-action | 7.3.0 | 7.4.0 |
| #795 | github.com/hybridgroup/yzma | 1.27.0 | 1.28.0 |
| #796 | github.com/hashicorp/go-kms-wrapping/wrappers/azurekeyvault/v2 | 2.0.15 | 2.0.16 |
| #797 | @vitejs/plugin-react | 6.0.4 | 6.1.1 |
| #798 | github.com/ebitengine/purego | 0.10.2 | 0.11.1 |
| #799 | docker/setup-qemu-action | 4.2.0 | 4.4.0 |
| #800 | go.opentelemetry.io/otel/exporters/prometheus | 0.66.0 | 0.68.0 |
| #801 | react-dom / @types/react-dom | 19.2.8 / 19.2.5 | 19.3.0 / 19.3.0 |
| #802 | github.com/hashicorp/go-kms-wrapping/v2 | 2.0.24 | 2.0.26 |
| #803 | github.com/vektah/gqlparser/v2 | 2.5.36 | 2.5.58 |
| #804 | postcss | 8.5.26 | 8.5.28 |
| #805 | golang.org/x/net | 0.58.0 | 0.59.0 |
| #806 | react / @types/react | 19.2.8 / 19.2.18 | 19.3.0 / 19.3.0 |
| #807 | baseline-browser-mapping | 2.11.20 | 2.11.26 |
| #808 | three | 0.185.1 | 0.186.1 |

  Include the corresponding golang.org/x/{crypto,sync,sys,text}, Google IAM
  and genproto companion updates. Regenerate Go/npm lockfiles together and
  retain exact SHA pins for the Docker actions.

- Read only the properties a statement uses when it scans a label. A `MATCH`
  on a label decoded every node in full, embeddings included, even when the
  rest of the statement read one or two properties. When every later clause
  only reads and the node is used only as `n.property`, the scan now reads
  just those; returning or passing on the whole node, `RETURN *`, a later
  pattern, any write or a temporal viewport keeps the full read. Grouped
  counts, sorts and filters over 40,000 nodes take 6–30% less time (#911).
  A keyword-named variable followed by a property access (`where.id`) is
  now seen as a reference by the statement checks.

- Keep a node's full-text document when it is re-indexed with the same
  searchable text, for example when only its embedding changes: the text is
  no longer removed, analyzed twice and added back. Re-indexing such a node
  takes about a sixth of the time. The default searchable text lists a node's
  other properties in key order, so the same node always yields the same text
  (#911).

### Fixed

- Compare explicit HTTP differential failures after commit, where Neo4j can
  defer connected-node DELETE validation. Roll back open reference transactions
  before failed assertions can leave locks behind and cause later reset timeouts.

- Version the label-index ready marker for the v3 index scheme. Upgraded
  stores with the legacy `{1}` marker rerun the existing label-index backfill
  instead of treating missing current-scheme entries as ready. Empty stores
  synchronously mark the current scheme without launching a backfill.

- Record the committed version, not a transaction's uncommitted state, as
  history when a transaction updates a node and then deletes it. With history
  retention on, reading that version returned values that were never
  committed (#911).

- Give every explicit HTTP transaction its own ID. IDs were the current time
  in nanoseconds, so two BEGINs in the same clock tick (seen on Windows) got
  the same commit URL; one client's statements and commit reached the other's
  transaction, and the other got `TransactionNotFound` or `no active
  transaction`. IDs now count up from the server's start time. Erasure
  requests and edge provenance records, which also used the clock as their
  ID, get random IDs (#915).

- Complete strict ANTLR admission for DISALLOWED policy constraints, constraint
  blocks/inventory, label expressions, relationship quantifiers, escaped
  backticks, bare index properties and supported database/user administration.
  Preserve IS NULL/type precedence and reproducibly vet-clean parser generation.
  Correct invalid phase-boundary fixtures without dropping state assertions;
  preserve existing correlated RETURN rather than appending a second one. Isolate
  concurrent tracing assertions by owned trace IDs while requiring every
  parent/operator span (#713, #728, #754).

- Compare an integer and a float by their exact values everywhere (WHERE,
  RETURN, ORDER BY, CASE, with or without an index), as Neo4j compares
  stored values: `9007199254740993 > 9007199254740992.0`. The most negative
  integer divided by -1 wraps to itself instead of failing, and negating it
  is Neo4j's long overflow instead of null. `size()` of a stored number,
  boolean, temporal value or point is Neo4j's TypeError naming the value
  (`got: Long(1)`); a statically typed argument keeps the SyntaxError (#893).

- Accept a WHERE inside a node or relationship pattern, as Neo4j 5 does:
  `(a:Q WHERE a.id > 2)`, `-[r:R WHERE r.w > 1]->`. It filters as if it were
  in the clause's WHERE; on a quantified relationship (`-[r WHERE …]->{1,2}`)
  it applies to each relationship. It is Neo4j's SyntaxError on a `*`
  variable-length relationship and in CREATE or MERGE. `WHERE (true)` is a
  parenthesised literal, not a node pattern (#878).

- Read a `*` or `..` inside a backticked relationship type or a quoted
  property value as part of it, not as a variable length (#879).

- Match a quantified relationship (`-[:R]->{1,3}`, `-->+`, `<-[r]-*`) as the
  variable-length relationship with those bounds instead of a single
  relationship; a type expression on it applies to each relationship. A
  quantifier on a variable-length relationship, in CREATE or MERGE, or in a
  pattern predicate or comprehension is a SyntaxError, as in Neo4j (#864).

- Read `WITH *, items` and `RETURN *, items` as Neo4j does instead of failing
  with "could not evaluate expression: *": the * stands for every variable in
  scope, in name order, except one an item redefines, followed by the items.
  `RETURN DISTINCT *` is accepted, `WITH DISTINCT *` keeps one row per
  distinct set of variables instead of every row, and a `RETURN *` without
  rows lists the variables in scope. The error for `RETURN *` with no
  variables in scope is localized (#883).

- Give a list predicate's condition the path variables in a traversal's
  WHERE: `all(i IN range(0, size(r)-1) WHERE r[i].w < 3)` and
  `nodes(p)[i]` were null there, so every row was dropped. A variable-length
  relationship variable is its list of relationships wherever a path context
  is turned into row values (#882).

- Run a variable-length OPTIONAL MATCH through the pipeline: the single-hop
  OPTIONAL MATCH handler bound the relationship variable to one relationship,
  so `size(r)` failed with a type mismatch.

- Accept a list index whose type is one of several, such as `r[i + 1]`;
  Neo4j checks it when it runs.

- Accept `where`, `optional`, `union`, `call`, `as` and `distinct` as
  variable names, as Neo4j does: in node patterns, WITH, UNWIND and RETURN
  aliases, ORDER BY, WHERE and expressions. A keyword-named variable can be
  a projection's first or last item before a clause (`WITH where WHERE …`,
  `WITH x, optional MATCH …`, `RETURN by ORDER BY by`), and `distinct` is a
  variable wherever Neo4j reads it as one (`RETURN distinct ORDER BY
  distinct`, `RETURN distinct.id`) and the keyword wherever the rest can be
  an expression (`RETURN DISTINCT skip - 1`, `count(distinct)` has no
  argument). One DISTINCT rule now serves every projection and aggregate
  (#894).

- Re-embed a node whose content changes while the embed worker is embedding
  it. The worker's writeback now lands only while the node still has the
  properties and labels it embedded; before, it stored the old content's
  embedding as the new content's (after a Cypher SET, or an update keeping
  the node's update time) or dropped the node from the pending queue so it
  was never embedded again. Embeddings written before this fix can be wrong
  for nodes edited while they were being embedded, and those nodes can't be
  told apart afterwards: re-embed the database to be sure (#889).

- Run `shortestPath` / `allShortestPaths` MATCH clauses as a pipeline step:
  endpoint patterns and WHERE select the pairs, LIMIT, ORDER BY, aggregation
  and WITH apply to the path rows, and path predicates find the shortest path
  that satisfies them. Common start/end nodes, minimum lengths above 1,
  relationship properties and unbound endpoints in expressions raise Neo4j's
  errors (#863).

- Read `b:Label` in the WHERE of a MATCH that joins a bound variable as a
  label test instead of text (#876).

- Keep an index and a uniqueness constraint on the same label and property
  exclusive, as Neo4j does: creating either over the other fails with Neo4j's
  code and message, and DROP INDEX can't drop the index a constraint owns
  (#884).

- Evaluate the documented decay functions `decayScore()`, `decay()` and
  `policy()` in statements instead of rejecting them as unknown functions, and
  score every decay call of a statement at the statement's time (#871, #866).

- Read one statement instant for every temporal clock call in WHERE, as in
  RETURN: `WHERE datetime() = datetime()` keeps every row (#872).

- Count only the requested relationship type in the asynchronous engine's
  endpoint-label counts (`EdgeCountByStartLabel`, `EdgeCountByEndLabel`).
  Pending relationships of every type were added to them before a flush, and a
  pending change of another type's relationship cancelled the requested type's
  count (#868).

- Label and relationship-type names are case-sensitive, as in Neo4j:
  `:Person`, `:person` and `:PERSON` are three labels (#862). Storage
  lower-cased them in the label index, the relationship-type index, the
  relationship-between set and heads, the label and type counts and the
  temporal index, so counts added every spelling (`count(:Person)` was 2 with
  one `:Person` and one `:person` node) and `:R` and `:r` between the same
  nodes shared one lookup entry. Reads, transaction overlays and the
  asynchronous engine compare names exactly, Cypher's relationship-type and
  label filters (APOC path algorithms, FastRP, count fast paths, index
  hints) do too, and unnamed constraints and indexes on labels or properties
  that differ only in case get distinct generated names. The V2-to-V3
  upgrade, gated behind `--upgrade-storage`, rebuilds the label,
  relationship-type and relationship-between indexes from the stored nodes
  and relationships, moves deindex catalogs and tombstones to the new keys,
  and has the counts and temporal index rebuilt at startup. Original Badger
  relationship prefixes are preserved; policy state uses the existing
  AccessMetaStore metadata namespace rather than additional key families.

- Label expressions (`n:A|B`, `n:A&B`, `n:!A`, `n:%`, groups, and GQL's
  `n IS A`) in MATCH patterns, relationship patterns (`[r:!R]`, `[:R&S]`),
  WHERE and RETURN, pattern predicates, pattern comprehensions and
  EXISTS / COUNT / COLLECT bodies return Neo4j's rows; they matched nothing
  before. A statement's label expressions are rewritten once, before it is
  routed, into the label forms and WHERE predicates every route evaluates.
  CREATE and MERGE accept `&` and `IS`, and the forms Neo4j rejects (colons
  mixed with expression symbols, `R|:S` with a variable, `[:R:S]`, type
  expressions on variable-length relationships, `n IS NOT A`, other label
  expressions in CREATE and MERGE) are SyntaxErrors with Neo4j's messages
  (#860).

- Stop reallocating the search result cache on every write. Each created,
  updated or deleted node invalidated it by allocating a fresh map sized for
  the whole cache; it now returns at once when the cache is empty and clears
  in place otherwise. A 100,000-node CREATE is about 20% faster, a bulk SET
  or DETACH DELETE about 14% (#849).

- Seek the label indexes for an equality combined with a disjunction of labels
  on a node pattern without labels, `MATCH (n) WHERE n.id = $id AND (n:A OR
  n:B)` (also `n:A|B` and `IN` lists), when every label in the disjunction has
  an index on the property, as Neo4j does with one index seek per label. It
  scanned every node per row: graphify's incremental-sync stale-node delete
  took 0.2 s per id on 40,000 nodes (#858).

- Stream a label-less property match inside a transaction, which includes every
  write statement, from the transaction's snapshot with only the matched
  properties decoded, instead of decoding every node in full. Writes such as
  graphify's `MATCH (a {id: $src}), (b {id: $tgt}) MERGE …` and reads in
  explicit transactions now cost what an auto-commit read does (#824).
- Make a label-less property scan cheaper per node and use it for more
  statements. The scan decodes a node's projected properties through one
  decoder per scan: key tokens are resolved once per database and a rejected
  node allocates no map, reader or ID (6 → 2 allocations per scanned node).
  `MATCH (a) WHERE a.id = $id` and relationship patterns that start from a
  label-less node with properties, such as graphify's stale-edge delete
  `MATCH (a {id: row.src})-[r]->(b {id: row.tgt})`, now take the projected
  scan instead of decoding every node (#857).

- Route a top-level UNION before the auto-commit async CREATE fast paths: on a
  server, a UNION whose first branch is a CREATE ran that branch for the whole
  statement. Mismatched branch columns wrote the node and returned the rest of
  the text as a column name, and `CREATE … FINISH UNION …` wrote an extra
  unlabeled node. Both now behave as in Neo4j on every route (#781).

- Storage range scans read only their own keys. Reverse scans (Badger ignores
  the prefix bound in reverse) and forward scans without a prefix bound read
  past their range over deleted keys; after DROP DATABASE, every relationship
  read of a node in another database walked the dropped database's deleted
  adjacency keys, and DETACH DELETE of 100,000 nodes went from 6 s to 36
  minutes. Every range scan is now forward and bounded. Lookups that want the
  greatest keys first (an MVCC version at or before a read version, temporal
  history as of a time) find the range's two lowest keys forward and seek in
  reverse only above them, so Badger's read-ahead stays in the range (#850).

- Read a label's nodes in one database only. The label index is shared by
  every database, and a label scan loaded and decoded the label's nodes in all
  of them before the database filter dropped the others: a 1,000-node scan
  took 190 times longer with 100,000 nodes of the label in another database.
  Label reads now skip other databases' index entries before reading their
  nodes, on every engine layer and inside transactions (#851).

- Commit statements of any size atomically. A statement whose writes exceed
  one Badger batch (about 15% of the memtable) is written as several hidden
  batches under one reserved run of commit timestamps and becomes visible all
  at once; readers never wait, conflicts are checked across the whole
  transaction, a failed or crash-interrupted large commit is rolled back (on
  the next open, for a crash), and stores written by earlier releases open
  unchanged. A statement may also introduce any number of new property
  names: their records are written in as many batches as they need, and
  staging them is no longer quadratic (#703).
- Commit the engine's bulk node and relationship creates and deletes (used by
  recovery, the admin importer, replication, the async engine's flush and
  the Qdrant API) as one
  transaction: they succeed at any size or write nothing, instead of failing
  with "Txn is too big" or, for embedding chunks, writing them in separate
  commits. They share the transaction's checks and bookkeeping, so bulk-created
  nodes are queued for embedding like created ones, and recovery no longer
  splits restore batches. A transaction now rejects a relationship ID that is
  already committed instead of overwriting it, and reports a missing endpoint
  as not found. Loading a database's version state on a closed engine returns
  "storage closed" instead of crashing (#703).
- Complete `DROP DATABASE` for databases of any size: the namespace drop no
  longer fails with "This transaction has been discarded" after flushing a
  full write batch, which left the database listed and partly deleted (#819).
- Use a property index for counting and range lookups:
  `MATCH (p:Person {id: $id}) RETURN count(p)`, `WHERE p.id IN $ids RETURN
  count(p)` and `WHERE p.id < 200` read the index instead of scanning the
  label. Row reads and counts share one index seed selection (#820).
- Read stored values in place during storage scans instead of starting a
  goroutine per item to prefetch them: snapshot reads of earlier node
  versions, snapshot adjacency and label scans at a version are 4-40x
  faster, and
  short lookups such as relationship `MERGE` no longer wake a thread per
  item (#703).
- Restore write-path performance: convert query parameters into row values
  once per query instead of once per expression evaluation (bare `UNWIND
  $rows CREATE` and relationship `MERGE` batches were quadratic), validate
  streamed aggregation rows once with one cached projection parse, check a
  `CREATE CONSTRAINT ... IF NOT EXISTS` before snapshotting or persisting the
  schema, let a pipeline `MERGE` that scanned the label and found no node
  create without scanning it again, and skip the text checks a repeated
  statement already passed (#823).
- Store spatial points as properties: `point(…)` returns a POINT value
  (cartesian, cartesian-3d, wgs-84, wgs-84-3d) instead of a map that storage
  rejected with "unsupported type Map". Points (and lists of points of one
  CRS) are stored and read back, sent over Bolt as Point2D / Point3D and over
  HTTP in Neo4j's form, and support Neo4j's construction rules and errors,
  fields, `point.distance` (on Neo4j's Earth radius), `point.withinBBox`,
  equality, DISTINCT and ORDER BY; they can be indexed with a POINT index
  (#817).
- Order values of different types as Neo4j does: points and temporal values
  sort after lists and before strings, booleans and numbers (#837).
- Seed `MATCH (n:Label {prop: $value}) OPTIONAL MATCH ...` from the property
  index instead of streaming the whole label, and stop collecting that seed
  when no fast path needs it. An indexed string, boolean or number that no
  node holds now answers from the index in MATCH, OPTIONAL MATCH and MERGE
  instead of falling back to a label or full node scan (#821).
- Return the same rows from an equality on an indexed property as without the
  index: `WHERE p.name = toUpper($name)`, `WHERE p.d = date(...)` and other
  computed values are evaluated before the index lookup instead of being
  looked up as their own text, and list values are filed in property indexes.
  A uniqueness constraint now rejects a duplicate list, as in Neo4j (#844).
- Compare node-pattern properties with Cypher equality in `MATCH`, `OPTIONAL
  MATCH` and `MERGE`: `(n {n: 1.0})` matches a stored `1`, `(n {tags: [1, 2]})`
  a stored integer list and `(n {d: date(...)})` a stored date, in auto-commit
  and explicit transactions. `MERGE` with such values matched nothing and
  created a duplicate node (#846).
- Scan a property match without a label (`MATCH (n {id: $id})`) at a fraction
  of the per-node cost: only the pattern's properties are decoded, a node that
  fails them is skipped before the rest of it is decoded, and the whole node is
  read only for a match. Inside a transaction the node scan this uses listed no
  nodes at all; it now reads the transaction's view of every node (#824).
- Collect query statistics from database start, as Neo4j 5.26 does:
  `db.stats.status()` reports `collecting` until `db.stats.stop('QUERIES')`,
  and `db.stats.clear('QUERIES')` answers `false`, "Collected data cannot be
  cleared while collecting." while collection runs. Recorded invocations no
  longer allocate a map per query; collection adds no measurable time per
  statement (#530).
- Fix `go generate ./pkg/localization`: the procedure-metadata generator no
  longer requires every procedure to be registered by a literal
  `registerBuiltInProcedure` call; a test checks that every metadata entry is
  registered with its localized description in the live registry (#530).
- Delete an entity once when a transaction deletes it more than once: a
  repeated delete of a node or relationship, or of a relationship its node
  already took, changes nothing, so statement statistics and stored counts
  match Neo4j (`count(r)` returned -2 after deleting two relationships
  twice) (#827).
- Accept SKIP and LIMIT expressions that read no row variable: properties of
  a map parameter (`SKIP $p.n`, `LIMIT size($p.vals)`), map literals and
  variables the expression binds itself (list comprehensions, `reduce`), as
  Neo4j does (#829).
- Write zero seconds in `toString()` of times, local times, date-times and
  local date-times (`12:34:00`, not `12:34`), as Neo4j does. The value's own
  text, used in HTTP results, still leaves zero seconds out, as in Neo4j (#818).
- Evaluate type predicate expressions, as Neo4j does: `x IS :: TYPE`,
  `x IS NOT :: TYPE`, `x :: TYPE` and `x IS [NOT] TYPED TYPE`, with every
  type and synonym, `NOT NULL`, `LIST<T>`, unions, `ANY`, `NOTHING`, `NULL`
  and `PROPERTY VALUE`. Previously every form failed with "could not evaluate
  expression" (#838).
- Remove documents from the full-text (BM25) index in time linear in their
  number: a removal counts its postings dead instead of copying each shared
  term's posting list, and a list is compacted once half of it is dead.
  Updating or deleting N nodes that share a property value no longer takes
  time quadratic in N (#826).
- Seed `MATCH (n:Label {prop: $value}) OPTIONAL MATCH ...` from the property
  index instead of streaming the whole label, and stop collecting that seed
  when no fast path needs it. An indexed string, boolean or number that no
  node holds now answers from the index in MATCH, OPTIONAL MATCH and MERGE
  instead of falling back to a label or full node scan (#821).
- Answer label counts through the async write buffer from the stored per-label
  counters plus the unflushed writes instead of reading every node of the label.
  `MATCH (n:Label) RETURN count(n)` and the coverage check of label-less
  property lookups no longer grow with the label (#843).
- Preserve locally bound iterators in nested list predicates, including
  same-kind `all`, `any`, `none`, and `single` calls (#774, #775).
- Route `CREATE TEXT INDEX` and `CREATE POINT INDEX` through schema execution
  instead of async node batch creation. Preserve typed index metadata in Bolt
  and HTTP auto-commit and explicit transactions (#775).
- Reject statically invalid LIST/MAP/scalar subscripts with compile-time
  SyntaxError, including known parameter types, while retaining runtime errors
  for dynamically typed FLOAT indexes (#698).
- Validate FINISH/UNION columns before writes, preserve unit-CALL graph effects,
  and enforce explicit CALL import scopes, including empty imports
  (#743, #781, #782, #783).
- Validate CYPHER versions/options and repeated execution-mode prefixes before
  execution. Preserve EXPLAIN/PROFILE plans through composite dispatch and
  return HTTP PROFILE plan envelopes (#744, #784).
- Match repeated composite-constraint diagnostics and compile-time SHOW
  predicate type validation (#785, #786).
- Complete label-less indexed property reads across other labels/unlabeled
  nodes, accept parameters named `as`, and bind comma-MATCH path/shortestPath
  variables correctly (#814, #815, #816).
- Expand the forced ANTLR grammar for multipart and expression subqueries,
  scoped CALL/UNION, CALL pagination, map projections, dynamic labels,
  schema/administration commands, keyword identifiers, signed numeric literals,
  multiline strings, and post-index property access. Preserve syntax rejection
  and odd/even logical negation (#739).
- Require `NORNICDB_RUN_PERFORMANCE_TESTS=1` for Bolt throughput and Cypher
  timing/profile workloads, and always disable them under race/short runs.
  Keep COUNT correctness assertions unconditional (#715).
- Resolve the 13 remaining reported diagnostic mismatches in #657: validate
  graph-property subscripts, arithmetic function argument types, function
  arity, undefined function-expression variables, scalar quantifier inputs,
  and expression-subquery outer-name shadowing before execution. Reject
  impossible property access before missing-parameter errors and return
  `ProcedureCallFailed` for missing vector indexes without managed embeddings.
  Preserve the managed-embedding fallback, valid subquery identity imports,
  optional function arguments, and legal map/list access. Add pinned Neo4j
  5.26.30 differential regressions for Bolt and HTTP transaction modes.
- Preserve null-valued node pattern predicates instead of dropping them.
  Null property-map MATCH reads and mutations match nothing; null MERGE
  properties are rejected before writes. Keep CREATE null-property omission
  separate from matching semantics (#810).
- Reject malformed and oversized transaction HTTP bodies; abort explicit
  sessions on invalid execute/commit bodies. Match Neo4j's required statement
  list, optional empty-body and first-document framing rules: ignore trailing
  documents/garbage without executing them, but drain the size-limited reader
  before writes so oversized suffixes remain rejected (#776, #812).
- Preserve indexed explicit-transaction read-your-writes for equality, IN,
  pattern-property and ordered reads, including mixed committed/pending rows
  and MATCH mutations. Property-index lookups made inside a transaction merge
  the transaction's own node writes, so they stay index lookups: a read by an
  indexed property costs the same in a transaction as in auto-commit, and
  MERGE on an indexed property finds a node the transaction created. Ordered
  and not-null index scans read the index while the transaction has written
  no nodes, and the shared transactional scan once it has (#809).
- `UNWIND … MATCH (n:Label) WHERE <predicate>` on a property without an index
  tests the predicate per candidate node without building a row for it, and a
  comparison with a string literal is parsed once per predicate text rather
  than once per node (an unindexed read of 2,000 ids against 2,000 nodes:
  11.0 s to 3.6 s in auto-commit, 7.9 s to 0.8 s in an explicit transaction).
- `MATCH (n:Label) WHERE n.k IN $list` no longer tests every candidate node
  against the text of the whole list. On an indexed property the list's values
  are looked up and the nodes returned as they are; without an index the list
  is parsed once into its values (5,000 ids against 5,000 nodes: 30 s to 0.2 s
  with an index, 0.6 s without).
- `MATCH p = (n:Label)`, a named path of one node, returned no rows (and
  `MATCH p = (n:Label {k: v}) RETURN n.k` failed to evaluate): the path
  assignment was parsed as part of the node pattern.
- Preserve each outer row exactly once after successful unit CALL subqueries,
  even when inner MATCH or WITH filters remove all rows. Keep returning CALL
  joins and transactional batches on the shared pipeline (#771).
- Extend shared node-product streaming across successive MATCH and row-local
  WITH clauses (#728, #777). Evaluate computed properties through the shared row
  evaluator and reject incomplete arithmetic before writes (#514, #778). Preserve
  Unicode lowercase expansion (#698), recursively serialize entity temporal
  properties over HTTP (#668, #779), and reject system graph reads consistently
  (#738). Apply outer composite projections through the main Cypher pipeline
  without leaking inner columns; encode constituent-aware Bolt entity IDs
  recursively (#745, #648, #780).
- Replace mutation RETURN/WITH projectors and transactional CALL text batching
  with shared typed pipeline operators. Preserve empty CALL schemas, counters,
  UNION exports, embedding options, and partial runtime-error rows while rolling
  failed writes back. Keep quoted Fabric continuations on the canonical pipeline.
  Preserve nonfinite typed write values, Neo4j math diagnostics and rounding,
  MERGE conflict retry safety, and large-integer indexed ordering.
- Preserve outer rows after scoped transactional CALL unit subqueries and
  admit explicit transactions when MATCH or UNWIND supplies zero inputs (#648).
  Accept unbound bare endpoints in whole-pattern relationship MERGE (#640).
  Feed unfiltered comma-separated node products into the shared incremental
  WITH/RETURN aggregate collector rather than retaining every binding (#728).
- Stream direct UNWIND range inputs through shared row-local WITH projections
  and predicates into shared incremental WITH/RETURN aggregation (#772),
  avoiding eager range validation and both filtered and unfiltered aggregate
  OOMs. Keep scalar aggregate state per group instead of retaining input rows;
  collect, DISTINCT, and percentiles retain their necessary values.
  Remove legacy UNWIND replay, aggregation,
  and collect evaluators. Preserve typed mutation/procedure arguments, ordered
  MERGE/SET writes, and row-producing Fabric prefixes in the shared pipeline.
- Fix server concurrency races (#770): atomically publish executor loggers and
  startup timestamps, keep UI base paths local to each router, and drain admitted
  Badger helper transactions through their commit tails before releasing engine
  state during Close. Add fail-before concurrency and shutdown regressions.
- Preserve local composite transaction commit/rollback after a Bolt statement's
  context ends (#683). Reject graph writes targeting `system` with SemanticError
  before cross-database transaction admission; return HTTP 200 for missing USE
  targets without changing missing endpoint database errors (#738). Serialize
  transaction HTTP temporal values as ISO text, including nested values (#668).
- Share scalar string and conversion function contracts across row and generic
  evaluation, including null propagation, Unicode uppercase expansion, FLOAT
  string formatting, and temporal text (#698). Reject malformed expressions and
  undefined variables in function-result property access (#514, #657). Exclude
  nested property functions from pattern-variable scope discovery.
- Reject semicolon-chained statements and mixed RETURN/FINISH UNION branches
  before graph writes (#743, #744). Conflicting EXPLAIN/PROFILE modes report
  compile-time ArgumentError, including through HTTP transactions; Bolt PROFILE
  summaries publish only the profile key. Regenerate the shared ANTLR grammar
  to accept scoped CALL after UNWIND (#739).

- Admit composite node uniqueness constraints with atomic validation and
  namespace-aware enforcement for direct and explicit-transaction writes.
  Reject malformed composite references and obsolete ON/ASSERT constraint
  syntax; preserve typed duplicate-schema and constraint-creation errors (#531).
- Admit TEXT and POINT index DDL through the schema route and persist their
  typed definitions for SHOW and drop/recreate operations. Query execution
  retains its existing scan fallback (#531, #530).
- Accept the legacy variable-length MVCC version-key layout
  (`[prefix][string ID][0x00][version]`) alongside the fixed-width layout
  during the V2→V3 edge-adjacency migration and in the runtime version
  scans. Stores that predate the fixed-width key rewrite previously failed
  startup with "migration v2→v3 failed: repair archived edge adjacency:
  invalid mvcc edge version key: len=61".

- Preserve evaluated map-literal order in transaction HTTP rows and metadata,
  including aliases and nested collections; snapshot ordering before caching.
  Restore remote HTTP node/relationship reads through standard row+graph results
  and one metadata-aware decoder, including identities, labels and endpoints.
- Match computed arithmetic filters combined with known boolean AND/OR operands;
  reject numeric-only WHERE arithmetic statically and non-boolean comprehension
  predicates at runtime. Remove generic comprehension's default-true fallback.
- Validate FOREACH mutation bodies before row evaluation through the shared
  parser and recursive mutation validation, rejecting trailing garbage and empty
  assignments even when MATCH produces no rows.
- Align transaction HTTP entity rows with Neo4j: return properties in rows and
  identities in metadata, including nested collections and paths. Ordinary maps
  are no longer inferred to be entities from their field names; the previous
  entity-envelope format is removed.
- Match standalone computed arithmetic WHERE filtering on the pinned Neo4j
  default lookup-index schema while retaining TypeError for non-boolean logical
  operands. Restore default lookup indexes in the differential reset harness;
  compare labels as sets only where their order is explicitly unspecified.
- Preserve compound FOREACH updates, MERGE action bindings, and outer CALL
  variables through shared clause execution (#640, #648). CALL projections
  now reuse pipeline RETURN, including wildcard columns and integer sums.
- Validate undefined MERGE property variables and empty WITH projections;
  evaluate CREATE/MERGE property list comprehensions (#514).
- Distinguish statically invalid WHERE predicates (SyntaxError) from dynamic
  non-boolean values (TypeError), using procedure output types for YIELD;
  reject filtering importing-WITH clauses and transactional CALL inside an
  explicit transaction with Neo4j's error code (#728, #648).
- Correct IVF/PQ score reconstruction to add the raw centroid used during
  residual training, preventing centroid-norm bias before exact rescoring
  (#446). Controlled service recall improves; the issue's external dataset
  recall remains unverified.
- Deliver EXPLAIN/PROFILE query plans to clients (#744): Bolt PULL SUCCESS
  metadata now carries `plan` (EXPLAIN) and `profile` with runtime counters
  (PROFILE), and HTTP transaction results carry `plan`/`profile` in the
  Neo4j JSON shape (`operatorType`, `identifiers`, `args` with
  `EstimatedRows`, `children`; profile adds `rows`/`dbHits`). The Go driver
  reads both via `summary.Plan()` and `summary.Profile()`.
- Stop PROFILE's inner execution from serving and populating the result
  cache: a cached result object was mutated with plan metadata and leaked it
  into ordinary cached reads of the same query.
- Fix `OPTIONAL MATCH p = shortestPath(...)` returning a fabricated
  `{result: null}` row with the wrong columns instead of projecting the
  path. Clause-only and anchored forms (`MATCH (a) OPTIONAL MATCH
  p = shortestPath((a)-...->(c))`) now run the shared shortestPath BFS with
  left-outer-join semantics: one row per seed, real values when a path
  exists, nulls when none, and errors propagate instead of being swallowed.
- Allow `shortestPath(...)` / `allShortestPaths(...)` in value position
  (`RETURN length(shortestPath((a)-[:R*]->(b)))`) instead of rejecting the
  statement as an illegal projected pattern expression. Value forms reuse
  the same BFS machinery as clause forms and project per row.
- Return null (not a fabricated `0`) for `length(null)` / `length()` of an
  unbound path in a non-matching OPTIONAL MATCH.
- Isolate one-statement transaction scripts (`BEGIN … COMMIT/ROLLBACK`) on a
  private executor instead of the shared per-database executor. A client
  statement could previously open the script's transaction on the executor
  other clients' auto-commit statements run on, letting a low-privilege
  caller crash the process mid-run and cause unrelated clients' acknowledged
  writes to fail or be silently lost.
- Reject bare `BEGIN`/`COMMIT`/`ROLLBACK` statements on cached per-database
  executors (the embedded `DB.Cypher`/`DB.ExecuteCypher` base executor and
  the HTTP and Bolt autocommit executor caches) with the same
  `Neo.ClientError.Statement.SyntaxError` a client statement gets. A bare
  `BEGIN` on an unmarked context previously opened a transaction on the
  shared executor, after which every concurrent auto-commit statement and
  one-statement script ran inside that caller's transaction. Embedded
  callers that want explicit transactions create their own session executor
  (`cypher.NewStorageExecutor(db.GetStorage())`); HTTP/Bolt protocol
  transaction owners keep their per-session executors.
- Treat pattern comprehensions (`[(n)-->(m) | …]`) and `COUNT { }`/`EXISTS { }`
  pattern subqueries as graph access for the composite-root guard. They
  previously slipped past the per-database authorization and read, counted,
  and existence-tested data in composite constituents the caller was
  explicitly denied.
- Scope `:param`/`:params` shell parameters per authenticated caller instead
  of storing them on the shared per-database executor, so one client's
  parameter values can no longer be read, cleared, or overwritten by another
  client of the same database.
- Classify and route `CREATE OR REPLACE DATABASE` as an admin command: it
  previously skipped the admin check and silently did nothing; it now
  requires admin permission and creates or replaces the database.
- Evaluate every arithmetic operator in CREATE/MERGE property maps and list
  items. `CREATE (n:T {a: 2 * 3})` previously stored the expression's own text
  `'2 * 3'` as the property value (silent wrong data) because only `+` and `/`
  were routed through the evaluator; `*`, `-`, `^`, `%` and unary minus now
  evaluate to their values, null operands omit the property, and a runtime
  failure (e.g. `1 / 0`) fails the statement.
- Decode a quoted property value only when it is exactly one quoted literal:
  `{s: 'a' + 'b'}` previously decoded to `"a' + 'b"` instead of evaluating
  the concatenation.
- Reject non-boolean, non-null WHERE results with Neo4j's `TypeError` across
  row, binding, path, multi-node, and WITH predicate routes; null remains
  unknown and does not retain a row.
- Preserve CALL-subquery result columns through `RETURN *` and supported
  trailing `WITH`, `UNWIND`, and `MATCH` clauses, including empty results and
  write counters.
- Accept `SHOW ... YIELD ... WHERE ... RETURN ...` in ANTLR parser mode.
- Avoid Cartesian expansion for supported comma-MATCH property equality
  joins, while leaving computed predicates on the general evaluation path.
- Reject forms Neo4j rejects that the validator previously accepted: the
  `NOT IN` operator (write `NOT x IN [list]`), trailing or leading commas in
  list literals (`[1, 2,]`, `[, 1]`), adjacent string literals (`'a''b'` —
  Cypher's string escape is a backslash, not a doubled quote), and a
  statement whose last clause is `UNWIND` with nothing after it.
- Accept Neo4j 5 statement preambles (`CYPHER [version] [option=value …]`
  groups, any number, on every route) and run the statement they precede.
- Support the `FINISH` clause terminator (Neo4j 5.19+): a statement ending in
  `FINISH` runs and returns no rows, including on each UNION branch and in
  `CALL { }` bodies; `FINISH` after RETURN/WITH/YIELD stays a SyntaxError.
- Reject `EXPLAIN PROFILE` / `PROFILE EXPLAIN` as a SyntaxError, as Neo4j
  does.
- Enforce Neo4j's array property rule on CREATE/MERGE/SET writes: a list
  property whose elements don't share one primitive or temporal kind, or
  that contains null, now fails with a TypeError and nothing is stored; an
  int/float mix is stored as floats (`[1, 2.5]` stores `[1.0, 2.5]`).
- Truncate logged query shapes at a rune boundary so redaction/log seams can
  never emit invalid UTF-8.
- Unify scheduled and explicit MVCC pruning on per-key transactions, preserving
  active snapshots and avoiding conflicts with normal writes. Scheduled pruning
  now keeps exactly `MaxVersionsPerKey` closed versions; its next cycle may
  remove one extra version retained by the previous lifecycle planner.
- Skip prune-floor lookups for MVCC nodes and relationships with no persisted
  floor, restoring point-read and label-scan allocations without changing
  visibility of pruned history after restart or backup restore.
- Fully remove namespace-owned indexes, dictionaries, adjacency, MVCC history,
  heads, and prune floors on database drop; count every Badger key family in
  storage byte metrics.
- Remove Cypher comments before redacting rejection and slow-query log
  records, preventing comment text from exposing secrets in query logs.
- Gate the V2-to-V3 storage upgrade behind `--upgrade-storage` and restore
  missing versioned adjacency for edges written by older bulk-create paths.
  Current relationship traversal and retained pre-update/pre-delete snapshots
  are repaired on upgrade; pruned history cannot be reconstructed. Edge body
  encoding remains V2.
- Make `BadgerEngine.Close` wait for in-flight durable writes before releasing
  engine state. An explicit transaction whose Badger commit had already
  returned could have its post-commit tail (label counts, MVCC sequence, ID
  counters, caches, callbacks) torn by a concurrent `Close`, panicking on the
  released `db` handle and reporting a durable commit to the Bolt client as
  `transaction commit panicked: ... nil pointer dereference`; a non-transactional
  `CreateNode` in the same window panicked on a released cache map. Writes now
  hold a read barrier that `Close` takes for write, and a commit that arrives
  after `Close` has finished fails with `ErrStorageClosed` without touching
  Badger. Fixes #499.
- Floor the numeric ID dictionary counters at the highest numID the durable
  forward maps hold when the engine opens. The counter high-water mark is
  persisted in its own transaction after the user transaction commits, so a
  crash, kill, or engine Close racing that commit tail left committed nodes and
  edges above the persisted counter; the next allocation then reissued a live
  numID and two entities shared one compact key in every numID-keyed index
  (adjacency, label, edge-between, MVCC heads). Observed as `MATCH (a)-[r]->(b)`
  returning each relationship a second time under an unrelated start node after
  a restart mid-commit.
- Seed node MATCH candidates from a property index when the WHERE clause is a
  conjunction containing an equality on an indexed property (e.g.
  `WHERE n.repo_id = $r AND n.evidence_source = 'x' AND n.generation_id <> $g`),
  on both the single-clause and WITH dispatch paths. Previously every such query
  hydrated the whole label even with a usable index present; the residual
  predicates still filter in the executor, so results are unchanged. A conjunctive
  existence probe over a 50k-node label drops from ~27.7ms/op to ~8.7us/op
  (~3177x), ~2001x fewer bytes and ~1109x fewer allocs per op. Fixes #490.
- Track embedding claims as in-flight work across provider calls, batch
  bisection, retry backoff, and persistence. Embed stats now keep `running`
  true, expose `in_flight`, and include claims in `pending_nodes`, preventing
  completion polling from returning before vectors are searchable.
- Buffer large MessagePack search-index snapshots and atomically replace files
  only after a successful encode and fsync. The durable storage clean-shutdown
  marker is now recorded before potentially slow search persistence, so an
  orchestrator timeout cannot force an unrelated storage-index rebuild.
- Reuse persisted BM25 indexes across stemmer plugin binary rebuilds when the
  tokenizer, stemmer algorithm, plugin API, source version, indexed properties,
  schema, and index format are unchanged.
- Bound decoded MVCC node bodies by retained bytes, keep separately stored
  embeddings out of the cache, and rehydrate them only for full-node reads.
  Search responses now use an O(1) LRU with a retained-byte budget as well as
  the existing entry limit, preventing document-sized results from pinning
  gigabytes of heap.
- Treat the IVF/PQ exact-rescore setting as a candidate floor independent of
  the requested result limit, and raise its default to 2,000 candidates. This
  preserves high recall before final truncation while still allowing deeper
  caller-requested searches.
- Skip periodic WAL snapshots when no mutation has arrived since the previous
  compaction, and stream snapshot nodes without loading separately stored
  embeddings. The snapshot check interval is now configurable through
  `NORNICDB_WAL_SNAPSHOT_INTERVAL` or `database.wal_snapshot_interval`.
- Resolve search type/label candidate filters from compact in-memory metadata,
  including the legacy string `type` property, before reading any document
  properties. Type-only filtering no longer decodes candidate nodes, and
  combined filters only read properties for candidates that pass the type.
- Use the transaction's pinned label and relationship-type indexes for
  snapshot reads, preserving read-your-writes and Neo4j snapshot semantics
  while avoiding database-wide node/edge decoding in explicit transactions
  and writing statements.
- Record a one-use clean-shutdown boundary after flushing acknowledged writes,
  allowing clean restarts to skip temporal-index and MVCC-head reconstruction.
  Multi-database byte accounting is now initialized only when a byte limit or
  explicit size query needs it, eliminating its unconditional startup scan and
  avoiding a deferred scan on ordinary writes.
- Feed the already-computed BM25 result prefix into HNSW as multiple layer-zero
  entry points, and preserve compact high-IDF rank/topic signatures during graph
  construction for deterministic diversity tie-breaking. The integration is
  always active when lexical data exists and performs no per-node BM25 queries.
- Build HNSW graphs with the diversity heuristic used by the reference
  algorithm and reserve `2*M` links on layer zero. Persisted graphs use a new
  topology version so indexes built with the recall-losing layout are rebuilt.
- Create the configured file-backed vector store during the first live vector
  write, including migration of any vectors already accepted in memory, so an
  initially empty database does not retain its entire bulk load in RAM.
- Apply HNSW additions, updates, and removals synchronously at every index size,
  removing the arbitrary live-update cutoff and deferred-rebuild thresholds.
  Mutations concurrent with a rebuild are replayed before its atomic swap so
  the replacement graph cannot drop newly indexed vectors.
- Remove the arbitrary global MessagePack decode ceiling from database-owned
  storage and search snapshots. Validate BM25 reloads after memory-bounded
  vector warmup so a failed load cannot be reported as success or overwrite a
  valid large snapshot with an empty index.
- Bind managed search continuation streams to their canonical database even
  when Bolt/Cypher omits `USE` and HTTP omits `database`, allowing signed qids
  to move between protocol adapters for the same authenticated or anonymous
  principal.
- Widen HNSW traversal independently of returned candidate depth, select the
  best matching chunk per owning node from that beam, and continue adaptive
  expansion until the approximate index is genuinely exhausted. This restores
  recall and requested result counts on heavily chunked corpora without
  rebuilding persisted graphs.
- Remove shared per-label count keys from explicit transactions' optimistic
  conflict sets. Transactions now accumulate label deltas locally and publish
  derived counts in commit order, so independent same-label creates and label
  changes commit concurrently without false `Transaction.Outdated` failures.
- Pack contextualized document batches into multiple Voyage requests when the
  worker batch exceeds the provider byte or input-count budget, preserving
  document order instead of retrying one locally rejected batch forever.
  Unclassified batch-local errors are now isolated while explicitly transient
  provider outages remain single requests, and batch failures are logged.
- Search a wider ANN candidate pool before collapsing chunk vectors to nodes,
  and stop storing chunk 0 twice under both the node ID and a chunk suffix.
  HNSW and compressed IVF/PQ now preserve substantially more of the exact
  node-ranking candidate set on heavily chunked corpora.
- Keep compressed IVF/PQ indexes current between rebuilds with an exact live
  mutation overlay and removal tombstones, persist that overlay atomically with
  the compressed bundle, reject it when the vector-store generation differs,
  probe an adaptive fraction of coarse lists by default, and search a bounded
  exact overflow set for vectors poorly represented by trained centroids.
- Preserve labeled-count fast paths inside explicit transactions, falling back
  to transaction-visible counting only after a node mutation is staged.
- Preserve structured multimodal batching through cache and tracing wrappers,
  preventing one provider request per image in production wrapper stacks.
- Keep transient embedding failures pending across retry exhaustion and
  restarts, apply provider-wide exponential cooldowns (including Voyage
  `Retry-After`), and avoid recursively bisecting provider-wide outages.
  Terminal failures remain parked and can be listed or explicitly requeued.
- Preserve batched embedding-free node reads through Namespaced, Async, and WAL
  storage wrappers so search filters do not decode or copy stored vectors.
- Open explicit transactions no longer retain the async flush lock. Transaction
  admission now flushes acknowledged writes and opens the MVCC snapshot under
  one short boundary, preventing concurrent `BEGIN` and count-query stalls.
- Reserve pending embedding nodes in memory across provider calls so concurrent
  workers cannot submit the same structured document twice. Batch multimodal
  documents for providers that support structured batch requests.
- Add per-search `include_properties` and `exclude_properties` response
  projections, including durable continuation pages and cache isolation;
  exclusions take precedence. Keep lexical/rerank selection independently
  controlled by `NORNICDB_SEARCH_BM25_PROPERTIES`.
- Bound Stage-2 rerank content per candidate, prefer the winning managed
  embedding passage, and use a query-centered window for lexical-only matches.
  Ranked continuations now reuse prior rerank scores instead of resubmitting
  the growing candidate prefix on every depth expansion.
- Batch pending documents across embedding-provider requests, pace requests
  instead of individual nodes, isolate rejected inputs, and park permanent
  failures without blocking the queue. Voyage contextualized
  embeddings now split oversized documents into bounded, boundary-aligned
  segments that retain provider auto-chunking; default contextualized chunks
  to 512 tokens while preserving explicit sizes; and distinguish omitted
  overlap from explicit zero.
- Match Neo4j Unicode code-point semantics for string length, slicing, and
  indexing; order computed RETURN expressions before pagination; and preserve
  bindings through `UNWIND … CREATE … SET … WITH … MATCH … CREATE` pipelines.
- Compute BM25 IDF lazily from current corpus statistics instead of refreshing
  the entire term dictionary on every node mutation, and rebuild the sorted
  prefix lexicon lazily instead of shifting it for every new term.
- Share compound top-level `UNWIND` routing between autocommit and explicit
  Bolt transactions so bindings survive multi-clause mutation pipelines.
- Reduce default in-memory vector retention by normalizing unit embeddings in
  one private copy and making HNSW reuse that immutable storage. Preserve sparse
  raw copies only where non-unit dot/euclidean semantics require them, and
  compact redundant raw data while loading legacy snapshots.
- Isolate packaged Snowball runtimes so multiple language plugins can coexist,
  quarantine unrelated broken plugins, and document Snowball v3.1.1 with the
  current `-P` compiler syntax.
- Restore Neo4j-compatible row expression and compound-clause semantics for
  chained `WITH`, `UNWIND`, `EXISTS`, `CREATE`, `MERGE`, and `SET` queries;
  missing properties now return `null`, and acknowledged async writes are
  visible when a subsequent explicit transaction begins.
- Avoid decoding chunk embeddings while applying search candidate filters and
  use a read-only mapped vector lease during file-backed HNSW construction,
  eliminating per-neighbor reads and allocations without changing the public
  owning-vector accessor.
- Log query-embedding fallback at warning level and expose a stable,
  sanitized `fallback_reason` through HTTP, native gRPC, Cypher/Bolt, MCP,
  Heimdall, and durable continuation responses.

### Added

- Restore managed Voyage multimodal embeddings for mixed text and URL/base64
  image documents and text queries. Keep Voyage schemas and limits isolated in
  the provider package, persist model-space identity, and prevent per-database
  search indexes from mixing incompatible managed spaces with equal dimensions.
- Expose llama.cpp lazy tensor loading for local embedding, reranking, and
  Heimdall models through domain-specific `*_LAZY_MODE` settings.

### Changed

- Upgrade the embedded llama.cpp library and Docker library images from the
  `b10411` nightly to the latest stable release, `v0.4.1`; align the Windows
  yzma bindings with its v0.4.1 ABI; and update local GGUF examples to the
  current non-deprecated C API.
- Add `orca` as an optional OpenAI-compatible managed-embedding and Heimdall
  provider, using the existing generic API URL, API key, model, and dimension
  settings.

## [v1.3.3] - 9/15/2026

### Added

- Publish a design RFC for pluggable Snowball stemming in BM25 indexes.
- Add signed, authorization-bound search continuation across HTTP, native gRPC,
  Cypher, and Bolt metadata, including progressive ranked retrieval, complete
  ID populations, deterministic grouped passages, bounded per-owner registry
  admission, and page-only hydration.
- Add continuation lifecycle metrics, bounded cursor admission controls, and
  protocol-specific status mappings so operators can distinguish disabled,
  saturated, expired, invalid, and wrong-scope continuation cursors.

### Fixed

- Preserve process-wide cursor lifecycle metrics and gauges when additional
  database search services attach to the shared continuation registry.
- Prevent stateful `db.retrieve` continuation START/PULL/DISCARD calls from
  using the ordinary Cypher result cache, so cursor ownership, discard,
  expiry, and invalidation checks are always enforced.
- Align no-auth anonymous HTTP and Bolt principals so a durable continuation
  cursor started through one protocol can be resumed through the other when
  authentication is disabled.
- Preserve continuation result display metadata, including canonical type,
  title, description, content preview, grouped gRPC child evidence, and
  explicit `max_results` completion labels.
- Prevent ranked continuation from treating short approximate, filtered, or
  fused batches as exhaustion. Propagate retrieval exhaustion evidence, deepen
  chunk candidates beyond one-shot limits, remove the arbitrary
  5,000-candidate engine ceiling, and report caller-selected budget limits
  explicitly instead of silently ending the stream.
- Stop ranked and `ranked_then_id` continuation when an ANN or hybrid producer
  reaches a stable bounded candidate pool, avoiding repeated equivalent
  retrieval work, integer-overflow depth expansion, and TTL-delayed failures.
- Preserve Stage-2 rerank tails and candidate-budget boundaries so reranker
  top-k limits do not silently drop otherwise eligible search results or mark
  non-exhausted collections as fully exhausted.
- Use property indexes for scalar expression-valued lookup keys, including
  forms such as `MATCH (n:Doc {id: $i + 1})`, `WHERE n.id = row.offset + 1`,
  and UNWIND-driven relationship creation that binds both endpoints by
  expression. These shapes now avoid full label scans when the expression
  evaluates to an indexable scalar.
- Bound database-manager startup memory by scanning only leaked system-record ID prefixes and streaming node/edge size reconciliation. In a cold 2,000-node persistent-store benchmark, cleanup fell from about 3.23 ms and 7.81 MB per operation to 25 us and 3.5 KB; reconciliation allocations fell about 5% without changing serialized-size accounting.
- Preserve exact cosine-vector fast-path semantics for inline node properties, filtered top-k queries, exact LIMIT results, and WITH projections ordered before RETURN.
- Skip empty k-means clusters during vector routing and load legacy vector files without query metadata when storage is empty.
- Invalidate local and Fabric query-cache entries after direct, asynchronous, replicated, edge, and bulk-prefix graph mutations while keeping Badger label counts coherent.
- Deduplicate concurrent property-free relationship MERGE operations by deriving a shared deterministic relationship identity across managed transactions.
- Execute CREATE clauses that follow one or more MERGE clauses, including multiple and comma-separated CREATE patterns, without misclassifying ON CREATE SET.
- Apply every sort key before indexed pagination, including complete primary-key ties and filtered candidates beyond the initial index window.
- Restore row bindings across mixed relationship/node MATCH products, chained and multi-hop OPTIONAL MATCH, MATCH-UNWIND-MATCH-MERGE pipelines, and null property projections.
- Expand incoming bound-end patterns in their declared direction across OPTIONAL MATCH horizons, pattern comprehensions, and COUNT subqueries while preserving node, relationship, and scalar bindings.
- Correct DISTINCT aggregation for nodes, relationships, and scalars across chained MATCH clauses, including nested expressions such as `size(collect(DISTINCT ...))`.
- Apply WHERE after an aggregating WITH in chained MATCH pipelines, preserve subsequent WITH expressions and RETURN ordering, and accelerate bound-start expansion from about 80.7 ms to 0.97 ms per benchmark operation.
- Bind every intermediate node in bound-anchor multi-hop MATCH patterns in either traversal direction, reject conflicting prior bindings, and parse each chained relationship pattern once per clause; benchmark median latency fell about 19%, bytes about 24%, and allocations about 29%.
- Honor explicitly supplied embedding CLI flags in the loaded configuration; omitted flags preserve environment/YAML values.
- Pass embedding GPU-layer choices through local model initialization and distinguish CPU-only `0` from automatic `-1` when reusing embedders.
- Preserve async node update classification across flush cleanup, retain pending-create counts after failed first writes, and report persistence-lookup failures.
- Release Badger-backed in-memory engine resources and background server graphs
  on close/stop paths used by production and tests, reducing retained memory
  from completed database/server lifecycles.
- Restore persisted vector-store reloads on Windows while preserving committed-tail recovery and append semantics.
- Repair persisted HNSW warmup, localized model-path, and vector-store error fixtures for Windows and Linux.
- Restore documentation-site builds after dependency and configuration changes.
- Complete the CLI localization catalogs for the Voyage embedding mode flag and
  its provider/API key help text.
- Match Neo4j Bolt result streaming for explicit transactions with zero-based `qid` values, independently resumable concurrent statements, latest-statement fallback, bounded `DISCARD`, and invalid-stream failure/reset behavior. Focused Apple M3 Max benchmarks reduced streaming-option parsing from about 125 ns, 339 B, and 3 allocations per operation to 13 ns with zero allocations; autocommit stream-state handling fell from about 19 ns, 48 B, and 1 allocation to 7 ns with zero allocations.
- Keep Bolt connections open after delivered retryable commit conflicts, mapping
  Badger write conflicts to the existing transient transaction status without
  forcing the client driver to reconnect before retrying.
- Unify textual search across HTTP, native gRPC, Cypher retrieval, MCP discover, and Heimdall discovery. Long queries now embed and search each chunk independently, rank the combined candidates with one deterministic outer RRF implementation, and never average chunk embeddings; explicit caller-provided vectors remain single-vector searches. On Apple M3 Max, the focused 8-chunk/800-candidate fusion benchmark improved from about 55.6 us, 79.7 KB, and 294 allocations per operation to 24.4 us, 43.0 KB, and 8 allocations, increasing throughput from about 18.0k to 41.0k operations per second; the single-chunk path remains allocation-free at about 6 ns.

## [v1.3.2] - 9/11/2026

### Security

- **Upgraded gRPC-Go to `v1.83.2`.** This includes the upstream HTTP/2
  transport fix that rejects requests missing both `:authority` and `Host`,
  preventing the crafted-request denial of service affecting xDS-enabled
  gRPC-Go servers.

- **Hardened authenticated reverse-proxy deployments.** Forwarded scheme,
  host, prefix, and client-address metadata is now accepted only from explicit
  `NORNICDB_HTTP_TRUSTED_PROXIES` IP/CIDR entries. Authenticated public HTTP can
  run behind a trusted TLS terminator, native HTTP TLS settings now reach the
  listener, and documented YAML HTTPS settings are decoded correctly.

- **Bolt disablement now removes the listener.**
  `NORNICDB_BOLT_ENABLED=false` no longer suppresses only the public-listener
  security check while still starting Bolt. Disabled Bolt is also omitted from
  discovery and startup endpoint output. Authenticated public Bolt listeners
  must enable and require native TLS with a certificate and key.

- **Added native TLS and mTLS for the shared Qdrant/Nornic gRPC listener.**
  Authenticated public gRPC endpoints now accept direct TLS with rotating
  server certificates and optional verified client certificates. Startup
  rejects incomplete TLS material, invalid client-auth modes, and public
  authenticated plaintext listeners.

- **Fixed OAuth callback identity and credential exposure.** OAuth callback
  JWTs now retain the internal user subject required by authenticated profile
  and API requests, including repeat logins for existing users. Public user
  responses no longer expose upstream OAuth access or refresh tokens stored in
  account metadata.

### Changed

- **Selective exact cosine queries now stream projected candidates.** Badger
  and namespaced storage support a projected label stream that preserves
  knowledge-policy decay visibility. Filtered cosine queries apply eligible
  pre-score predicates before scoring and retain only the exact top-k
  candidates, reducing the local 2,008-candidate regression fixture from about
  1.78 ms/op to 1.27 ms/op and from 28.2k to 24.3k allocations/op.

### Fixed

- **Container ingress settings now reach NornicDB unchanged.** Shipped Docker
  Compose variants forward auth, CORS, trusted HTTP proxies, native HTTPS, Bolt
  TLS/mTLS and WebSocket controls, Qdrant gRPC listener and request limits, and
  GraphQL tracing. Runtime images no longer shadow `NORNICDB_*` settings with
  generated CLI flags, configured listener ports are published consistently,
  and health checks follow the effective address, base path, HTTP/HTTPS mode,
  and port. GraphQL continues to share the hardened HTTP ingress rather than
  exposing a separate listener.

- **Persistent vector indexes retain query metadata after restart.** File-backed
  vector sidecars now persist node labels and named, property, and chunk vector
  associations. Restarted services can resolve property-vector queries without
  rebuilding from storage; legacy sidecars without this metadata rebuild once.

- **Filtered cosine query forms now preserve exact Cypher semantics.** Selective
  pre-`WITH` predicates and inline property patterns evaluate the complete
  candidate population when a bounded vector shortlist cannot prove exactness,
  then apply score ordering and `LIMIT`. Direct `RETURN` cosine queries now
  also honor `ORDER BY` on the computed score alias. Unfiltered, complete-small,
  and pre-warmup live-ingestion paths retain indexed execution.

## [v1.3.1] - 9/8/2026

### Security

- **Fixed a GraphQL arbitrary-Cypher authorization bypass.** `Query.cypher`
  previously allowed authenticated read-only users to execute data-changing
  statements because write checks depended on the GraphQL operation type.
  Top-level and nested Cypher execution now enforce canonical read, write,
  schema, and admin requirements against the caller's effective access for the
  selected database. Database aliases and `USE`/Fabric targets are resolved
  against the request's database scope and authorized before storage routing.
  Reported by Sevban Dönmez (`jankesec`).

### Added

- **Editable knowledge-policy control plane.** Decay bindings and promotion
  policies now support atomic `ALTER ... FOR ... APPLY { ... }` replacement.
  Knowledge-policy catalog procedures expose canonical `Apply` bodies for
  lossless editing. The admin UI now provides inline ui-grid text and numeric
  editors, constrained selects, and enablement toggles for policy targets,
  apply directives, and profile settings, with visual validation before
  submission. Saves are serialized, accessible popup notifications report the
  result, and authoritative policy state is reloaded after both successful and
  failed updates.

### Changed

- **Performance documentation now uses current, workload-scoped evidence.**
  Cross-system claims reference the reproducible Northwind comparison and BEIR
  SciFact retrieval evaluation, report correctness alongside latency,
  throughput, resource use, and retrieval quality, and distinguish measured
  configurations from general product claims.

### Fixed

- **Relationship updates cannot overwrite peer writes published after validation.**
  Native conflict detection remains enabled in high-performance mode, and
  committed edge targets now join the native transaction's conflict-read set.
  A late peer update or deletion causes the stale writer to return the existing
  transient conflict error instead of losing newer properties or resurrecting
  a deleted relationship.

- **Transaction snapshot reads no longer admit unpublished MVCC reservations.**
  A peer could reserve a sequence, let a reader enumerate an existing edge,
  then publish its deletion at that same sequence. Snapshot lookups now share
  one pinned read-only Badger transaction, and write admission compares physical
  publication revisions as well as logical versions. The conflicting write
  keeps the existing transient error contract without serializing transactions.

## [v1.3.0] - 9/5/2026

### Security

- **Fixed an authorization bypass in the Neo4j-compatible HTTP transaction
  API.** An authenticated user with read-only database access could previously
  execute data-changing compound Cypher statements because HTTP authorization
  classified statements by their leading keyword. Autocommit and explicit
  transaction open, execute, and commit paths now use the canonical Cypher
  permission analysis used by Bolt. Registered procedure modes and nested
  statements also inherit the caller's read, write, schema, and admin
  permissions. Operators should upgrade to `v1.3.0`. Reported by Sevban Dönmez
  (`jankesec`).
- **Updated Browserslist to `4.28.8`.** The UI dependency is pinned to the
  patched release rather than accepting an older transitive resolution.

### Added

- **Added opt-in `failClosed` for `db.retrieve`.** `failClosed: true`
  (alias `fail_closed`) requires a usable numeric query embedding and
  disables strategy fallback, including BM25-only search, without changing
  ranking defaults. Callers that need deterministic RRF or candidate depth
  still pass those fields explicitly. In fail-closed mode, non-finite,
  out-of-range, or non-integral count policy values error (including
  `rerankTopK` / `rerankMinScore`), supplied embedding elements must be
  numeric types, and embedder failures wrap
  the underlying cause so operators can distinguish a disabled embedder,
  timeout, empty output, or a string passed as `embedding`. Without the
  flag, empty embeddings still fall back to BM25. `fallbackEnabled: false`
  also no longer silently switches empty-embedding requests to BM25-only
  search.

- **Added production localization across user-facing commands, protocols,
  errors, and runtime logs.** Immutable embedded `en-US`, `es-ES`, and `en-XA`
  pseudo-locale catalogs support BCP 47 language negotiation from CLI options,
  `NORNICDB_LANGUAGE`, YAML, operating-system preferences, request context,
  HTTP `Accept-Language`, gRPC metadata, and Bolt session metadata. Localized
  boundaries now cover the NornicDB and admin CLIs, HTTP and GraphQL services,
  MCP JSON-RPC, Bolt, Nornic and Qdrant gRPC, Heimdall, authentication, Cypher,
  storage, search, replication, multi-database operations, retention, and core
  database errors. Typed descriptors preserve wrapped causes, sentinels,
  protocol status codes, exit codes, and machine-readable configuration keys.
  Stable structured event IDs keep logs queryable independently of rendered
  prose, while missing packs or entries fall back deterministically to English
  with bounded warnings. Catalog validation checks canonical language tags,
  duplicate and unknown IDs, plural forms, and template placeholders in CI
  without requiring localization inventory CSV files at runtime.

### Changed

- **Made database-scoped settings explicit, canonical, and operationally
  verifiable without changing unrestricted defaults.** One typed registry now
  drives validation, resolution, admin metadata, and bounded `SHOW SETTING[S]`
  output. Settings that overlap Neo4j use the matching Neo4j namespace;
  NornicDB extensions use `db.nornic.*`. Canonical dotted keys and their
  `NORNICDB_*` alternatives are both accepted in YAML and API input, normalized
  before persistence, and resolved in built-in, global YAML/environment,
  explicit process/CLI, then per-database override order. Every dynamic setting
  names a concrete applicator: embedding, search-index, and reranker changes
  rebuild that database's search service, while search-result cache capacity
  and TTL mutate the live cache in place. Other settings persist immediately,
  retain the current effective value, and report `pendingRestart` until the next
  process start; no unsupported database-only restart level is advertised.
  Restart persistence is covered across an actual Badger close/reopen, and the
  registry rejects settings that claim hot reload without an implementation.
  Badger low-memory mode and existing durability controls now reach their
  storage constructors.
- **Automatic WAL compaction now writes atomic, checksummed streaming
  snapshots.** Recovery detects and incrementally reads the framed format while
  retaining compatibility with existing JSON snapshots.
- **Hardened multi-database isolation and deployment defaults.** Manager-owned
  storage/query limits cover protocol and background inference paths, MCP and
  Bolt enforce database scope/admission, and startup rejects wildcard CORS,
  public plaintext listeners, and empty credentials when authentication is
  enabled, regardless of environment. The documented initial `admin` / `password`
  credentials remain supported for local bootstrap and emit a warning until
  changed. Explicit no-auth startup remains supported in every environment.
  Container images and maintained Compose examples retain their
  authentication-disabled compatibility default, and the entrypoint emits a
  high-severity structured event whenever it is selected.
- **BM25 V2 now defaults to exact, language-neutral Unicode retrieval.** Text
  is normalized with NFKC and Unicode case folding without default English
  stopwords or stemming. Bounded prefix matching remains available through
  `NORNICDB_BM25_PREFIX_MAX_EXPANSIONS`, but is disabled by default. Query-plan
  caching is race-safe, equal scores use stable document-ID ordering, and
  configured BM25 property projections are recorded with the analyzer in
  persisted build settings so incompatible indexes rebuild automatically.
  `NORNICDB_SEARCH_BM25_PROPERTIES` provides the property allowlist, while the
  BEIR benchmark now indexes only `title` and `text`. On the official 300-query
  SciFact run, nDCG@10 improved from `0.59974` to `0.66345` and Recall@10 from
  `0.74200` to `0.78761`. Ten-run in-memory benchmarks measured about 67% lower
  common-query latency and 85% fewer allocations than the previous 32-prefix
  default.
- **Vector search storage now uses fixed-stride file-backed records.** Direct
  ordinal offsets replace variable-length record scans, with atomic metadata
  checkpoints, uncommitted-tail recovery, ordinal-based compaction, and batched
  candidate scoring. Vector storage selection supports `auto`, `memory`, and
  `disk`, with independent BM25, vector, and metadata byte ceilings enforced
  during writes and startup index builds.
- **Hybrid retrieval now parallelizes reciprocal-rank fusion and uses bounded
  adaptive IVF-PQ overfetch.** Deterministic policy controls cover candidate
  depth, RRF weights, score thresholds, fallback behavior, and property
  filters without changing default ranking behavior.
- **Refreshed supported build and application dependencies.** Container builds
  use Go `1.27.1`; UI packages, Go modules, and associated lock files were
  updated, including UI Grid `5.0.1`, Lucide React `1.37.0`, and React Router
  DOM `7.18.3`.

### Fixed

- **Local browser authentication now works over loopback HTTP without weakening
  HTTPS deployments.** Session cookies remain `HttpOnly` and `SameSite=Lax`;
  the `Secure` attribute is enabled for direct TLS and TLS-terminating proxies
  that report `X-Forwarded-Proto: https`, and omitted for direct HTTP such as
  `http://localhost`.
- **Initial administrator bootstrap is idempotent and preserves changed
  credentials.** The documented default password is accepted only for initial
  creation with a warning, credentials are stored as salted bcrypt hashes, and
  subsequent startups never overwrite a password changed through the console.
- **Corruption recovery now uses bounded memory.** Snapshot records stream into
  a fresh Badger database in fixed-size batches and WAL entries replay
  incrementally. Failed recovery preserves source data, records a recovery
  manifest, and does not reopen a partial rebuild.
- **Headless mode now disables the complete browser-only HTTP surface.** The
  GraphQL Playground is no longer registered in headless mode, while the
  authenticated GraphQL API and other core APIs remain available.

## [v1.2.3] - 8/20/2026

### Added

- **Heimdall can now use LiteLLM as a chat provider.** This adds LiteLLM
  provider configuration and incorporates review feedback for reliable
  provider initialization and request handling.
- **Added a reproducible BEIR retrieval-recall benchmark with recorded SciFact
  results.** Using the official 300 test qrels and `bge-m3:latest` at 1,024
  dimensions:

  | Retrieval profile                        | Recall@100 | nDCG@10 |
  | ---------------------------------------- | ---------: | ------: |
  | BM25 V2                                  |    0.88422 | 0.59974 |
  | Accurate HNSW, equal RRF weights         |    0.93767 | 0.65534 |
  | Exact CPU brute force, equal RRF weights |    0.94433 | 0.67932 |

  Native BGE-M3 reranking over the same candidates was measured:

  | Profile                            | Recall@100 |  nDCG@10 |   MRR@10 |  MAP@100 |
  | ---------------------------------- | ---------: | -------: | -------: | -------: |
  | Exact equal RRF, no reranker       |    0.93563 |  0.67043 |  0.64404 |  0.63486 |
  | Exact equal RRF with native BGE-M3 |    0.93563 |  0.72292 |  0.69447 |  0.69215 |
  | Absolute change                    |    0.00000 | +0.05248 | +0.05042 | +0.05729 |

  Reranking preserves Recall@100 because it reorders the same candidates.
  These are configuration-specific measurements, not leaderboard claims.

### Changed

- **Updated llama.cpp to b10411.** The llama integration now also accepts
  `LLAMA_LOAD_MODE_MMAP` for configuring model loading.
- **Restored configurable local and remote reranking.** GGUF rerankers support
  rank pooling and classifier output dimensions, query-document pairs use model
  templates or separator tokens, invalid non-scalar outputs are rejected, and
  pooling, attention, context, flash-attention, and provider settings remain
  configurable across local, Ollama, OpenAI, and HTTP providers.
- **Improved hybrid retrieval recall and oversized Ollama embedding handling.**
  Hybrid retrieval uses equal RRF weights across query lengths, and oversized
  Ollama embedding input is chunked through the shared chunker before provider
  evaluation.

### Fixed

- **Bolt explicit transactions now enforce the client-configured lifetime and
  own one cleanup attempt on every terminal path through the database-manager or
  per-connection `TransactionalExecutor` path.** Per-connection executors come
  from `NewWithDatabaseManager` or a `SessionExecutorFactory` that returns a
  distinct `TransactionalExecutor` for every connection. A directly supplied
  `TransactionalExecutor` remains supported only with `MaxConnections: 1` and
  is quarantined after any cleanup failure or uncertain commit failure.
  Multi-connection servers now reject `BEGIN` for a shared raw executor;
  integrations must migrate to a factory. Plain `QueryExecutor` servers retain their
  documented per-`RUN` auto-commit behavior. `BEGIN` validates
  `tx_timeout` as a PackStream long or `null` before allocating a storage
  transaction. Matching Neo4j 5.26, missing, `null`, zero, and negative values
  disable the client deadline, while huge positive values saturate instead of
  failing. A positive lifetime starts when validated `BEGIN` reaches backend
  allocation, so slow allocation consumes the deadline; storage acceptance
  still receives `BEGIN` success before timeout failure on the next operation. Expiry
  cancels an active `RUN`; expiry during an admitted deferred result flush is
  likewise handed to that operation. The session lifecycle then rolls back
  once after the operation releases transaction ownership, before responding,
  without polling an adapter lock or overlapping custom executors. Cleanup uses
  an uncancelled five-second
  request context, while a backend that ignores context remains synchronously
  owned instead of being abandoned. It
  returns Neo4j's transaction-timeout status instead of allowing a later
  `COMMIT`. `RESET`, `ROLLBACK`, `GOODBYE`, and connection loss use the same
  exactly-once rollback arbitration, including persistent Badger/WAL-backed
  transactions. Successful cleanup releases storage ownership; cleanup errors,
  panics, and uncertain commit outcomes fail the connection closed rather than
  claiming release or allowing unsafe reuse. Timeout responses wait for owned
  cleanup, deferred explicit `PULL`/`DISCARD` flush errors require `RESET`, and
  every terminal path discards pending result/flush state so only
  `CommitTransaction` owns commit durability.
- **Empty Cypher deletes no longer perform unnecessary commit work.**
- **Heimdall watcher execution again acquires its pre-execution mutex.**
- **`WITH`-attached Cypher predicates now evaluate label tests and function
  calls correctly.** Label conjunctions, boolean combinations, function calls,
  and null predicates are evaluated against the bound row rather than silently
  passing through or resolving function operands incorrectly.
- **Cypher now preserves bindings across aggregate, traversal, and subquery
  paths.** Correlated relationship matches retain rows for `collect(DISTINCT
...)`; list subscripts preserve node bindings through a subsequent `WITH`;
  relationship list properties work with `IN`; compound multi-hop patterns use
  previously bound anchors; and correlated `EXISTS` / `NOT EXISTS` evaluate
  inner predicates with their outer bindings.

## [v1.2.2] - 8/6/2026

### Security

- **Bolt now authorizes registered procedures by their declared mode.**
  A caller with only `read` permission could previously invoke a `WRITE`
  procedure when its mutation was supplied dynamically, because Bolt classified
  only outer-query keywords. `WRITE`, `SCHEMA`, `ADMIN`, and `DBMS` procedures
  now require their corresponding entitlements before execution. Dynamic nested
  statements inherit the invoking caller's permissions, closing the same bypass
  for parameterized APOC execution in both autocommit and explicit transactions.
- **Bolt rejects malformed PackStream lists before allocating their declared
  size.** `LIST8`, `LIST16`, and `LIST32` headers are validated against the
  remaining payload, preventing unauthenticated peers from using an oversized
  list declaration during `HELLO` decoding to request an attacker-controlled
  memory allocation.
- **Updated AWS SDK dependencies for published security advisories.**

### Fixed

- **Relationship `MERGE` now includes properties from the pattern in its
  identity.**
  NornicDB previously matched relationships by start node, end node, and type
  only. Two assertions such as `[:BUILT_FROM {scope_id: ...}]` between the
  same nodes therefore collapsed into one relationship, and deleting one
  scope could remove the other scope's evidence. Plain and `UNWIND` relationship
  merges now match the complete property pattern. Concurrent writers of the
  same property identity use one deterministic storage key and converge after
  the existing transient-conflict retry, while different identities remain
  independent.
- **Remote relationship `MERGE` now converges on the deterministic edge ID.**
  Remote storage previously translated edge creation to Cypher `CREATE`, which
  could insert duplicate relationships when property-aware `MERGE` retries
  targeted the same generated identity. ID-bearing remote edges now use an
  identity-bearing relationship `MERGE`; legacy empty-ID edge creation retains
  its existing `CREATE` behavior.
- **Empty property maps in relationship `MERGE` patterns are accepted.**
  `MERGE (a)-[:TYPE {}]->(b)` now has the same behavior as an unqualified
  relationship pattern instead of failing parser validation.
- **Bolt's committed-write cache now invalidates from the transaction's
  authoritative operation count.** This prevents a query result cached before
  a committed transaction from being reused after that transaction has changed
  graph state, including writes executed through paths that are not reliably
  identified by outer-query keyword scanning.

## [v1.2.1] - 7/31/2026

### Fixed

- **Cypher `WHERE ... LIMIT` now preserves predicate semantics on non-streaming
  storage wrappers.**
  The MATCH fast path could mark a compilable predicate as already evaluated,
  then fall back to a non-streaming node scan that never applied it. This made
  predicates such as `n.content CONTAINS "safe to delete"` return unrelated
  rows when a `LIMIT` was present. The fallback now applies the full WHERE
  predicate before limiting results, restoring Neo4j's exact-substring
  semantics for multi-word `CONTAINS` and preventing unsafe false-positive
  matches from reaching downstream mutations.
- **MCP `discover` results now use one bounded relevance scale and are ordered
  by the returned `similarity` value.**
  Cross-chunk RRF previously controlled result order while `similarity` exposed
  a mixture of cosine and raw BM25 values, so an exact lexical match could carry
  a score such as `49.09` below unrelated `0.x` results. Vector-backed hits now
  retain their cosine similarity through stage-2 reranking, lexical-only scores
  are monotonically normalized to `[0,1]`, and final results are sorted by that
  same client-visible value. The `min_similarity` tool schema now documents and
  applies the normalized relevance contract.
- **New property-key dictionary entries are now durable before nodes and
  relationships can reference them.**
  Property-key metadata was previously persisted in a best-effort transaction
  after the entity commit, allowing a cleanly acknowledged write to leave an
  unreopenable store if that metadata write failed. New dictionary tokens are
  now persisted before entity records commit, persistence errors abort the
  write, and failed allocations are staged again on retry. This prevents
  startup failures such as `property key id N not in dictionary` after storing
  a previously unseen property name.
- **Automatic snapshot and WAL recovery now works when the data directory is a
  container bind-mount root.**
  Linux rejects attempts to rename a mount point with `EBUSY`, which previously
  trapped standard `-v nornicdb-data:/data` deployments in a restart loop after
  recovery replay had already succeeded. Auto-recovery now falls back to moving
  the corrupted store's children into a hidden forensic directory within the
  mount, then rebuilds the recovered Badger store at the original mount root.
- **OAuth browser flows now reject unsafe callback URLs and issue secure
  authentication cookies.**
  The local OAuth provider validates callback URLs both before rendering
  consent and before redirecting, rejecting external hosts, non-HTTP(S)
  schemes, embedded user information, and fragments. Browser authentication
  cookies, including sessions created through Basic authentication, are now
  marked `Secure`, and the OAuth test harness registers callback URLs
  explicitly instead of accepting arbitrary redirect destinations.
- **Persistence operations are now confined to their configured filesystem
  roots.**
  Search metadata and indexes, vector stores, build snapshots, Badger and JSON
  backups, and APOC exports now use rooted filesystem capabilities instead of
  resolving caller-influenced paths and then opening them by absolute path.
  Non-canonical and traversal paths are rejected at the operation boundary,
  database names must be a single path component before search artifacts are
  created or removed, and atomic replacement and cleanup remain inside the
  configured root.
- **Untrusted sizes and integer conversions can no longer wrap into unsafe
  allocations.**
  Added checked conversion and allocation helpers across Cypher execution,
  traversal, FastRP, search and vector persistence, storage, temporal indexes,
  GraphQL, GPU backends, and protocol adapters. User-controlled `LIMIT` and
  dimension values are no longer used as unchecked capacity hints, serialized
  vector sizes are validated before allocation, and lossy GPU/HNSW conversions
  now fail instead of truncating or wrapping.
- **Credentials and other sensitive values are no longer exposed through
  routine logs or command output.**
  Authentication, OAuth, Bolt, storage, search, replication, Heimdall, and the
  macOS menu-bar paths now omit or redact passwords, API keys, JWTs, query
  parameters, record contents, and other secret-bearing values. CLI startup
  output also avoids echoing credentials supplied through flags or connection
  strings.
- **Security-sensitive cache and composite-key hashes now use keyed SHA-256.**
  Authentication cache keys and storage composite-key indexes no longer rely
  on weaker non-cryptographic hashing, reducing collision and
  hash-manipulation risk while preserving deterministic lookup within a
  running process.
- **Swagger UI bootstrap values are now rendered through safe structured
  encoding.**
  Configured OpenAPI and OAuth values are no longer interpolated directly into
  executable HTML/JavaScript, preventing crafted configuration values from
  breaking out of their intended context.
- **The macOS file indexer now treats ignore rules as glob patterns without
  compiling caller-provided regular expressions.**
  Direct glob matching removes regex-injection and pathological-expression
  behavior while preserving the intended ignore-file semantics; related
  menu-bar logging also no longer prints JWT or API-key details.
- **GitHub Actions workflows now use least-privilege token permissions.**
  Default workflow permissions are read-only, with cache write access granted
  only to the image-build jobs that require it.
- **APOC remote URL loads are now denied by default, and internal Cypher rewrites now reuse the shared escaped-literal path.**
  `apoc.load.json`, `apoc.load.jsonArray`, `apoc.load.csv`, and
  `apoc.import.json` no longer issue arbitrary outbound HTTP(S) fetches unless
  operators explicitly enable `allow_remote_url_access` or
  `NORNICDB_APOC_SECURITY_ALLOW_REMOTE_URL_ACCESS`, and explicitly allow the
  destination host. The remote fetch path now uses a hardened HTTP client with
  redirects disabled and rejects hosts that resolve to loopback, private,
  link-local, multicast, or unspecified addresses. Separately, the
  `WITH`/subquery/CALL rewrite paths now route string and map literal rendering
  through the shared escaped Cypher literal helpers instead of ad hoc quoting,
  closing several executable query interpolation sinks.
- **Updating a relationship a peer transaction committed after this
  transaction began is now a retryable transient conflict instead of a hard
  "not found" error.**
  Inside an explicit transaction, `MERGE` resolves an existing relationship
  through a latest-committed lookup, but the property update read the same
  edge through the transaction's begin-time snapshot. When a peer session
  MERGEd the same relationship with different property values and committed
  after the transaction began, the edge was found but not updatable, and
  `MERGE ... SET` (both the plain and `UNWIND` batch forms) failed with
  "not found", surfaced over Bolt as the non-retryable
  `Neo.ClientError.Statement.SyntaxError`. Neo4j succeeds on this exact
  interleaving (its `MERGE` blocks on the relationship lock, re-reads, and
  applies the `SET`), so drivers' managed-transaction retry never engages on
  the NornicDB error. The storage layer now classifies a snapshot-invisible
  but live edge as the existing conflict shape
  (`conflict: edge <id> changed after transaction start` →
  `Neo.TransientError.Transaction.Outdated`) already used for the same race
  at commit time, so managed transactions (`session.ExecuteWrite`) retry on
  a fresh snapshot and converge to one relationship with the retrying
  writer's values. The reclassification is tombstone-aware: an edge the peer
  actually deleted still reports "not found", and snapshot-isolated reads
  are unchanged.

## [v1.2.0] - 7/27/2026

### Changed

- **APOC local file permissions now use separate import and export toggles.**
  Added distinct APOC security controls for local file reads and writes so
  operators can allow import/load procedures without implicitly allowing export
  sinks, or vice versa. `allow_file_access` remains supported as a legacy
  shorthand that enables both directions, while the preferred configuration is
  `allow_import_file_access` plus `allow_export_file_access`. The APOC config
  docs, environment-variable reference, and sample YAML now reflect the split
  settings and the Neo4j-style `file_access_root` behavior.
- **The UI dependency graph now pins a patched React Router core release.**
  The UI now overrides the transitive `react-router` dependency to the patched
  `8.3.0` line while `react-router-dom` remains on its current published
  release. This clears the known vulnerable router core without requiring a
  breaking application-level routing refactor.

### Fixed

- **Authentication is now enabled by default, and omitted YAML auth settings no
  longer downgrade the secure default.**
  New default deployments now require authentication unless it is explicitly
  disabled. Configuration loading also preserves the secure default when
  `auth.enabled` is omitted from YAML, while still honoring explicit `true` and
  `false` values and the final CLI override path.

- **APOC local file reads now honor explicit security gates and a rooted
  import/export directory policy.**
  `apoc.load.json`, `apoc.load.jsonArray`, `apoc.load.csv`, and
  `apoc.import.json` previously accepted caller-controlled local file paths and
  opened them directly. Local APOC reads are now denied by default, validate
  `file:` URL shape, and when `file_access_root` is configured, normalize and
  rebase local file paths under that root to prevent absolute-path and
  traversal-based file disclosure.
- **APOC export procedures no longer write directly to arbitrary caller-supplied
  paths.**
  `apoc.export.json.all`, `apoc.export.json.query`, `apoc.export.csv.all`, and
  `apoc.export.csv.query` now route local file destinations through the same
  validated path-resolution policy as APOC imports. This closes arbitrary local
  file write and traversal paths by requiring explicit export file access and,
  when configured, constraining writes to the configured `file_access_root`.
- **APOC file-access root configuration now loads independently of the legacy
  combined file-access flag.**
  `NORNICDB_APOC_SECURITY_FILE_ACCESS_ROOT` was previously only honored when
  the combined `ALLOW_FILE_ACCESS` env var was also set. The root path now
  loads independently from environment variables and YAML, so deployments can
  preconfigure a restricted local-file root without relying on legacy flag
  ordering.

## [v1.1.12] - 7/26/2026

### Added

- **Knowledge-policy architecture documentation.**
  Added end-to-end scoring-pipeline and visibility-layer guides covering policy
  evaluation, score composition, temporal decay, access decisions, caching,
  observability, and integration with NornicDB's storage and query layers.
- **Remote-provider-only Heimdall plugin builds.**
  Heimdall plugins that use remote providers such as OpenAI or Ollama can now be
  built without the local GGUF runtime by using the `nolocalllm` build tag. The
  built-in watcher plugin exposes this through
  `make plugin-heimdall-watcher-remote` or
  `make plugin-heimdall-watcher NOLOCALLLM=1`, with matching deployment and Go
  plugin ABI guidance in the documentation.

### Changed

- **Updated supported runtimes and dependencies.**
  Upgraded the bundled llama.cpp runtime from `b9835` to `b10069`, refreshed Go
  dependencies including BadgerDB `v4.9.4`, Prometheus client `v1.24.0`, gRPC
  `v1.82.1`, and `golang.org/x` modules, and updated UI dependencies including
  React `19.2.8`, Lucide React `1.26.0`, Three.js `0.185.1`, Tailwind CSS
  `4.3.3`, and TypeScript `7.0.2`. Build scripts and container images now use
  the matching runtime versions.

### Fixed

- **Explicit `auth.enabled` values in YAML configuration now take precedence.**
  An `auth.enabled: false` setting was previously indistinguishable from an
  omitted value and could leave authentication enabled by defaults or other
  configuration sources. Explicit `true` and `false` values are now both
  honored, while the `--no-auth` startup flag remains the final override.
- **Heimdall native tool-calling follow-up requests now preserve empty assistant
  content.** OpenAI-compatible and Ollama request payloads now serialize
  `content: ""` for assistant messages containing tool calls instead of
  omitting the field, preventing second-round HTTP 400 responses from providers
  that require it. Plugin load failures caused by a mismatched Go package build
  now also report the host toolchain and build settings that must match.
- **Large disjoint UNIQUE-constrained write batches no longer serialize on
  hash-lock collisions.**
  Replaced the fixed 256-stripe commit-lock table with an active,
  reference-counted exact-value registry. Transactions touching the same
  `(label, property, value)` still serialize through validation, Badger commit,
  and unique-cache publication, while disjoint batches commit concurrently.
  Registry-assigned ordering prevents AB-BA deadlocks, entries expire after the
  last holder or waiter, and non-reflexive values such as NaN cannot leak lock
  entries.

- **WHERE relationship-existence predicates now recognize bracket-less and
  undirected patterns, and bare `COUNT`/`EXISTS` subquery bodies.**
  `WHERE (n)--()`, `WHERE (n)-->()`, `WHERE (n)<--()`, and the bracketed
  undirected form `WHERE (n)-[r]-()` previously fell through to the
  relationship-pattern gate's default branch, which treats an unrecognized
  expression as `true` -- so `WHERE NOT (n)--()` matched nothing and
  `WHERE (n)--()` was always true, regardless of the graph's actual shape.
  Separately, `COUNT { (n)--() }` and `EXISTS { (n)--() }` required their
  subquery body to start with `MATCH`, so a bare (unprefixed) body always
  returned `0` / `false`. Both gates now recognize the full range of
  bracket-less and undirected existence patterns.
- **Non-DETACH `DELETE` of a node that still has relationships now errors
  instead of silently cascade-deleting its edges (behavior change).**
  `MATCH (n) DELETE n` previously called the storage engine's
  `DeleteNode` unconditionally, which cascade-deletes every adjacent edge --
  so a plain `DELETE` on a connected node quietly removed its relationships
  too, diverging from openCypher/Neo4j semantics. `DELETE` now validates that
  every node in the deletion plan has no relationships left outside the
  statement's own edge deletions _before_ mutating anything (so a multi-row
  `DELETE` is judged as a whole, not partially applied), and errors with the
  same "still has relationships" wording Neo4j uses. Deleting a node together
  with its own edge in one statement (`DELETE a, r`) still works, since the
  edge being removed no longer counts as residual. Existing callers relying on
  the old silent cascade must switch to `DETACH DELETE`.
- **An `OPTIONAL MATCH`-bound relationship variable resolved to `nil` inside
  `DELETE`/`SET`/`REMOVE`'s internal match probes, even when the `OPTIONAL
MATCH` genuinely matched.** `executeDelete`, `executeSet`, and
  `executeRemove` each build an internal
  `MATCH ... OPTIONAL MATCH (a)-[r:TYPE]->(b) RETURN <vars>` probe and execute
  it via the low-level match path instead of the dispatcher that normally
  detects `OPTIONAL MATCH`. That low-level path located the relationship
  bracket by scanning forward from the character right after the first node
  group's closing paren, an assumption the embedded `OPTIONAL MATCH (n)` text
  broke: the corrupted substring handed to the relationship-pattern parser no
  longer started with `[`, so the bound variable, type, and properties were
  silently dropped. A relationship pattern embedded after `OPTIONAL MATCH` is
  now routed through the same compound-match handler the top-level dispatcher
  already uses, so the relationship variable resolves to the real edge.
- **`REMOVE` did not support relationship variables at all.** `REMOVE r.prop`
  silently no-op'd (it only inspected `*storage.Node` values in the matched
  rows) and, independent of that gap, a `REMOVE` query returning more than one
  node variable emitted one duplicated result row per node instead of one row
  per match. `REMOVE` now removes properties from relationship variables the
  same way `SET` already does, and its `RETURN` handling builds exactly one
  row per matched row regardless of how many node/relationship variables are
  in scope. The same fix applies to a chained `SET ... REMOVE ...` clause in a
  single statement.
- **Traversal-seeded `OPTIONAL MATCH` projections are now evaluated instead of
  echoed as literal expression text.**
  A read query whose primary `MATCH` contains a relationship pattern followed
  by one or more trailing `OPTIONAL MATCH` clauses (no intervening `WITH`)
  previously resolved its `RETURN` items with a string resolver that only
  understood `var.prop` and bare variables. Every other expression came back
  as its own source text: `RETURN type(rel)` returned the literal string
  `"type(rel)"`, `coalesce(...)`/`labels(...)`/`head(...)` returned their
  source text, aggregates like `count(f)` returned the string `"count(f)"`,
  the primary MATCH's relationship variable was dropped entirely (so
  `rel.weight` returned `"rel.weight"`), chained second-level `OPTIONAL MATCH`
  clauses were silently swallowed (their bindings projected as literal text),
  and per-clause `WHERE` predicates were ignored. The path now executes the
  seed `MATCH` with relationship variables bound, left-outer joins every
  chained `OPTIONAL MATCH` clause in either direction (seeding from whichever
  endpoint is bound), evaluates projections through the real expression
  evaluator (with a fast path for plain `var.prop`/bare-variable items),
  routes aggregate projections through implicit-grouping aggregation with
  Cypher null semantics, and applies `ORDER BY`/`SKIP`/`LIMIT`. The clause
  semantics mirror Neo4j's runtime operators: a connected single-hop clause
  behaves like `OptionalExpandAll` (null seeds propagate null bindings), and
  every other shape — a disconnected pattern sharing no variable with earlier
  clauses, a single-node pattern, a multi-hop chain, or a pre-bound
  relationship variable — is evaluated with `Apply` + `Optional` semantics:
  matches extend the row, and a row with no match is preserved once with
  newly-introduced variables bound to null. No valid shape is rejected.
  Aggregation follows Neo4j's model end to end: implicit grouping by the
  non-aggregate items, identity values over empty ungrouped input, `stdev`/
  `stdevp` per Neo4j's `StdevFunction`, and `RETURN` items that contain
  aggregates inside larger expressions (e.g. `count(x) + 1`,
  `coalesce(sum(w), 0)`) are isolated and substituted exactly like Neo4j's
  `isolateAggregation` rewrite.
- **Bolt explicit transactions now bind top-level `UNWIND` rows before
  routing to mutation handlers.**
  `session.ExecuteWrite` queries shaped as `UNWIND ... MATCH ... DELETE`
  previously routed directly to the delete handler before the UNWIND variable
  was bound, returned success with zero delete counters, and left matching
  relationships intact. The same substring-based routing also intercepted
  `UNWIND ... MATCH ... SET` and `UNWIND ... MATCH ... REMOVE` in explicit
  transactions and sent them to `executeSet` / `executeRemove` without binding
  the UNWIND variable. Explicit transactions now use the same UNWIND-first
  dispatch order as autocommit for DELETE, DETACH DELETE, SET, and REMOVE, and
  aggregate per-row mutation counters (nodes/relationships created/deleted,
  properties set, labels added) into Bolt result summaries so downstream
  clients observe accurate counters.

## [v1.1.11] - 7/9/2026

### Added

- **GPU-accelerated HNSW construction on CUDA and Vulkan.**
  New `pkg/search/hnsw_build_cuda.go` and `hnsw_build_vulkan.go` add optional
  GPU build backends for HNSW graph construction, with matching stubs for
  builds without CUDA/Vulkan support. `pkg/gpu/cuda/cuda_bridge.go` gains the
  CUDA bridge functions; `pkg/gpu/vulkan/compute.go` adds a rewritten Vulkan
  compute pipeline with dedicated shaders (`hnsw_build_cosine.comp`,
  `hnsw_build_topk_rows.comp` and their compiled SPIR-V). Falls back to CPU
  build when GPU backends are unavailable. Follow-up commit tightens Vulkan
  shader dispatch/binding performance (`perf(hnsw): optimize vulkan`).
- **Adjacency snapshot-isolation API for storage-backed graph reads.**
  Added a new adjacency snapshot-isolation path across `pkg/storage` and
  `pkg/cypher` so traversal and delete-adjacent reads resolve visible edges
  against the correct MVCC view instead of relying on coarser snapshot
  behavior. This also threads through namespaced and WAL-wrapped engines and
  adds focused regression coverage in storage and server graph tests.

### Fixed

- **Multi-MATCH relationship variable bound in a later clause was silently
  dropped.**
  `MATCH (s) WHERE s.uid IN $u MATCH (s)-[rel]->() WHERE
rel.evidence_source = $e DELETE rel` deleted zero edges instead of the
  matching set, and the same shape used as a read (`RETURN count(rel)`,
  `RETURN rel`, `RETURN rel.prop`, `elementId(rel)`) silently returned
  zero/nil for the relationship column while node columns in the same query
  resolved correctly. Root cause: `pkg/cypher/match_multi.go`'s multi-match
  binding row (`type binding map[string]*storage.Node`) can only hold node
  values, so `executeFirstMatch`/`executeChainedMatch` never stored the
  relationship a clause's pattern bound, even though the `PathResult`
  computed by the traversal already carried it. Kept `binding` itself
  unchanged (a `map[string]*storage.Node` value-typed literal is
  constructed/indexed directly by ~10 existing binding-where test files) and
  instead threaded a parallel, index-aligned `map[string]*storage.Edge` per
  row through `executeFirstMatch`, `executeChainedMatch`, a new
  `filterBindingsByWhereWithRels` (relationship-aware WHERE filtering that
  reuses the unchanged node-only WHERE compiler via a read-only
  `bindingWithRelView` property adapter), and `resolveBindingExpr`/
  `resolveBindingItem`. Also fixed a related gap where `executeMultiMatch`
  never applied SKIP/LIMIT despite a comment claiming it did. Added
  `pkg/cypher/multi_match_relationship_binding_bug_test.go`
  (`TestBug_MultiMatchRelationshipBindingLost` + `_Variations`,
  `TestMergeRelBindings`, `TestBindingWithRelView`,
  `TestResolveBindingExprUnboundVariable`). Follow-up fixes now also restore
  `MATCH ... WITH ... MATCH ... RETURN` and `... DELETE rel` pipeline shapes
  by delegating valid chained pipeline forms through the general pipeline
  executor, preserving row-bound node/relationship context across later MATCH
  clauses, and trimming trailing `ORDER BY` / `SKIP` / `LIMIT` correctly in
  pipeline RETURN projection.
- **`CREATE ... WITH ...` query routing now distinguishes missing behavior from
  invalid syntax.**
  Valid `CREATE ... WITH ... RETURN`, `CREATE ... WITH ... MATCH ... RETURN`,
  and related pipeline/fallback shapes now execute instead of failing as
  generically unsupported, while malformed tails now surface deterministic
  invalid-query errors and correctly roll back implicit single-statement
  transactions. This reuses the existing multiple-create executor as a strict
  fallback after pipeline routing and adds regression coverage for the rollback
  case.
- **Cypher map keys containing `:` now parse correctly across map-literal
  surfaces.**
  Quoted keys such as `{'key:key': 'value'}` were previously split at the
  first colon and mis-parsed in `SET`, `MERGE`, helper evaluators, APOC map
  parsing, and pipeline/map-literal call sites. Added a shared top-level
  key/value separator helper in `pkg/cypher/pattern_parser.go` and applied it
  across the affected map parsers, with parser-level and end-to-end regression
  coverage.
- **Bolt 4.x datetime/time encoding compatibility restored.**
  `pkg/bolt/packstream.go` and `pkg/bolt/server.go` now negotiate older Bolt
  datetime encodings correctly, including the Rust-driver compatibility path
  and UTC/compatibility-sensitive record emission. Added focused packstream and
  server regressions for datetime structure decoding and negotiated time
  encoding.
- **Bound relationship delete correctness hardened.**
  Unified delete projection typing so relationship delete targets are preserved
  as relationships rather than flattened into mismatched row shapes, and
  normalized dangling-edge traversal semantics so stale adjacency rows are
  skipped consistently instead of surfacing inconsistent delete behavior. This
  also adds focused delete-helper and chained-traversal regressions.
- **MVCC adjacency / visibility regressions corrected.**
  Fixed several storage-layer correctness issues in the new snapshot-adjacency
  path, including edge visibility flags being dropped while copying materialized
  edges, pruning/order bugs that could tombstone visible adjacency incorrectly,
  and namespace filtering being applied too late during unprefixing.
- **Fulltext query parser: `field:"value" AND (term)` now intersects correctly.**
  `db.index.fulltext.queryNodes` / `queryRelationships` previously tokenized the
  query with a whitespace splitter that had no notion of parenthesized groups,
  field-scoped clauses, or Lucene escape sequences. The Graphiti integration
  shape `group_id:"g" AND (<terms>)` silently discarded the parenthesized
  default-field clause — a real term and a nonsense term returned the identical
  result set, making the lexical arm of hybrid search term-blind. Replaced the
  ad-hoc tokenizer with a proper Lucene-classic recursive-descent parser
  (`pkg/cypher/fulltext_query.go`) plus per-document evaluator that supports
  the full grammar: boolean AND/OR/NOT with parens and nesting, `+`/`-`
  mandatory/prohibited clause prefixes, phrase queries and proximity
  (`"a b"~n`), fuzzy (`term~n`, Levenshtein), range queries (`[a TO b]`,
  `{a TO b}` with mixed inclusivity), boost (`^n`), wildcards (`?`, `*`
  including leading and mid-token), regex (`/re/`), and full Lucene escape
  rules (`\X` decodes to literal `X` for any X — fixes the `Cloud\Trail`
  zero-hits case). Reference implementation: Neo4j's `MultiFieldQueryParser`
  with `setAllowLeadingWildcard(true)`. Added `decodeCypherStringLiteral` in
  `pkg/cypher/call_fulltext.go` so backslash escapes survive round-trip
  through Cypher parameter substitution.
- **Post-WITH `WHERE` filtering and grouped aggregation restored.**
  A cluster of Cypher `WHERE` evaluation issues against clean graph queries:
  - Split post-`WITH WHERE` from `WITH` projections so it is applied as a
    filter instead of being absorbed into the preceding alias.
  - Preserve grouped `WITH` aggregation semantics for `OPTIONAL MATCH` rows,
    including `COUNT(c)` over null optional targets.
  - Honor inline target labels/properties in relationship pattern predicates
    such as `NOT (t)-[:R]->(:C {met:false})`.
  - Evaluate bare boolean properties in traversal `WHERE` clauses so
    `WHERE NOT c.met` returns rows where `c.met` is false.
  - Allow multiple relationship `CREATE` clauses with inline endpoint nodes
    in one statement.
    Touched: `pkg/cypher/clauses.go`, `create_pipeline_helpers.go`,
    `executor_mutations.go`, `match_rows.go`, `traversal.go` plus new
    `pkg/cypher/stats_query_test.go`.
- **DDL / CALL-tail / UNWIND / typed conversion cluster fixes.**
  - Preserve cardinality constraint parser errors for malformed
    `REQUIRE MAX COUNT` DDL.
  - Avoid compiling CALL-tail regex predicates using `=~` as equality
    comparisons.
  - Fix post-`UNWIND WHERE` boundary parsing so equality/inequality filters
    apply correctly.
  - Prefer explicit typed assignment conversions before generic reflect
    conversion.
  - Deterministic coverage tests added for schema DDL, CALL-tail predicates,
    helper branches, UNWIND filtering, and typed result assignment
    (`pkg/cypher/coverage_lift_test.go` +1163 lines).

### Performance

- **IN-list-anchored relationship traversal now index-seeds instead of
  scanning the whole label.**
  `MATCH (s:Label)-[rel]->() WHERE s.uid IN $list ...` (with or without an
  additional `AND` predicate on the bound relationship, e.g.
  `rel.evidence_source = $e`) previously fell through every start-node
  pruning branch in `executeMatchWithRelationshipsWithPath`
  (`pkg/cypher/traversal.go`) — none of them recognized an `IN [...]` /
  `IN $param` predicate — straight to `loadNodesWithTemporalViewport`, an
  O(all nodes of the label) scan, even though the equivalent node-only
  `MATCH (s:Label) WHERE s.uid IN $list RETURN s` already used the schema
  property index via `tryCollectNodesFromPropertyIndexIn(Literal)`
  (`pkg/cypher/match_index_seek.go`, already wired into `match.go`,
  `clauses.go`, and `executor_mutations.go`). Added
  `tryCollectNodesFromPropertyIndexInCompound`, which wires those existing
  index-seek helpers into the traversal start-node pruning chain —
  including when the IN-list is one conjunct of an `AND`-combined WHERE
  clause, mirroring `tryCollectNodesFromIDEqualityCompound`'s conjunct
  handling. Correctness is unaffected: `filterPathsByWhere` still
  re-evaluates the full WHERE clause after seeding, so pruning from one
  recognized conjunct can only over-fetch, never under-fetch.
  `BenchmarkInListAnchoredRelMatch` (50k-node label, 100-node target
  sublist; 5k was tried first but the algorithmic difference is inside
  measurement noise for an in-process `MemoryEngine` at that size) on this
  branch: 109,930,838 ns/op → 301,410 ns/op (~365x), 83,268,576 B/op →
  228,696 B/op (~364x), 1,388,688 allocs/op → 2,800 allocs/op (~496x).
  Added `pkg/cypher/inlist_start_node_index_seed_bug_test.go`
  (`TestBug_InListStartNodeDoesNotIndexSeed` + scan-budget and DELETE
  variants, `TestTryCollectNodesFromPropertyIndexInCompound`,
  `BenchmarkInListAnchoredRelMatch`).
- **Match/merge hot path from Graphify workloads.**
  `pkg/cypher/match_multi.go`, `merge.go`, and `pkg/storage/schema.go` gain a
  fast pattern-property index lookup so multi-pattern `MATCH`/`MERGE`
  statements hit the schema index directly instead of scanning candidates.
  New benchmark (`graphify_push_profile_bench_test.go`) and
  pattern-property regression tests (`match_pattern_property_index_test.go`)
  guard the change.
- **Bound relationship deletes now use targeted source lookup and cheaper
  snapshot adjacency reads.**
  The delete hot path now resolves bound relationship candidates using indexed
  and node-local transaction-snapshot reads instead of broader adjacency scans,
  reducing the cost of relationship delete workloads while keeping the delete
  projection contract intact.
- **Vulkan compute shaders tuned.**
  Dispatch/binding refactor in `pkg/gpu/vulkan/compute.go` following the GPU
  HNSW build feature.

### Changed

- **Dependency refresh — Go modules.**
  - `google.golang.org/api` v0.286.0 → v0.287.0
  - `google.golang.org/grpc` v1.81.1 → v1.82.0
  - `github.com/googleapis/enterprise-certificate-proxy` v0.3.16 → v0.3.17
    (indirect)
  - `google.golang.org/genproto/googleapis/rpc` bumped to 20260622175928
    (indirect)
- **Dependency refresh — UI npm packages.**
  - `@ornery/ui-grid-core` / `-react` / `-vanilla` ^1.0.6 → ^1.0.8
  - `lucide-react` ^1.22.0 → ^1.23.0
  - `neo4j-driver` ^6.1.0 → ^6.2.0
  - `react-router-dom` ^7.18.0 → ^7.18.1
  - `three` ^0.184.0 → ^0.185.0
- **Dependabot workflow versions refreshed** across `.github/workflows/`
  (`cd-llama-cpu.yml`, `cd-llama-cuda.yml`, `cd.yml`, `ci.yml`,
  `docs-pages.yml`, `release-macos.yml`).
- **Documentation.** `README.md` copy tweak. ORM/Neo4j-compatible streaming
  driver plan (`plans/`) expanded with implementation detail (+556/-189).

### Tests

- New `pkg/cypher/coverage_lift_test.go` (+1163 lines) exercising DDL,
  CALL-tail predicates, UNWIND filtering, and typed assignment.
- New `pkg/cypher/multi_match_relationship_binding_bug_test.go` and
  `pkg/cypher/inlist_start_node_index_seed_bug_test.go` covering the
  multi-MATCH relationship-binding regression, the follow-up MATCH/WITH/MATCH
  pipeline behavior, and IN-list traversal index-seeding correctness,
  scan-budget, DELETE, and benchmark variants.
- New `pkg/cypher/kalman_functions_test.go` covering the Kalman helper
  branches.
- New `pkg/cypher/fulltext_query_test.go` and
  `pkg/cypher/call_fulltext_parser_test.go` covering the full Lucene-classic
  grammar surface plus e2e regressions against the Graphiti bug repro.
- New `pkg/cypher/stats_query_test.go`, `match_pattern_property_index_test.go`,
  `graphify_push_profile_bench_test.go` guarding the WHERE-semantics and
  hot-path match/merge changes.
- `pkg/search/hnsw_build_gpu_test.go` extended for GPU-build coverage.
- New Bolt compatibility regressions in `pkg/bolt/packstream_into_test.go` and
  `pkg/bolt/server_test.go` covering older PackStream datetime structures,
  negotiated datetime emission, and Rust-driver compatibility.

### Technical Details

- **Range covered**: `v1.1.10..HEAD`
- **Commits in range**: 37
- **Repository delta**: 114 files changed, +13,740 / -2,173 lines

## [v1.1.10] - 2026-06-29

Maintenance release: dependency refresh, llama.cpp upgrade, Cypher Graphiti ingest fixes, and expanded test coverage.

### Changed

- **llama.cpp upgraded from b9644 to b9835** (191 commits, 534 files):
  - No breaking API changes: `llama_context_params`, `llama_model_params`, and `llama_batch` structs are unchanged.
  - New public API `llama_model_n_layer_nextn()` added for MTP/NextN speculative-decoding models (not used by NornicDB's embedding path).
  - No new deprecations, no embedding-path changes, no build-system changes affecting NornicDB's CMake flags.
  - Headers and build scripts (`build-llama.sh`, `build-llama-cuda.ps1`) synced to b9835.
- **Dependency refresh — Go modules** (11 direct dependencies updated to latest minor/patch):
  - `github.com/99designs/gqlgen` v0.17.90 → v0.17.93
  - `github.com/dgraph-io/badger/v4` v4.9.1 → v4.9.2
  - `github.com/ebitengine/purego` v0.10.0 → v0.10.1
  - `github.com/hashicorp/go-kms-wrapping/wrappers/azurekeyvault/v2` v2.0.14 → v2.0.15
  - `github.com/hybridgroup/yzma` v1.14.1 → v1.18.0
  - `github.com/qdrant/go-client` v1.18.2 → v1.18.3
  - `github.com/vektah/gqlparser/v2` v2.5.33 → v2.5.35
  - `golang.org/x/crypto` v0.52.0 → v0.53.0
  - `golang.org/x/net` v0.55.0 → v0.56.0
  - `golang.org/x/sync` v0.20.0 → v0.21.0
  - `google.golang.org/api` v0.283.0 → v0.286.0
  - `golang.org/x/sys`, `golang.org/x/text`, `golang.org/x/tools`, `golang.org/x/mod`, `google.golang.org/genproto/googleapis/rpc` also bumped as transitive upgrades.
- **Dependency refresh — UI npm packages** (10 packages bumped to latest minor/patch):
  - `lucide-react` ^1.17.0 → ^1.22.0
  - `neo4j-driver` ^6.0.1 → ^6.1.0
  - `react-router-dom` ^7.16.0 → ^7.18.0
  - `@tailwindcss/postcss` ^4.3.0 → ^4.3.2
  - `tailwindcss` ^4.3.0 → ^4.3.2
  - `@types/react` ^19.2.16 → ^19.2.17
  - `@vitejs/plugin-react` ^6.0.2 → ^6.0.3
  - `autoprefixer` ^10.5.0 → ^10.5.2
  - `baseline-browser-mapping` ^2.10.33 → ^2.10.40
  - `postcss` ^8.5.14 → ^8.5.16
- **GraphQL code regenerated** with gqlgen v0.17.93 to accommodate upstream `DeferredGroup.Label` and `CollectedField.Deferrable` field removals in the graphql runtime library.

### Fixed

- **Cypher Graphiti ingest correctness**:
  - `CALL`-tail projection fast path corrected so that tail subquery outputs project correctly into outer RETURN clauses.
  - Graphiti ingest-time relationship and chunk search performance improved; edge cases around exact relationship shape matching during high-frequency ingest are hardened.
- **Vector cosine fast-path routing** tightened for Graphiti query shapes using `WITH ... vector.similarity.cosine(...) AS score` patterns.

### Tests

- **Graphiti E2E scenario and fast-path assertion tests** added (`pkg/cypher/graphiti_scenario_e2e_test.go`, `pkg/cypher/graphiti_exact_shapes_e2e_test.go`):
  - Covers full ingest pipelines including relationship-batch, vector-property, and chunk-search query shapes.
  - Fast-path assertions verify that optimized execution routes are taken for expected query patterns.
- **Graphify E2E scenario tests** added (`pkg/cypher/graphify_scenario_e2e_test.go`, `pkg/cypher/graphify_exact_shapes_e2e_test.go`).
- **CALL-tail projection regression coverage** added (`pkg/cypher/coverage_call_tail_test.go`).
- **Vector cosine fast-path shape coverage** extended (`executor_match_vector_cosine_fastpath_test.go`).

### Technical Details

- **Range covered**: `v1.1.9..HEAD`
- **Commits in range**: 6 (non-merge)
- **Repository delta**: 34 files changed, +6,725 / −4,770 lines

## [v1.1.9]

### Fixed

- **Cypher count preservation**: `RETURN` clauses now preserve counts correctly when combined with aggregation and projection (hotfix backport from v1.1.8-hotfix).

## [v1.1.8-hotfix]

### Fixed

- **Cypher count preservation**: `RETURN` clauses no longer drop count values when combined with aggregation and projection.

## [v1.1.8]

### Changed

- **Cypher hot paths were tightened across execution, planning, and clause handling**:
  - structural expression evaluation now uses dedicated fast paths for common operators and property/literal forms;
  - hot candidate paths compile `WHERE` predicates earlier;
  - `CALL`-tail retrieval and composite subquery binding preservation were both corrected and optimized;
  - keyword scanning now caches results and narrows stale-index fallback behavior.
- **Vector-search execution was made more selective and more passive during ingest**:
  - query-time vector index warmups are avoided on read paths;
  - vector fast paths now use owned search-readiness gates instead of forcing full warmup semantics;
  - Graphiti ingest keeps vector reads and writes passive where appropriate;
  - exact file-store candidates are now included for property-vector node queries so dedup and ingest paths do not depend solely on HNSW recall.
- **Storage fast paths were extended for vector-heavy workloads**:
  - node properties are projected for vector fast paths;
  - current-head node body decodes are cached for MVCC reads;
  - tokenized property decode overhead was reduced;
  - async flush now blocks prefix counts while data is in flight to preserve correctness.
- **Search write-path behavior was refined for live updates and shutdown safety**:
  - unchanged vector reindexing is skipped during HNSW live writes;
  - write-side indexing now respects lazy warming;
  - background vector work stops cleanly after shutdown;
  - CPU brute-force vector search remains opt-in rather than being enabled implicitly.
- **Bolt compatibility was extended for modern temporal values**:
  - `localDateTime` PackStream encoding was added so typed temporal round-trips behave correctly with newer driver payloads.
- **Documentation and release-facing notes were refreshed**:
  - README and vector-search docs were updated alongside the execution changes;
  - configuration and environment-variable docs were aligned with the latest search and vector behavior.

### Fixed

- **Cypher vector and mutation correctness issues were resolved**:
  - relationship-bound `WITH ... CALL` vector-property paths now execute side effects and bind relationship variables correctly;
  - node mutation indexing now updates properly;
  - relationship batch match paths preserve indexed matches instead of dropping them;
  - stale indexed MATCH buckets are verified before hot-path reuse;
  - temporal values expanded from nested parameter maps now round-trip as typed Cypher literals instead of stringified timestamps.
- **Graphiti compatibility and subquery binding behavior were hardened**:
  - correlated bindings now survive composite subqueries;
  - vector reads stay passive during Graphiti ingest rather than forcing storage-scan fallbacks.
- **Search lifecycle and readiness edge cases were corrected**:
  - write-side lazy warming is honored;
  - live vector-query capability is separated from full ONLINE readiness;
  - unchanged HNSW reindex work is skipped on live writes;
  - file-backed property-vector queries now use the Cypher vector path consistently.
- **Storage and async-engine regressions were addressed**:
  - prefix-count operations no longer race against async flush state;
  - MVCC and node-body decode paths are stable under hot read/write workloads.

### Tests

- Expanded regression coverage across Cypher, search, storage, Bolt, and Graphiti-specific scenarios, including:
  - vector query shape coverage;
  - subquery and clause-boundary regressions;
  - property-vector file-store lookup behavior;
  - MVCC and async flush correctness;
  - temporal encoding round-trip verification.

### Technical Details

- **Range covered**: `v1.1.7..HEAD`
- **Commits in range**: 30 (non-merge)
- **Repository delta**: 111 files changed, +7,692 / -904 lines

## [v1.1.7]

### Changed

- **llama.cpp bundle/build refresh**
  - Updated bundled llama.cpp artifacts and synchronized build surfaces (Makefile, Windows batch scripts, shell/PowerShell build scripts, and Docker llama images) to the current pinned integration version.
- **Embedding model defaults hardened for local GGUF stability**:
  - Embedding context features now default `flash_attn` to disabled (`0`) instead of auto for safer startup across Metal/CUDA backends.
  - `NORNICDB_EMBEDDING_FLASH_ATTN=0` is treated as an explicit override (not silently ignored).
- **GPU-assisted HNSW construction path retuned for lower latency and lower allocation pressure**:
  - Build-time candidate generation now uses a Metal batched matrix/top-k primitive plus graph-beam expansion instead of per-query GPU search calls.
  - Hot-path build code now reuses graph snapshot scratch state and batch flattening buffers, avoiding repeated per-batch/per-iteration map/slice churn.
  - Default GPU graph-beam knobs were tightened to reduce candidate work without changing persistence format:
    - `NORNICDB_HNSW_BUILD_GPU_BEAM_WIDTH` default now effectively `min(candidate_k, 64)`.
    - `NORNICDB_HNSW_BUILD_GPU_BEAM_UNION_MAX` default now `4096`.
  - On the internal `BenchmarkHNSWBuildCPUVsAcceleratedCandidatesLarge1024D` reference case (8k vectors, 1024 dimensions, Apple M3 Max), observed build latency moved from ~`1.45s` CPU to ~`0.93s` Metal graph-beam (~1.55x faster), with significantly reduced GPU-build heap growth versus earlier GPU prototypes.
- **Relationship vector-search fast paths expanded**:
  - Relationship vector query specs and fast-path execution now use relationship vector indexes where applicable instead of scanning relationships and decoding vectors in the query path.
  - This reduces latency and allocation pressure for Graphiti fact-search shapes backed by relationship embeddings.
- **macOS/Homebrew release automation tightened**:
  - Intel Homebrew tarballs now build on `macos-15-intel`.
  - The macOS release workflow now invokes the Homebrew artifact script through the restored `make homebrew-artifacts` target, preventing release jobs from failing after the main macOS assets upload succeeds.

### Added

- **Homebrew distribution release plumbing**:
  - Added a Homebrew tap scaffold under `homebrew/` with formula, tap CI, formula-update workflow, and release maintenance docs.
  - Added `make homebrew-artifacts` and `scripts/build-homebrew-artifacts.sh` to publish `nornicdb-darwin-arm64.tar.gz`, `nornicdb-darwin-amd64.tar.gz`, and `SHA256SUMS` for Homebrew installs.
  - Extended the macOS release workflow to attach Homebrew tarballs and dispatch tap formula update PRs when `HOMEBREW_TAP_REPOSITORY` and `HOMEBREW_TAP_TOKEN` are configured.
- **`NORNICDB_LLAMA_VERBOSE_LOAD` generation-load diagnostics toggle**:
  - Set to `true`/`1` to expose native llama.cpp model-load diagnostics for Heimdall generation model loading.

### Fixed

- **Configuration-driven auth disabling is now honored by server startup**:
  - `auth.enabled: false` and `server.auth: none` from the loaded configuration no longer get overridden by serve startup defaults.
  - `--no-auth` remains a hard disable override, which keeps Homebrew first-run configurations that choose no authentication aligned with runtime behavior.
- **Heimdall local-model fallback error reporting now preserves both attempts**:
  - When GPU load fails and CPU fallback also fails, the returned error now includes both failure paths instead of only the final fallback error.
- **Flash-attention override semantics corrected for Heimdall and rerank paths**:
  - `NORNICDB_HEIMDALL_FLASH_ATTN=0` and `NORNICDB_RERANK_FLASH_ATTN=0` are now honored as explicit values.
- **Parameter-map property access correctness fixed across direct and `WITH` projection forms**:
  - `$map.key` and `$map['key']` now resolve to typed values in `RETURN`/expression evaluation instead of being returned as literal source text.
  - `WITH $map AS m RETURN m.key` / `m['key']` now evaluate correctly (no token corruption from scalar substitution).

## [v1.1.6] - 2026-06-12

Release focused on Neo4j/Graphiti compatibility hardening, vector-search performance correctness, and a new offline admin import/export workflow.

### Added

- **`nornicdb-admin` offline tooling** for full-database import/export workflows:
  - `database import full` with multi-file node/relationship sources, deterministic reports, structured exit codes, and fail-fast source validation.
  - Neo4j CSV package round-trip support, including schema export/import surfaces and full-schema package generation for operational migrations.
- **Operations documentation for admin workflows**, including import/export usage, package layout, and recovery behavior.

### Changed

- **Cypher DDL and clause parsing migrated further from regex matching to keyword/token scanning** across schema/index and helper paths, improving parser determinism and reducing fragile query-shape coupling.
- **Configuration/docs alignment for async writes**: YAML and environment-variable behavior is now documented and validated consistently for production operators.

### Fixed

- **Graphiti-blocking write-path correctness issues resolved end-to-end**:
  - `SET n:<labels>` + `SET n = <map>` composition no longer drops properties/labels.
  - Bulk `UNWIND ... MERGE/SET ... WITH ... CALL db.create.setNodeVectorProperty(...)` no longer silently discards row writes.
  - Matching relationship path with `db.create.setRelationshipVectorProperty(...)` no longer collapses relationship properties.
  - `MATCH + UNWIND + CREATE` with list-valued properties preserves row cardinality (no first-row-only collapse).
  - Relationship variables survive `WITH` projection correctly (`e.name`, `properties(e)`, etc. evaluate instead of returning literal expression text).
- **Bolt temporal compatibility corrected for modern Neo4j drivers**:
  - Datetime values now round-trip as typed temporal values instead of legacy/unhydrated structures or stringified Go time values.
- **Vector query compatibility and performance fast paths expanded**:
  - Fast-path routing now covers Graphiti query shapes using `WITH ... vector.similarity.cosine(...) AS score`, score filtering, and managed transaction execution paths.
  - Relationship cosine queries now route through vector-index-backed execution where applicable.
  - `CREATE VECTOR INDEX ... FOR ()-[e:TYPE]-() ON (e.prop)` is supported and integrated with fast-path execution.
  - Ascending cosine ordering correctness tightened (full score-range handling and deterministic boundary clamping).
- **Neo4j fulltext procedure compatibility improved**:
  - `db.index.fulltext.queryNodes`/`queryRelationships` now accept the optional 3rd `options` argument form used by official Neo4j tooling.
- **Neo4j relationship index DDL compatibility improved**:
  - Relationship property index syntax (`CREATE INDEX ... FOR ()-[e:TYPE]-() ON (e.prop)`) is accepted and persisted correctly.
- **Storage/schema correctness regressions fixed**:
  - Composite schema index merging now preserves all index classes deterministically.
- **Knowledge-policy gating order corrected**:
  - Reverse-decay scoring is applied before visibility suppression/on-access hooks to preserve expected scoring semantics.

### Internal

- **Bundled coverage/regression expansion** across `cypher`, `storage`, `search`, `config`, and `adminimport` to lock in the compatibility and performance fixes above.

### Technical Details

- **Range covered**: `v1.1.5..main`
- **Commits in range**: 38 (non-merge)
- **Repository delta**: 111 files changed, +11,307 / -1,880 lines
- **Notes**: transient PR-feedback and test-only commits are intentionally collapsed into the user-facing items above.

## [v1.1.5] - 2026-06-03

Post-`v1.1.4` stabilization focused on Cypher/Bolt correctness, storage resilience, and deterministic behavior under real Neo4j-driver query shapes. This range also includes broad coverage expansion; all test/coverage work is bundled under a single item below.

### Changed

- **Storage embedding persistence now shards oversized chunk payloads in Badger.** Large embedding chunks are written/read using size-aware shard keys with backward-compatible decode logic for legacy single-value chunks. This prevents value-size failures on valid large embeddings while keeping existing data readable.
- **Search query chunk scoring now uses best-match chunk score instead of average score.** This improves relevance for multi-chunk documents where one strong matching chunk should dominate ranking.
- **Version metadata updated** to reflect the current post-`v1.1.4` development state.

### Fixed

- **Cypher MATCH+CREATE error handling now surfaces storage failures instead of silent no-op results.** Label/all-node lookups and relationship-existence checks in compound MATCH...CREATE paths now return explicit errors.
- **Cypher MATCH...CREATE relationship creation regressions fixed.** The following common Neo4j-compatible patterns now execute correctly again:
  - `MATCH (a),(b) CREATE (a)-[:R]->(b)`
  - `MATCH (s) CREATE (n)-[:R]->(s)`
- **Cypher CREATE...SET clause-boundary parsing fixed.** Trailing `CREATE`/`WITH`/`RETURN` after `SET` are now parsed as clauses (not expression text), and explicit transaction routing now matches autocommit behavior for CREATE...SET execution.
- **Cypher `SET x = x + "..."` self-reference mutations fixed.** In-place property concatenation/update now writes the computed value instead of silently no-oping.
- **Cypher MATCH...CREATE projection correctness fixed.** `COUNT(expr)` in post-create return projections now evaluates against both matched and newly created bindings, preventing false zero counts.
- **Cypher MERGE return aggregation correctness fixed.** `COUNT(*)` / `COUNT(var)` in MERGE return projection paths now produce deterministic Neo4j-compatible values instead of intermittent `nil`.
- **Cypher shell parameter expression failures are now surfaced explicitly.** Expression-evaluation errors are no longer swallowed in shell parameter processing.
- **Cypher merge-chain correctness tightened.** Post-`WITH` MERGE-chain clause splitting and execution were corrected so node MERGE segments are not dropped; invalid empty merge-chain shapes now return typed `ErrInvalidMergeChainQuery` errors.
- **Cypher relationship-WHERE evaluation ordering fixed.** Relationship-pattern WHERE clauses are now evaluated before single-variable shortcut routing in multi-match paths.
- **Cypher chained MERGE relationship SET parsing fixed.** Relationship `SET` parsing now stops at the next top-level MERGE boundary in chained clauses.
- **Cypher MATCH...UNWIND...MERGE loop variable substitution fixed.** UNWIND variables are now expanded per-item (instead of treated as literal identifiers) when UNWIND appears between MATCH and MERGE.
- **Cypher/Bolt multi-hop OPTIONAL MATCH regression fixed.** `MATCH ... OPTIONAL MATCH ...` after traversal now seeds optional matches from the full initial traversal result, preventing false zero-row outcomes.
- **Bolt write counters now populate Neo4j-compatible summary stats.** PULL/DISCARD completion metadata now includes write stats so ResultSummary counters are correct.
- **Cypher RETURN-after-DETACH-DELETE projection fixed.** Non-COUNT return expressions now resolve correctly instead of returning null placeholders.
- **Storage namespaced label scans hardened.** Nil-node handling in namespaced `GetNodesByLabel` no longer panics in edge cases.
- **Storage MVCC namespace state recovery fixed after migration/reopen.** Missing namespace counters are recovered from existing heads and transaction startup now primes namespace MVCC state, preventing false snapshot conflicts on migrated/reopened stores.
- **Badger recovery behavior improved for stale/cold namespaces while keeping hot-path cost low.**
- **Search mismatched-dimension panic fixed.** Query paths now handle dimension mismatch safely instead of panicking.
- **CI architecture-related flaky float precision assertion fixed.**

### Tests

- **Bundled test/coverage work:** expanded deterministic regression and branch coverage across `cypher`, `storage`, `search`, `server`, `nornicdb`, `heimdall`, and `config`, including many new correctness-focused edge-case tests.

### Technical Details

- **Range covered**: `v1.1.4..main`
- **Commits in range**: 33 (non-merge)
- **Repository delta**: 220 files changed, +23,707 / -1,496 lines

## [v1.1.3] - 2026-05-29

Maintenance release: **llama.cpp upgraded to b9835** with configurable per-model context features, plus several storage and Bolt correctness fixes discovered through expanded test coverage. No on-disk format changes; existing databases upgrade transparently.

### Added

- **Per-model llama.cpp context feature passthrough.** Each model domain (embedding, rerank, Heimdall) now accepts env-driven llama.cpp context parameters so operators can tune models that require non-default settings (e.g. MTP-trained models, CLS pooling, rank pooling):
  - Embedding: `NORNICDB_EMBEDDING_CTX_TYPE`, `NORNICDB_EMBEDDING_POOLING_TYPE`, `NORNICDB_EMBEDDING_ATTENTION_TYPE`, `NORNICDB_EMBEDDING_FLASH_ATTN`
  - Rerank: `NORNICDB_RERANK_CTX_TYPE`, `NORNICDB_RERANK_POOLING_TYPE`, `NORNICDB_RERANK_ATTENTION_TYPE`, `NORNICDB_RERANK_FLASH_ATTN`
  - Heimdall: `NORNICDB_HEIMDALL_CTX_TYPE`, `NORNICDB_HEIMDALL_POOLING_TYPE`, `NORNICDB_HEIMDALL_ATTENTION_TYPE`, `NORNICDB_HEIMDALL_FLASH_ATTN`

### Changed

- **llama.cpp upgraded from b9106 → b9835.** Build scripts and Dockerfiles now disable the new `app/` and `tools/` targets (`-DLLAMA_BUILD_TOOLS=OFF`, `--target llama --target ggml`) to avoid link errors against `llama-server-impl`. Context creation explicitly sets `ctx_type = LLAMA_CONTEXT_TYPE_DEFAULT` to prevent struct-layout mismatches from accidentally enabling MTP on non-MTP models.

### Fixed

- **Cypher:** `$dotted.param` parsing no longer fails; the simple-where cache is correctly skipped for parameterized values.
- **Storage:** Node label index is rebuilt from bodies on engine open (#183), fixing incorrect `db.labels()` results after unclean shutdown.
- **Storage:** Label-count metadata is now namespaced per-database, preserving correctness across async write paths and startup re-indexing.
- **Bolt:** Running queries are cancelled on client disconnect and `RESET`, preventing goroutine/resource leaks.

### Tests

- Expanded unit test coverage across cypher, bolt, storage, search, server, heimdall, fabric, kms, multidb, otel, and grpc packages.

## [v1.1.2] - 2026-05-26

Headline release: **Bolt over WebSocket** lands end-to-end so browser-based Neo4j drivers connect to NornicDB without a proxy, and **per-database BM25 + vector index master switches** ship as a first-class memory and warmup-cost lever for multi-tenant deployments. Three independently reported Cypher correctness regressions (mcp-neo4j-memory) are fixed with deeply-asserted parity against Neo4j 5.x DDL and Lucene wildcard semantics. A profile-led overhaul of the shortestPath traversal stack drops latency ~400× on the demo workload. No on-disk format changes; existing `v1.1.x` databases upgrade transparently.

### Added

- **Bolt over WebSocket — browser drivers connect natively.** The Bolt port (`:7687` by default) now multiplexes four wire-level transports off one listener, sniffing the first 5 bytes of every accepted connection: `bolt://` (raw TCP, today's path), `bolt+s://` (TLS), `ws://` (WebSocket over plain TCP), `wss://` (TLS + WebSocket). The architecture mirrors Neo4j's `TransportSelectionHandler`: WebSocket frames carry the same Bolt magic + version negotiation + PackStream + chunked framing that raw TCP does, so existing drivers (Go, Java, Python, JavaScript browser, .NET) speak the same protocol on either transport. Operator-configurable knobs cover origin allowlist (default `*`), max message size (default 65 536 bytes, matching Neo4j's `MAX_WEBSOCKET_FRAME_SIZE`), ping/pong cadence (default 30 s ping / 60 s pong), pre-HELLO auth deadline, transport-sniff timeout, mTLS `ClientAuthMode` (`none`/`request`/`request_verify`/`require_verify`), `RequireTLS` (rejects every plaintext upgrade with the canonical Neo4j error), `WebSocketEnabled=false` (returns HTTP 426 on real WS upgrades while still serving the discovery probe to health checks), and operator-driven cert rotation via 5-second `tls.Config.GetCertificate` re-read with atomic-rename semantics. A plain `GET /` on the Bolt port returns a Neo4j-parity discovery response (200 OK + 5 required headers; empty body for Community parity, JSON describing the OAuth provider when `NORNICDB_AUTH_PROVIDER=oauth`). Phase-3 throughput, allocation, and round-trip benchmarks ship for all four transports; ws stays within a 5 % budget vs raw tcp and ws_tls within 0.3 % of tcp_tls.

  Auth: HELLO `scheme=bearer`/`basic` always wins. As a deliberate exception for first-party browser clients the WS upgrade reads the `nornicdb_token` cookie and `Authorization: Bearer …` header; either is honored as an "implicit bearer" when HELLO is `scheme=none`. Cookie wins on conflict; raw TCP has no HTTP layer so the implicit path is unreachable there.

  Configuration: 13 new `NORNICDB_BOLT_*` env vars (TLS cert/key/require/CA/auth-mode, WS enabled/origins/max-message/write-buffer/ping/pong, sniff/auth timeouts) plumbed through env → CLI → YAML. Documented in `docs/operations/configuration.md` (Bolt over WebSocket + TLS section), `docs/operations/environment-variables.md`, `docs/user-guides/connecting-bolt.md` (Neo4j-compatible scheme table for every official driver), and `pkg/bolt/README.md`. Metric schema migrated: `bolt_connections_active` becomes a `GaugeVec`, `bolt_connections_total` gains a closed-enum `transport` label (cardinality 3 → 12), plus new `bolt_connections_rejected_total{reason}` and `bolt_websocket_oversized_total` counters. `dashboards`/Grafana dashboards continue to work; queries that filtered only on `result` should be updated to also project `transport`.

- **NornicDB browser UI uses Bolt over WebSocket end-to-end.** The embedded admin UI swapped its HTTP `/tx/commit` Cypher transport for the official `neo4j-driver` browser build over `ws://` / `wss://`, configured automatically from the discovery response. Same-origin `nornicdb_token` cookie carries auth into every query so the UI's executeCypher path is one network round trip with no token-juggling JavaScript. Vite plugins (`neo4jBrowserChannelPlugin`, `nodeShimPlugin`) wire the driver's browser channel correctly under Vite 8 / Rolldown. The HTTP server's UI handler now serves SPA routes with trailing slashes (`/databases/`) directly instead of returning HTTP 400 — refreshing on any nested route works.

- **Per-database search index master switches and warming triggers.** Four new orthogonal keys configure BM25 fulltext and vector ANN behavior independently per database:
  - `NORNICDB_SEARCH_BM25_ENABLED` (boolean, default `true`) — master switch for BM25 fulltext search.
  - `NORNICDB_SEARCH_BM25_WARMING` (enum: `startup`|`lazy`, default `startup`) — eager build at boot or deferred until first query.
  - `NORNICDB_SEARCH_VECTOR_ENABLED` (boolean, default `true`) — master switch for every vector search strategy (HNSW, IVF-HNSW, brute-force, GPU, Metal, Qdrant pass-through). When false, node embeddings are NOT iterated into the in-memory ANN substrate — the strongest available memory-pressure lever.
  - `NORNICDB_SEARCH_VECTOR_WARMING` (enum: `startup`|`lazy`, default `startup`).

  Defaults reproduce today's behavior; existing deployments need no change. Configurable via env, CLI flags (`--search-bm25-enabled`, etc.), `nornicdb.yaml` global `memory:` block, and yaml `databases:` map for per-database overrides. Runtime overrides via `PUT /admin/databases/{name}/config` always win over global defaults in **both directions** (per-DB `true` enables a globally-disabled index; per-DB `false` disables a globally-enabled one). Lazy-warming is a synchronous-wait contract: the first inbound search request from any entry point (HTTP, Bolt, GraphQL, gRPC, Cypher procedures) blocks inside `Service.EnsureWarm` until the build completes; concurrent first-readers all wait on the same `sync.Once`. The build runs in the DB's long-lived context so a request that times out during the wait does NOT abort the build.

  Migration: zero. Documented in [`docs/operations/configuration.md#per-database-search-index-control`](docs/operations/configuration.md), [`docs/operations/low-memory-mode.md`](docs/operations/low-memory-mode.md), [`docs/user-guides/hybrid-search.md`](docs/user-guides/hybrid-search.md), and the openapi spec. See `docs/plans/per-database-search-index-flags-plan.md` for design context.

- **Lucene wildcard parity for fulltext indexes.** `db.index.fulltext.queryNodes` and `db.index.fulltext.queryRelationships` accept all three Lucene wildcard shapes:
  - `*` — `MatchAllDocsQuery`; every document in the index.
  - `*:*` — Solr-style equivalent of `*`.
  - `<prop>:*` — field-presence query; every doc that has a non-empty value for the named property.

  Each shape honors the index's declared scope (label list for nodes, relationship-type list for edges) and declared property allowlist. An undeclared field returns empty (matching Neo4j-Lucene posting-list semantics). The previous behavior — wildcard queries returning 0 rows or, conversely, returning every node regardless of label scope — is fixed.

- **Relationship-scoped fulltext indexes.** `CREATE FULLTEXT INDEX <name> [IF NOT EXISTS] FOR ()-[r:Type]-() ON EACH [r.prop1, r.prop2]` (Neo4j 5.x DDL form) is now supported. `db.index.fulltext.queryRelationships('idx', '...')` scans only relationships whose type matches the index's declared scope, instead of every edge in the graph. Persistence is forwards/backwards compatible: the new `RelationshipTypes` schema field uses `omitempty`, so old binaries reading new files see no extra key, and new binaries reading old files see an empty slice (which falls back to the legacy unscoped behavior). No on-disk schema-version bump.

- **`/cyber` demo route — cyber-physical graph visualization.** Interactive 3D visualization seeded with sectors, hyperlanes, and traversable paths against a `cyber_demo` database, exercising the same hot-path Cypher cookbook as `/demo` (UnwindSimpleMergeBatch + UnwindMultiMatchCreateBatch). Pinned for benchmark and operator-demo scenarios.

### Changed

- **`shortestPath` traversal latency cut ~400× on the demo workload (M3 Max, ~1 000 nodes / ~5 000 edges).** Profile-led cleanup spanning storage, Cypher, and UI:
  - `AsyncEngine` adds a per-node inverted index over `edgeCache` so `GetOutgoingEdges` / `GetIncomingEdges` run in O(degree) instead of O(total cached edges). The BFS-frontier full-cache scan that scaled with total seeded edges is gone.
  - `BadgerEngine` adds an edge-body cache and per-node adjacency-ID cache. BFS-style reads on a stable graph skip Badger entirely after the first visit. Cache returns shared pointers (read-only contract) so repeated hits don't pay copyEdge.
  - New `AdjacentEdgesEngine` capability fetches both directions in a single view txn; plumbed through `AsyncEngine`, `NamespacedEngine`, and `WALEngine`.
  - `NamespacedEngine.toUserEdge` / `toUserNode` drop a deep-copy branch; all `Get*Edges` callers treat results read-only and clone via `CopyNode`/`CopyEdge` before mutating.
  - Cypher `shortestPath` BFS now uses parent-pointer reconstruction instead of per-neighbor `GetNode` during traversal; one `BatchGetNodes` at the end materializes the path. Calls `GetAdjacentEdges` when the storage chain supports it.
  - Cypher `findNodeByPattern` consults `SchemaManager.PropertyIndexLookup` before falling back to a label scan (mirrors `merge.go`).

  Cumulative result on the in-process bench: warm bench 14.5 ms / 156K allocs → 36 µs / 229 allocs; latency mean ~12 ms → 874 µs; latency p99 ~26 ms → 2.2 ms.

- **Strict-typed property round-trip preserved end-to-end.** A long-standing widening regression — caller writes `[]float64` / `[]string` / `[]int64`, storage hands back `[]interface{}` on every read — is fixed. The msgpack property codec inspects array headers and decodes homogeneous arrays into their declared concrete slice types; mixed arrays still fall back to `[]interface{}`. Maps recurse the same way. The Cypher path's `substituteParams` short-circuits typed list parameters (`$rows = []float64`) so they stay as `$name` references through the parser instead of being stringified into Cypher list literals (which forced re-decode as `[]interface{}`). Threaded `ctx` through ~70 expression-evaluator functions across binding-where, case, comparison, operators, math, traversal, link-prediction, knowledge-policy, vector procs, and APOC helpers so `$param` references resolve at evaluate time inside `reduce()`, list comprehensions, `WHERE`, and every other expression context — no widening, no re-parse.

- **`db.index.vector.queryNodes` returns empty results with a WARN log on vector-disabled databases** instead of erroring or instantiating a fresh enabled service that bypasses the operator's flag. Composite Cypher pipelines that gracefully handle empty vector results continue to succeed; operators see the misconfiguration in `subsystem=vector_search` log lines.

- **Qdrant gRPC bridge honors the per-DB vector master switch.** External Qdrant clients querying a database with `NORNICDB_SEARCH_VECTOR_ENABLED=false` see a deterministic structured error rather than a service whose ANN substrate isn't populated.

### Fixed

- **`mcp-neo4j-memory` regressions — three independently reproducible Cypher correctness defects resolved.**
  1. **Map-parameter property access stored as literal text.** `WITH $entity AS entity MERGE (e:Memory {name: entity.name})` previously stored the literal string `"{name:'Alice', type:'Person'}.name"` instead of evaluating `entity.name`. The WITH-binding substitution treated `entity.<key>` as a standalone identifier and replaced just `entity`, leaving an orphaned `.name` suffix. Fixed by expanding `<ident>.<key>` into the property's Cypher literal value before the standalone-identifier replacer runs. Token boundary checks (word / underscore / dot) keep unrelated identifiers untouched. The same pattern in `UNWIND [$r] AS r MATCH (a),(b) WHERE a.name = r.source AND b.name = r.target MERGE (a)-[:REL]->(b)` now matches and creates the expected edge.

  2. **Aggregating RETURN after CALL…YIELD…WITH…WHERE returned 0 rows.** A bare `RETURN collect(...)` is required by Cypher to produce exactly one row even when the WHERE filters every input. The `MATCH-WITH-RETURN` aggregation path looked up `cr.values["entity.name"]` (a literal string keyed by alias) and silently produced an empty list when `collect(entity.name)` ran over it. New `resolveInnerForRow` evaluates each aggregate's inner expression three ways — bare alias, `alias.property` against a stored `*storage.Node`, or general expression with WITH-bound nodes as context — and applies uniformly to `count`, `sum`, and `collect`. WITH-followed-by-WHERE-followed-by-aggregating-RETURN now produces exactly one row holding the aggregation's identity value (`collect → []`, `count → 0`).

  3. **`CALL dbms.components()` reported hard-coded "1.0.0".** Wired to `pkg/buildinfo.Version()` (which loads from the embedded `VERSION` file at build time). Same fix applied to `dbms.listConfig`'s `nornicdb.version` row. `cypher-shell --version`-style probes now see the actual running binary version.

- **Cypher `SET` errors no longer silently swallowed.** A conflict-rejected `UpdateNode` / `UpdateEdge` previously looked like a successful SET to `ExecuteCypher` callers — the SET-RETURN row carried the pre-update state on disk while the executor reported success. Errors now propagate so MVCC commit conflicts surface as loud query failures instead of silent data loss. Paired with: `RebuildTemporalIndexes` + `RebuildMVCCHeads` moved from a background task into the synchronous tail of `Open()` so first-query writes can't race a startup head-rewrite that clears the entire `prefixMVCCNodeHead` range mid-commit.

- **DROP INDEX now tears down per-property vector data.** Previously `DROP INDEX <name>` only removed the schema entry, leaving per-property vector data orphaned in the in-memory `vectorIndex` / HNSW / cluster substrates. A subsequent `CREATE VECTOR INDEX` with the same name appeared to "do nothing" because the orphaned state shadowed the new one. New `search.Service.RemovePropertyVectorIndex` tears the in-memory state down; `executeDropIndex` calls it before returning so a recreate from scratch is clean.

- **WAL chunk recovery now batches snapshot restore.** `RecoverWithTransactions` and `RecoverFromWALWithResult` were calling `BulkCreateNodes` / `BulkCreateEdges` with the entire snapshot in one go, exhausting Badger's per-transaction write budget on snapshots above ~10 K nodes/edges. New `BulkCreateNodesForRecovery` / `BulkCreateEdgesForRecovery` chunk the restore into transaction-sized batches.

- **Search-flag precedence honored end-to-end.** Three independent gaps in the v1.1.1 search-flag contract caused operator-set values to be silently dropped at startup:
  1. `cmd/nornicdb/runServe` was hand-copying a subset of `cfg` fields into a fresh `nornicdb.DefaultConfig()`; the four `Search*` fields were missing from the copy block, so env+CLI values landed in `cfg` but never reached `dbConfig`. `dbConfig` is now an alias of `cfg` so any field added to `Config` flows through automatically.
  2. `nornicdb.Open` warmed search indexes in a background goroutine that raced `server.New`'s `SetDbSearchFlagsResolver`. When the resolver was nil at warmup time, default-DB warmup fell through to global defaults instead of per-DB overrides. New `Config.DeferSearchWarmup` + `db.MarkSearchWarmupReady` gate the warmup until the resolver is installed; `pkg/server` opts in.
  3. `applyEnvVars` unconditionally wrote `(true, "startup")` before checking the env var, breaking `LoadFromFile`'s precedence ladder — a YAML file setting `search_bm25_enabled: false` was silently overwritten when the env var was unset. The env path now only writes when the var is actually present.

  Operators who set `NORNICDB_SEARCH_BM25_ENABLED=false` (or the CLI / YAML equivalents) now see the flag honored from the first warmup line in the log.

- **Transactional `MATCH … MERGE` correctly routes before `CREATE`.** A regression where a `MERGE` inside a transaction containing a preceding `MATCH` was being dispatched to the `CREATE` path instead of the merge path is fixed. The dispatcher now consults `MERGE` keywords ahead of `CREATE`.

### Internal

- **38 deeply-asserted regression tests added** across `pkg/cypher` (13 in `mcp_memory_bugs_test.go` covering every shape from the bug report plus relationship-side parity), `pkg/storage` (6 in `schema_fulltext_relationship_test.go` proving forward + backward + idempotent persistence), `pkg/cypher/demo_shortest_path_bench_test.go` (latency distribution + three benchmarks), `pkg/storage/async_engine_edge_index_test.go` (edge-cache inverted index across CRUD + flush + bulk paths), `pkg/storage/async_engine_label_index_test.go` (labelIndex flush eviction, `GetNodesByLabel` cache+engine merge), and the search-flag suites (`pkg/search/index_flags_test.go` and `pkg/server/server_search_flags_test.go`).
- **CI: storage tests split into smaller test groups** so the runner doesn't exceed memory limits on shared CI hardware.
- **Bolt-side benchmarks**: `BenchmarkBolt_StreamRecords_EndToEnd_*` plus per-transport variants (`tcp`, `tcp_tls`, `ws`, `ws_tls`) ship as part of the regression suite.

### Documentation

- **`docs/user-guides/connecting-bolt.md`** — driver-by-driver connecting guide for the four Bolt-over-WebSocket transports plus driver-side aliases (`bolt+ssc://`, `neo4j://`, `neo4j+s://`, `neo4j+ssc://`). Per-driver code snippets (Java, Python, JavaScript browser, JavaScript Node, .NET, Go).
- **`docs/user-guides/graph-traversal.md`** — full Memgraph-style traversal vocabulary documented with the workload→procedure reference table: BFS / DFS via `apoc.path.expandConfig`, weighted shortest path via `apoc.algo.dijkstra` and `apoc.algo.aStar`, all-simple-paths via `apoc.algo.allSimplePaths`, neighborhood queries via `apoc.neighbors.byhop`/`tohop`, subgraph extraction via `apoc.path.subgraphNodes`, centrality (PageRank, betweenness, closeness), community detection (Louvain, label propagation, weakly connected components), and the GDS link-prediction family (`commonNeighbors`, `adamicAdar`, `jaccard`, `preferentialAttachment`, `resourceAllocation`, `predict`) plus `gds.fastRP.stream` for node embeddings.
- **`docs/plans/bolt-over-websocket-plan.md`** — full implementation plan with phasing, test coverage matrix, and Neo4j-compatibility notes for the WS transport landing.
- **`docs/plans/archive/operator-declared-graphql-schema-plan.md`** — design plan for operator-declared GraphQL schema (read-only with relationship traversal, SDL stored in system DB, no auto-inference). Implementation deferred; plan committed as the source of truth for the future cut, later superseded by `generated-graphql-schema-plan.md`.

### Technical Details

- **Range covered**: `v1.1.1..main` (31 commits)
- **Primary focus areas**: Bolt-over-WebSocket transport multiplexing with full TLS / origin / mTLS / cert-rotation surface, neo4j-driver browser-build integration in the embedded UI, per-DB search index master switches with synchronous lazy-warming, mcp-neo4j-memory Cypher parity (map-param property access, fulltext label/type scope, Lucene wildcard family, post-YIELD aggregation), shortestPath traversal latency reduction via per-node edge-cache indexes and parent-pointer BFS, typed property round-trip preservation through msgpack codec + Cypher param substitution, deterministic DROP INDEX teardown of vector substrates, WAL recovery batching for large snapshots.

## [v1.1.1] - 2026-05-19

Patch release focused on multi-tenant MVCC isolation, MERGE concurrency correctness, and a discoverable consumer-facing documentation surface (skills, migration scripts, unified Bolt error shape). No on-disk format changes; existing `v1.1.0` databases upgrade transparently.

### Added

- **`/demo` galaxy route** — interactive 3D force-directed graph (lazy-loaded `3d-force-graph` + `three.js`) that procedurally seeds a `d3_demo` database with a Fibonacci-sphere sector layout, links sectors via gateway hyperlanes, and exposes click-two-stars-to-traverse so the deep multi-hop `shortestPath` path lights up in purple. A purple-themed HUD tracks live `shortestPath` latency only — seed and catalog calls are excluded so the bars reflect query speed, not page load. All seed Cypher pinned to the hot-path cookbook (`UnwindSimpleMergeBatch` for stars, `UnwindMultiMatchCreateBatch` for hyperlanes).
- **Cancellable traversal** — `context.Context` threaded through `executeShortestPathQuery`, `shortestPath`, `allShortestPaths`, `traverseGraph`, `traverseGraphSequential`, `traverseGraphParallel`, `traverseFromNode`, and `findPaths`. Probes `ctx.Err()` once every 256 BFS dequeues / DFS recursive entries (power-of-two mask) so client disconnects and server shutdown unwind in-flight traversals promptly instead of blocking until `ReadTimeout`/`WriteTimeout` fires. BFS funcs now return errors on cancel.
- **Server graceful shutdown wired through to in-flight requests** — `http.Server.BaseContext` is linked to a shutdown-linked parent context so `Stop()` cancels every in-flight request's `r.Context()` before `httpServer.Shutdown` waits for handlers to drain. Combined with the cancellable BFS, graceful shutdown is now deterministic — stuck traversals no longer hold the server open.
- **List-comprehension shapes in shortestPath returns** — `pathToValue` now supports `[n IN nodes(p) | n.<prop>]`, `[r IN relationships(p) | type(r)]`, and the `id`/`elementId`/`labels` variants. Previously these returned `null`.

### Changed

- **MVCC commit-sequence sharded per database; transactions pinned to one namespace.** The MVCC counter and high-water timestamp clamp moved off `BadgerEngine` (engine-global) onto a per-namespace `namespaceMVCCState` map keyed by database name. Each transaction is pinned to a single namespace at the first prefixed write (or eagerly via `BadgerTransaction.SetNamespace`); cross-namespace writes return the new sentinel `ErrCrossNamespaceTransaction`. Snapshot-isolation conflict detection compares `CommitSequence` values that share a namespace by construction, so a noisy tenant can no longer interleave version numbers with another's, and `DROP DATABASE` drops its counter alongside its keys.
- **Lifecycle prune planner consults a per-namespace safe-floor callback** — cross-namespace counters aren't comparable, so a head in namespace A is now evaluated against namespace A's oldest reader, not the global minimum across every tenant. `ReaderRegistry.OldestReaderVersionsByNamespace()` groups readers by `info.Namespace` and returns the per-group minimum.
- **Property-key dictionary persistence is out-of-band.** Counter high-water marks and pending forward/reverse entries are drained at commit time and persisted in a fresh badger transaction so they don't enter the user txn's SSI read/write set. Without this, every property-writing commit in the same namespace would touch the same propkey counter key and concurrent first-allocation commits would race on Badger's optimistic conflict check, surfacing "Transaction Conflict" instead of the genuine constraint-violation shape.
- **Bolt commit-failure wrapper unified across both commit paths.** The implicit-autocommit path at `pkg/cypher/executor.go:1978` now produces `"commit failed: ..."` (matching the explicit `BEGIN/COMMIT` path at `pkg/cypher/transaction.go:181`) instead of the legacy `"failed to commit implicit transaction: ..."`. Downstream Bolt classifiers that match on the substring no longer need to handle two shapes for the same race.
- **Variable-length pattern parser default raised** — patterns without an upper bound (`[*]`, `[*N..]`) previously capped at `MaxHops=10/100`, so `shortestPath` silently returned no rows on graphs whose diameter exceeded the cap. The parser now uses `VarLengthUnboundedMaxHops = 1<<24` so BFS terminates when the frontier is exhausted instead of when the cap fires.

### Fixed

- **MERGE on a uniquely-constrained value is now deterministically idempotent under concurrent writers.** Two writers MERGE-ing on the same `uid` would intermittently surface Badger's generic `"Transaction Conflict"` (or, after the first round of fixes, an SI `"node ... changed after transaction start"` conflict) instead of the consumer-pinned commit-time UNIQUE shape — regression: `TestMERGE_IsIdempotentUnderConcurrentRetry`, ~3 % originally and ~0.05 % after the partial fix. Root cause has two coupled parts:
  1. **Read-set leak.** `writeNodeMVCCHeadInTxn` and the archive-pre-overwrite paths read `mvccNodeHeadKey` via the user txn to carry `FloorVersion` forward; that read entered Badger's SSI set, and a peer commit on the same head key forced a generic `Transaction Conflict`. Fixed by routing those reads through fresh read transactions (`loadNodeMVCCHead` / `loadEdgeMVCCHead`).
  2. **MERGE-MATCH redirect onto a peer.** When MERGE's MATCH (a fresh read-txn lookup) found a node a peer committed between begin and our pin, the subsequent `OpUpdateNode` ran on the peer's nodeID. `validateSnapshotIsolationConflicts` then fired `checkNodeWriteConflict` (head version > readTS) → ErrConflict. **The semantic cause is the consumer-pinned commit-time UNIQUE race**, not a generic SI conflict, so the storage layer now reclassifies: when an OpUpdate hits an SI conflict on a nodeID whose pending body carries a uniquely-constrained value already mapped to that nodeID in the schema's UNIQUE-value cache, `checkNodeWriteConflict` returns a `ConstraintViolationError{Type: ConstraintUnique, Cause: ErrConflict}` and the commit path wraps it as `commit failed: constraint violation: … already exists`. The transient classifier still fires via the `Cause` chain, so retry-aware drivers see the documented retry sentinel. Verified at 50,000 stress iterations: zero non-deterministic failures.
- **Snapshot isolation broken for transactions that read before any write.** The earlier per-namespace MVCC refactor lazy-pinned `tx.readTS` to the namespace's CURRENT sequence at first prefixed read/write — which let peer commits that landed between begin and pin become visible. That broke anchored snapshot reads (`TestTransaction_Isolation`, `TestTransaction_ReadYourWritesDoesNotBreakAnchoredSnapshot`) and the SI conflict checks for concurrent CREATE on the same ID (`TestCheckNodeCreateConflict_ConcurrentWriteAfterReadTS`, `TestCheckEdgeCreateConflict_ConcurrentWriteAfterReadTS`). Fixed: `BeginTransaction` now snapshots every namespace's sequence into `tx.beginSnapshot`; lazy pin binds readTS to the begin-time entry instead of the current one. Namespaces created after begin pin to seq=0 (correctly invisible).
- **Snapshot-invisible reads no longer leak via the legacy fallback.** `GetNodeVisibleAt` / `GetEdgeVisibleAt` now return the new `ErrNotVisibleAtSnapshot` sentinel when a head exists but the caller's snapshot can't see it, distinct from `ErrNotFound` (no head at all). `getCommittedNodeLocked` falls back to a primary-key read only on the latter — the former is a hard miss. Without this, the badger-snapshot fallback would expose a peer's post-begin commit on every visibility-rejected read.
- **`discover` returned the outer RRF rank score in `similarity`, not cosine.** The `discover` MCP/Heimdall paths overwrote `similarity` with `1 / (60 + rank)` (≈ 0.0164 at rank 1, 0.0091 at rank 50). Because that score depends only on rank position, every query returned an identical top-to-bottom sequence regardless of content, making the `min_similarity` threshold useless: any caller setting it above ~0.02 silently filtered everything; any caller setting it to 0 had no filter at all. Both paths now track `bestSim` (the strongest underlying score across chunks) and surface that as `similarity` while keeping outer RRF for sort order. The BM25-only fallback in `pkg/mcp` also now reads `r.Similarity` instead of `r.Score`. Two new regression tests pin the cosine-vs-RRF distinction: `TestHandleDiscover_SimilarityIsCosineNotRRF` and `TestQueryExecutor_Discover_SimilarityIsBestScore`.
- **`shortestPath` parameter substitution** — params were being substituted _after_ parsing, so `MATCH (start:Star {starId: $startId})` matched the literal string `"$startId"` against every node, fell through to `AllNodes() × AllNodes()` BFS, and hung. Substitution now runs before parsing in both the executor and transaction dispatchers; unresolved variables now refuse rather than fall through.

### Internal

- **`ConstraintViolationError` carries a `Cause` field** with `Unwrap` so the storage layer can synthesize a unique-constraint violation from a commit-window peer race while preserving `errors.Is(err, ErrConflict)` for transient classification. `errors`-package wrappers and downstream Bolt classifiers continue to work unchanged.
- **`pkg/storage/db.go` removed.** The `*storage.DB.Update` helper embedded a `for attempt := 0; attempt < maxRetries; attempt++ { … }` retry loop in the storage layer, which violates the consumer-pinned contract: retries are the consumer's responsibility (Bolt drivers retry on the documented transient sentinels; the cypher executor does not retry). The helper had zero non-test callers and only existed to test itself. The contract is now: `engine.BeginTransaction()` → `tx.Commit()` returns the documented error; the caller decides whether to replay.
- **Cross-namespace transactions: invariant enforced, dead branches deleted.** Production never opened a transaction whose pending writes spanned multiple namespaces; the cypher executor's `transactionStorageWrapper` and the explicit-tx path both pin a single namespace at construction. The defensive multi-namespace branches in `acquireUniqueConstraintCommitLocks`, `validateNodeConstraints`, `checkUniqueConstraint`, `checkNodeKeyConstraint`, `checkTemporalConstraint`, `validateEdgeConstraints`, and `validatePolicyOnNodeLabelChange` were unreachable. All of those paths now look up the schema once from `tx.namespace` instead of re-parsing the prefix off each entity ID.
- **22 deterministic tests added** across `pkg/storage` and `pkg/storage/lifecycle` covering namespace pinning, per-namespace counters, high-water isolation, sequence saturation fallback, legacy seed migration, per-namespace prune floors, and the lost-update regression.
- **Five new consumer-error-contract regression tests** so the wire shape can't drift again: `RefreshUniqueConstraintValuesForEngine` keeps storage-prefixed IDs under `NamespacedEngine`; the five canonical optimistic-conflict messages (node, node-with-version-detail, edge, edge-alternate, adjacent-edge) plus `errors.Is(err, ErrConflict)` chain preservation; node + relationship variants of `commit failed: constraint violation: … already exists`; MERGE-loser sees the pinned wire shape and a retry succeeds with its `SET` visible; `LoadDefaults()` returns documented values for `Database.AsyncWritesEnabled=true`, `Database.PersistSearchIndexes=false`, `Auth.Enabled=false`, `Server.BoltPort=7687`, `Server.HTTPPort=7474`. Each pinned source-of-truth line gained a `// Wire contract:` comment.
- **CI server package split** — `pkg/server` tests are split during CI to use less resources.

### Documentation

- **`docs/skills/` — agent-ready skill files** for every consumer-facing surface: hot-path Cypher cookbook, Bolt client, gRPC (Qdrant + NornicSearch), Qdrant migration, Neo4j migration, knowledge policies, decay tuning, promotion policies, managed embeddings, vector & full-text search, RAG procedures.
- **Knowledge-policy user guides rewritten** with disambiguated bundle-vs-binding language: bundles are inert parameter packages; bindings carry the `FOR` target; decay is pure time math evaluated on read; `ON ACCESS` belongs to promotion only; `LAST_ACCESSED` decay only reads access metadata.
- **Documentation site consolidated to 8 top-level groups** (was 14). Every published `.md` is now in `nav:`, fixing the bug where clicking a search result loaded the content but left the sidebar empty. Canonical URLs emit on every page; URL ↔ sidebar ↔ content stay synchronized when navigating from a search result.
- **Documentation audit pass** — fixed stale env vars (`NORNICDB_NO_AUTH` → `NORNICDB_AUTH=none`, `NORNICDB_EMBEDDING_URL` → `NORNICDB_EMBEDDING_API_URL`) across development/setup, compliance/rbac, operations/deployment, troubleshooting, low-memory-mode, getting-started; corrected Material/MkDocs anchor slugs (single-dash, not double-dash) in `decay-profiles.md`, `operations/troubleshooting.md`, and twelve self-references in `release-notes-since-v1.0.11.md`; removed false `cache: true` claims for `db.infer` in `cypher-rag-procedures.md`. `mkdocs build` runs clean with zero anchor or broken-link warnings.
- **Skills aligned to verified parser/executor behavior** — knowledge-policies skill now states the actual binding-resolution tie-break (lower `Order` wins; equal-`Order` against the same target is a build error); the misleading `ALTER PROMOTION POLICY ... SET OPTIONS { ... }` example was removed (the executor only honors `enabled` on policies); `nornicdb.knowledgepolicy.resolve()` is documented as a dry-run with empty access metadata; `db.rerank` is documented as pass-through (not error) when no reranker is configured.

### Tools & Scripts

- **`scripts/migration/neo4j/{migrate.py,migrate.go,migrate.mjs}`** — runnable Neo4j → NornicDB migrations in Python, Go, and Node. Schema-first (constraints + indexes including fulltext and vector), then nodes via `UnwindSimpleMergeBatch`, then edges via `UnwindMultiMatchCreateBatch`. Keyset-paginated by `elementId`. Preserves source IDs on `_neo4j_id` and original labels on `_neo4j_labels` for an operator-driven label promotion pass.
- **`scripts/migration/qdrant/{migrate.py,migrate.go,migrate.mjs}`** — runnable Qdrant → NornicDB migrations. Python and Go use the Qdrant-compatible gRPC surface end-to-end; the Node script reads from Qdrant over REST and writes into NornicDB over Bolt (each point becomes a node with its vector and payload), since NornicDB has no Qdrant-compatible REST surface and there's no maintained JS gRPC client. Replicates collection vector configs, scrolls and upserts points in batches, verifies counts.
- All Go scripts vet and build clean against `github.com/qdrant/go-client v1.18.1` and `github.com/neo4j/neo4j-go-driver/v5 v5.28.4`.

### Technical Details

- **Range covered**: `v1.1.0..main`
- **Primary focus areas**: per-namespace MVCC isolation with begin-time snapshots, deterministic MERGE-under-contention semantics (no spurious Badger SSI conflicts for commit-time UNIQUE losers; no readTS lazy-jump that hides peer commits from anchored snapshots), discoverable consumer documentation surface (skills + migration scripts + unified Bolt error shape), and `discover` similarity-vs-RRF correctness.

## [v1.1.0] - 2026-05-14

# ⚠️ Breaking rolling upgrade changes to storage in this release. BACK UP YOUR DATA ⚠️

## Running the database requires using the `--upgrade-storage` option or in the macOS installer using the checkbox on the first run wizard, or in the tray settings panel restarting with the flag enabled. after your files are updated in place, older versions of the database will not be able to read the datafiles properly. This change is to compact the storage. after this, hopefully there shouldn't be any major overhauls to storage 🤞

### Added

- **Property pre-filter for hybrid search REST endpoint**:
  - added an optional `filters` field to `POST /nornicdb/search` that restricts the candidate set by property values _before_ top-K vector/BM25 selection, preserving recall for sparse filtered sets.
  - filter semantics: OR within a key (`{"collection": ["user_a", "user_b"]}`), AND across keys (`{"collection": ["user_a"], "type": ["text"]}`); scalar and array property values both supported.
  - filter applied in `rrfHybridSearch`, `vectorSearchOnly`, and `fullTextSearchOnly` paths.
  - primary use case: multi-tenant RAG where each node carries a `collection` array identifying which users may access it.

- **Knowledge-policy decay model support**:
  - added support for inverted Ebbinghaus-style decay curves in knowledge-policy scoring.

- **Storage migration observability**:
  - added more robust migration progress/statistics logging to improve operator visibility during upgrades.

### Changed

- **Storage serialization defaults and upgrade posture**:
  - removed Gob as an active serializer while preserving forward migration support for older data that was written using Gob.

- **Storage keying internals**:
  - introduced a per-namespace property-key dictionary as part of the storage-v2 path.

### Fixed

- **Hybrid search filter edge case**:
  - fixed empty filter-list handling so requests with empty filter lists no longer discard all results.

- **Cypher parsing and transaction conflict behavior**:
  - fixed `NOT IN` parsing behavior in the Cypher path.
  - adjusted transaction timing in conflict-sensitive paths to reduce avoidable write conflicts.

- **Knowledge-policy `ON ACCESS` arithmetic coercion**:
  - fixed runtime type coercion to align with Cypher DDL expectations.

- **Knowledge-policy `ON ACCESS` recording scope**:
  - moved `ON ACCESS` recording out of storage visibility checks to trigger only for entities actually materialized into query results.
  - routed recording through storage wrappers to preserve namespaced IDs correctly.
  - extended e2e coverage with positive and inverse test cases including accumulator contents before flush.

- **MVCC commit ordering at sequence saturation**:
  - hardened MVCC commit ordering when the global commit sequence reaches `MaxUint64`.
  - The reason for the monotonic counter is that we can actually record transactions so fast that slower processors can have negative nanos drift causing random conflicts with serial ingesiton. @1 million commits/sec it would exhaust in 584.5 million years. @1 billion/sec - 584,500 years.
  - keep sequence pinned and fall back to strictly increasing high-water timestamps rather than wrapping or failing in said years.
  - updated snapshot conflict detection to use timestamp ordering only for the saturated equal-sequence case.
  - added focused regression tests for the saturation fallback.

- **Merge-conflict error surfacing for clients**:
  - fixed unique-merge conflict handling so retryable conflict errors are surfaced and scoped correctly for Bolt clients.

- **Migration index completeness**:
  - fixed storage migration so expected indexes are created during migration.

- **Lifecycle and fast-write clock handling**:
  - fixed lifecycle and high-watermark nanosecond timing bugs affecting fast-write scenarios.

### Documentation

- Added and refreshed:
  - memory-decay and decay-profile documentation for the new inverted decay behavior and documented scenarios
  - user guidance around promotion policy and Ebbinghaus/Roynard bootstrap behavior

### Technical Details

- **Range covered**: `v1.1.0-preview-1..main`
- **Commits in range**: 29 (non-merge)
- **Repository delta**: 154 files changed, +105,380 / -1,336 lines
- **Primary focus areas**: hybrid search pre-filtering, conflict and parsing correctness, storage-v2 migration and serializer evolution, and knowledge-policy decay/scoring improvements.

## [v1.1.0-preview] - 2026-05-12

### Added

- **Cypher-native knowledge policy administration**:
  - added `CREATE`, `ALTER`, `DROP`, and `SHOW` support for knowledge-policy management so decay and promotion behavior can be administered directly through Cypher.
  - added built-in `CALL nornicdb.knowledgepolicy.*` procedures for inspecting policy state, profiles, resolution, and deindexing status.
  - added the corresponding browser-side management flow so the policy UI now works against the Cypher-backed surface instead of a separate admin API.

- **Knowledge lifecycle scoring and visibility control**:
  - added the new knowledge-policy runtime model, including shared profile resolution, access metadata indexing, scoring-before-visibility, and suppression/deindex infrastructure.
  - added Cypher functions for policy-aware scoring and diagnostics, including `decayScore`, `decay`, and `policy`.

- **End-to-end observability stack**:
  - added OpenTelemetry tracing across HTTP, Cypher planning and execution, Bolt sessions, storage operations, embeddings, and search flows.
  - added Helm chart support for observability deployment, including `ServiceMonitor`, `PodMonitor`, startup/readiness/liveness probes, and default network-policy wiring.
  - added a curated Grafana dashboard, Prometheus alert rules, and an auto-generated metrics reference covering the current exported metric catalog.
  - added pprof hooks for goroutine and mutex profiling to make production debugging easier.

- **More compact storage internals**:
  - added internal numerical IDs and a freelist-based key reclamation path to reduce storage overhead while keeping keys monotonic and reusable.

### Changed

- **Knowledge-policy operator surface**:
  - moved knowledge-policy administration away from the dedicated HTTP API surface and onto the new Cypher DDL and procedure model.
  - aligned the admin UI, runtime behavior, and diagnostics around the new suppression-anchor and decay-profile model.

- **Write-heavy query execution**:
  - expanded and tuned bulk-insert and canonical write paths so more high-volume ingestion shapes avoid unnecessary reads and stay on optimized execution paths.
  - refreshed the bulk-insert cookbook and related operator guidance to match the current fast-path behavior.

- **Management UI grid behavior**:
  - updated the browser management pages to use newer `uiGrid` capabilities for database and retention administration views.

- **Local LLM runtime bits**:
  - upgraded the bundled `llama.cpp` integration to `b9106`.

### Fixed

- **Knowledge-policy correctness and stability**:
  - fixed decay diagnostics, targeted suppression invalidation, score-argument handling, and reveal-path correctness.
  - hardened embed/reveal worker concurrency so the new knowledge lifecycle features behave predictably under load.

- **Storage metadata and schema recovery**:
  - fixed MVCC schema metadata recovery, edge-between deindexing behavior, and schema lock leak scenarios.
  - tightened uniqueness-vs-constraint-contract handling in the affected storage and Cypher paths.

- **Observability safety**:
  - fixed trace redaction and baggage filtering so credentials and other sensitive values are not emitted into spans.
  - fixed nil-pointer and span-property edge cases in the observability pipeline.

- **Cross-platform build and packaging reliability**:
  - fixed Windows and macOS build and packaging regressions that were affecting release CI and local packaging flows.

### Compatibility

- **MVCC is now opt-in by default**:
  - the default retained-version count is now `0`, which disables MVCC history unless explicitly enabled in configuration.

### Documentation

- Added and refreshed:
  - the metrics reference generated from the current observability catalog
  - Helm, dashboard, and alerting guidance for the new observability stack
  - knowledge-policy and decay diagnostics documentation aligned to the Cypher-backed administration model
  - bulk-insert cookbook material for the current optimized write paths

### Technical Details

- **Range covered**: `v1.0.45..HEAD`
- **Commits in range**: 62 (non-merge)
- **Repository delta**: 490 files changed, +65,079 / -8,480 lines
- **Primary focus areas**: knowledge-policy lifecycle management, full-stack observability, storage compaction and write-path performance, cross-platform packaging reliability, and release-facing documentation.

---

For releases prior to `v1.1.0-preview`, see [`docs/changes-before-1.1.x.md`](docs/changes-before-1.1.x.md).
