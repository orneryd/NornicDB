# Search procedure node materialization

Search procedures return logical nodes: ordinary stored properties, labels and
identity remain readable, including a vector stored as a user property. Managed
chunk and named embedding payloads remain internal and are not loaded for results.
Neo4j 5.26.30 returns the full stored node from both vector and fulltext index
procedures; reading `node.embedding` therefore returns a stored property when one
exists, and null when there is only an internal managed embedding.

## Owner and consumers

`pkg/search/search_result_materialization.go` owns the conversion from a stored
hit to a search result and from that result to a typed node. The result retains
the original read-time node metadata. `SearchResult.MaterializedNode` makes one
detached output body with the result's selected properties and labels. This keeps
creation/update times available to later property-visibility checks. Rebuilding a
node from only its ID, labels and properties loses that information and can cause
fresh properties to be treated as old under an enabled decay policy.

The consumers are:

- `db.retrieve` and `db.rretrieve`: regular rows, continuation page rows and grouped
  passages in `pkg/cypher/call_rag.go`.
- `db.retrieveGraph` and `db.rretrieveGraph` use ordinary rows and ranked graph pages.
  Their pages and those of `db.retrieveRelationships` resolve endpoints
  through `graphSearchEntity` in `pkg/cypher/call_rag_graph.go`.
- Vector-only and fulltext-only hit enrichment through `enrichIndexResults`, and
  hybrid hit enrichment through `enrichResults`. Both use `hitNodes` and
  `searchResultFromNode`.
- Ranked, catalog and grouped continuations: compact retained rows discard the
  source node and property maps. Page hydration reads embedding-free bodies and
  uses the same result owner before the procedure adapter materializes nodes.

`db.index.vector.queryNodes`, `db.index.fulltext.queryNodes` and the shortcut that
answers `MATCH ... ORDER BY vector.similarity...` from the vector index read their
hits after ranking. What a statement names of them is read together
(`search.ReadHitNodes`, `FulltextDocuments.RowNodes`). Whole nodes of the vector
procedure are read one by one from the node cache, which a selection does not ask.
A reader with limited rights, and a statement that needs the vectors too, get them
with one `BatchGetNodes`; over a composite database each hit is read by itself.
The procedure tells the index of hits that are gone: of each as it is read when they are
read one by one, and after a joint read that has succeeded. A joint read that fails tells
nothing, so the next search that meets those hits can return fewer rows than it was asked
for. A search with limited rights never tells the shared index: a hit can be hidden from
that reader only.
None rebuilds a metadata-free node. Relationship search and
relationship index procedures return relationship values; retrieval graph and
relationship procedures obtain their start/end nodes from storage directly.

`TestSearchProcedureNodeMaterializationOwner` scans production Cypher/search ASTs
and rejects a second node projection in search adapters or a second search-result
constructor carrying labels and properties. The repeatable shared regression
contract covers the public node-returning procedures, ordinary and graph rows,
continuation pages and grouped passages through Execute, Bolt and HTTP.

## Reading only what the statement uses

A search reads the node of every hit, so a common word makes that read the main
cost. `SearchOptions.HitNodes` says how much of each node the caller uses:

| Read | The result holds | Storage reads |
| --- | --- | --- |
| `HitNodeWhole` (default) | every field `SearchResult` describes | the whole node |
| `HitNodeProperties` | identity, labels, timestamps and `HitProperties` | those properties |
| `HitNodeIdentity` | ID, scores and ranks | whether the node exists and is visible |

The hits, their order and their scores are the same for all three. Matches are
places in the hit's text, so a search that looks for them reads whole nodes.

Cypher sets it for `db.retrieve`, `db.rretrieve`, `db.index.fulltext.queryNodes`
and `db.index.vector.queryNodes` (`procedureNodeDemand`). It uses the analysis
that narrows the reads of `MATCH` variables (`pipelineNodeDemand`):

- `count(node)`, `count(*)`, `id(node)`, `elementId(node)`, a test for null, or a
  `YIELD` without `node` need no more than the identity. If the next clause has
  only aggregates and none of them reads which node it is, the rows share one
  empty node.
- `node.a`, also in the `YIELD`'s `WHERE` and `ORDER BY` or behind a `WITH`,
  needs that property. `labels(node)` and a label test (`node:A|B`) need the stored
  labels, alone or as a part of a larger expression.
- A returned or collected node, `properties(node)`, `keys(node)`, a pattern from
  the node, a subquery that receives it, `RETURN *` and every statement that
  writes keep the whole node. So does anything the analysis cannot read.

A `LIMIT` behind `db.index.fulltext.*` is a limit for the read as well, when nothing
between them can drop or reorder a row (`fulltextProcedureTailLimit`). It belongs to that
one call: a search inside the same statement does not see it.

HTTP, gRPC, GraphQL and MCP searches return whole results and read whole nodes.
Continuation pages do too.

`storage.NodeSelectionReader` answers both smaller reads for all hits in one
view: with one pass over the node records when the hits lie close together among
them, otherwise with one lookup for each. It applies the visibility of the batch
read. For a limited principal the policy sees every property it needs, and a hit
it hides is neither returned nor counted.

More than 1,536 nodes are shared out in ranges of that order among at most eight
goroutines, the caller's among them (`node_selection_workers.go`). The helpers of
all such reads of the process together are at most half of `GOMAXPROCS`; a read
that finds none left reads alone, and none ever waits for one. Each helper has a
transaction of its own at the read's timestamp and hands over a few hundred nodes at
a time, so the memory held between them and the caller stays small. Only the caller
visits the nodes. An error, a panic or a cancellation ends all of them before the
view closes.

Helpers read only while no garbage collection is due (`helperPool.pausing`). An unpacked
block is garbage as soon as its records are decoded, and what is allocated during a
collection stays until the next one, so several goroutines that unpack meanwhile leave the
process with up to two thirds more memory than one. A growing heap makes Go begin a
collection when it has grown by seven tenths of the way from what the last one left alive to
its goal, which `GOGC` and `GOMEMLIMIT` set. Helpers end at half of the way. Every worker asks
how large the heap really is after each MiB it has unpacked. When a collection is due, the
helpers give back what they have not read and end; the caller goes on alone, and takes
helpers again once the garbage is gone. So a very large read of long records is helped in
turns, and nothing depends on how long the first records are. This is a check at intervals:
a helper can still be at work for a moment after it is due, and a collection that is due by
time or that someone asks for can begin at any moment. The caller takes its first range
before it looks for helpers, so it reads up to 1,536 nodes alone.

The properties read of up to as many hits as the node cache has entries
(`badger_node_cache_max_entries`) stay in the node body cache, without the rest
of the node. The next search that asks for them of the same hits reads no record.
Every commit removes what the cache holds of the nodes it touches.

Storage stays the authority on whether a hit exists: the index can lag behind a
deletion. `storage.NodePresence` remembers which nodes were seen to exist, one
bit for each document of the word index. Every commit reports the nodes it
changed there, with its version, before any read can see it, and those are looked
up again. What was seen counts for a read when the node has not changed since the
read's view, so a snapshot older than a change asks storage. With a decay policy
or suppressed nodes every read asks storage.

Every read of a candidate or of a hit goes through `search.ReadHit`, `ReadHits` or
`selectHits` (`pkg/search/hit_reads.go`). They are the one place that tells two
cases apart:

- **Could not be read:** the search ends with the cause (`search.HitReadError`). It
  has no answer then, not a part of one either. No other search and no new scan
  stands in for it, and nothing is cached.
- **Gone or hidden:** no failure, as an index may lag behind a deletion. A candidate
  or hit is left out, with these exceptions:
  - A Qdrant search returns the point with an empty payload.
  - A page of a continued search ends with `resultstream.ErrInvalidated`.
  - An end of a relationship is null.
  - The fulltext procedures read their documents anew.
  - A reranker gets a node or relationship the search has already read with the
    text it was read with, and one without text keeps its fused place.

That holds for filters, limited rights, relationships and their ends, MMR, the text
a reranker gets, the passages in `matches`, the pages of a continued search, and
the Cypher procedures and vector shortcuts that read their hits themselves. It does
not cover the nodes around a hit that the MCP and Heimdall discovery tools collect
with a walk of their own. A search cancelled while it reads returns the
cancellation. A reranker that fails is no read of a hit: the fused order stands.

## The types filter

The index metadata decides a node's labels and `type`. `documentKinds` keeps one
number for each different combination beside the documents of the word index, so
the filter compares a number for each posting of the word. It still passes over
the postings of the other labels, but does not look up their nodes.

## Retention and visibility

Reads of whole hits retain the existing `BatchGetNodesWithoutEmbeddings` /
`GetNodeWithoutEmbeddings` contract. An embedding-bearing fallback read or an
explicit property projection retains only a metadata copy, with managed vectors
and excluded properties removed. The result cache accounts for the retained node
body and embedding metadata. Compact continuations retain no source node body.

This preserves property suppression: the result carries the selected visible
property map, and later normal-query reads still use the canonical visibility
owner with the original timestamps. It does not bypass decay checks or fetch a
newer node after ranking.

## Values from indexes

A statement can use no more of its hits than some properties: no labels, no whole node. The search then
says so (`search.HitNodeValues`, `storage.NodeSelection.ValuesOnly`), and the one read of many nodes may
take these properties from the equality indexes on them instead of the stored records:

```cypher
CREATE INDEX passage_id FOR (n:Passage) ON (n.id);
CREATE INDEX passage_item FOR (n:Passage) ON (n.item);

CALL db.retrieve({query: $w, types: ['Passage'], limit: 1000000, minRRFScore: 0, matches: false})
YIELD node, score
RETURN node.id, node.item, score
```

- Every property that is used needs an index of its own, or a `UNIQUE` rule on it alone. With one that
  has none, all records are read.
- It starts at 1,024 hits whose properties are not in the cache. The indexes are walked as long as that
  costs less than the records it saves. An index that helps nothing costs the read about a tenth, and
  one that lists fractions alone up to 14 %.
- An index answers for texts, `true` and `false`, and integers up to 2^53. Once a number with a fraction
  part or a float such as `1.0` was stored in the property, it answers for no number until the next start,
  because `1` and `1.0` share an entry. Dates, lists, points and all other values come from the records, and
  so does a hit without the property.
- The values are those of the moment at which the search looks. Nodes that were changed since, or whose
  change has not reached the indexes yet, are read from their records.
- For Go programs: an index into which a program has put entries itself, on the live schema, answers for
  nothing until it is created anew or the server starts again. `RefreshUniqueConstraintValuesForEngine`, the
  `Backfill` functions, `PropertyIndexInsert` and `ApplyUniqueValue` do that.
- With decay, hidden nodes or fine-grained rights every record is read, because its labels decide.
