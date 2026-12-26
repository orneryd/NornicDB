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
- Vector-only, fulltext-only and hybrid hits, those of a graph search and of a question
  of several chunks: all end in `endSearch` (`pkg/search/search_ending.go`, see "How a
  search ends") and use `searchResultFromNode`.
- Ranked, catalog and grouped continuations: compact retained rows discard the
  source node and property maps. Page hydration reads embedding-free bodies and
  uses the same result owner before the procedure adapter materializes nodes.

`db.index.vector.queryNodes`, `db.index.fulltext.queryNodes` and the shortcut that
answers `MATCH ... ORDER BY vector.similarity...` from the vector index read their
hits after ranking, together (`search.ReadHitNodes`, `FulltextDocuments.RowNodes`).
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
and `db.index.vector.queryNodes` (`procedureNodeDemand`), and for no other procedure:
the graph forms and the relationship procedures return whole nodes. It uses the
analysis that narrows the reads of `MATCH` variables (`pipelineNodeDemand`), which takes
an expression apart with the splitter of the compiled row programs (`splitRowOperation`):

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

A `LIMIT` behind `db.index.vector.*`, `db.index.fulltext.*`, `db.retrieve` or
`db.rretrieve` is a limit for the read as well (`searchProcedureTailLimit`), when the
call is the first clause and a single `RETURN` follows it that neither aggregates nor
sorts by anything but the score, when no `DISTINCT` and no `WHERE` stands between them,
and when `SKIP` and `LIMIT` have the same value however often they are read: not with
`rand()`. The search itself goes as deep as without it. The limit belongs to that one
call. It is a part of the demand that the handler takes off the context before it runs
anything, so a call inside its arguments, its `where` or the same `RETURN` has its own.

HTTP, gRPC, GraphQL and MCP searches return whole results and read whole nodes.
Continuation pages do too, but only of the hits they deliver: the search behind a
ranked cursor asks for the identity alone.

`storage.NodeSelectionReader` answers both smaller reads for all hits in one
view: with one pass over the node records when the hits lie close together among
them, otherwise with one lookup for each. It applies the visibility of the batch
read. For a limited principal the policy sees every property it needs, and a hit
it hides is neither returned nor counted.

More than 1,024 nodes are shared out in ranges of that order among at most eight
goroutines, the caller's among them (`node_selection_workers.go`). The helpers of
all such reads of the process together are at most half of `GOMAXPROCS`; a read
that finds none left reads alone, and none ever waits for one. Each helper has a
transaction of its own at the read's timestamp and hands over a few hundred nodes at
a time, so the memory held between them and the caller stays small. Only the caller
visits the nodes. An error, a panic or a cancellation ends all of them before the
view closes.

Helpers read only while no garbage collection can be running (`helperPool.pausing`). An
unpacked block is garbage as soon as its records are decoded, and what is allocated during
a collection stays until the next one, so several goroutines that unpack meanwhile leave
the process with up to two thirds more memory than one. Go begins no collection before the
heap has grown by seven tenths of the way from what the last one left alive to its goal,
which `GOGC` and `GOMEMLIMIT` set. Helpers end at half of the way, so that none of them is
still at work then. Every worker asks how large the heap really is after each MiB it has
unpacked. When a collection is due, the helpers give back what they have not read and end;
the caller goes on alone, and takes helpers again once the garbage is gone. So a very large
read of long records is helped in turns, and nothing depends on how long the first records
are.

The properties read of up to as many hits as the node cache has entries
(`badger_node_cache_max_entries`) stay in the node body cache, without the rest
of the node. The next search that asks for them of the same hits reads no record.
Every commit removes what the cache holds of the nodes it touches.

A filter (`filters`, `where`) needs the nodes of its candidates before there are
hits. The search asks for candidates in rounds: in its word and its vector branch, in
wider steps of each, for the chunks of a long query and for the deeper pages of a
cursor. `candidateMemory` (`pkg/search/candidate_memory.go`) keeps what the filter
decided of each and is asked before a node is read, so the filter reads and judges each
candidate once for a question. A node that `where` has seen is whole and serves the hit
too. `filters` read only the properties they compare, so a hit whose other properties are
returned is read a second time.

A memory belongs to one question. Every search begins its own (`withCandidates`), or takes
the one its caller shares among the searches of the same question. A search that the
`where` of another one asks therefore neither waits for that one's decisions nor makes any
for it.

A ranked cursor keeps the decisions for its later pages while the graph version of its
database stays the same, no decay or suppression can hide a node without a write, and
`SearchOptions.WhereHolds` says that nothing else `where` read has changed, both for the
step that made them and for the one that uses them. When a step ends, also with an error,
a cancellation or a panic, the cursor keeps no node. Of the decisions it keeps at most
1 MiB (`maxCursorCandidateBytes`: 128 bytes and the ID, rounded up as the allocator does, for each candidate), those of the
best ranked, which count as memory of the cursor for the limits of the cursor registry.

A graph search and a question of several chunks fuse several rankings and return far
fewer hits than they rank, for ten hits 50 and more. Their inner searches only rank
(`SearchOptions.hitsUnread`). The nodes of the hits that are left are read after the
fusion, together, and their matches looked for with the question that found each. A graph
search with a reranker completes the candidates it hands to the reranker first, because a
passage is centred on what matched.

## How a search ends

A search ranks from the index and reads the nodes then. In between lie the other rankings
of a fusion, the embedding of the next chunk, a reranker, the time an answer waits in the
result cache, or the time until the next page of a cursor is pulled. A write can come in
between, and the index can lag behind the graph. So every search ends in one place,
`pkg/search/search_ending.go`, which returns what is a hit when it is read:

- **A ranking carries the state of the graph in which its filter judged the hits**
  (`graphState`, the version of the database's graph): the one before the first decision of
  its `candidateMemory`. A cached answer and a cursor keep it. It is unknown when two
  rankings of a fusion have different ones, when the store has no version, and when the
  labels decide and the index has still to take in a write, because it is the index that
  knows the labels.
- **`hitsNow` decides whether a ranked hit is one still.** While that state lasts, the hit
  only has to be there. Otherwise the filter judges the very node that was read for the
  answer. A hit is never returned with a node that the filter excludes.
- **`AnswerHits` fills the page.** A hit that is none any more makes room for the next one
  of the ranking. When that has no more although others match, the indexes are asked again,
  with a filter that decides anew, at most `MaxRankings` times. The answer is cut to its
  limit only then.

`endSearch` is these steps for every search of the service. The vector procedures and the
vector shortcut of `MATCH` have no filter and rank in the service, and read through their
statement's store: they use `AnswerHits` (`readRankedHits`).

What follows from it:

- A repeated question whose answer is cached: after a write to the database its hits are
  read and judged again, and it is answered with them as they are now. If one of them is a
  hit no more, the question is asked anew.
- A page of a ranked cursor: a hit that the filter no longer admits is left out, and the
  page goes on with the next. A hit that is gone ends the cursor.
- A relationship is read when it is judged and returned with that image and its matches.
  After a write it is asked again whether it is there and admitted.
- A node can be newer than its score, and its matches are those of the node returned.
- The version is raised right after a write has become visible. A search that reads a node
  in that very instant takes it for one of the old state.

Storage stays the authority on whether a hit exists: the index can lag behind a
deletion. `storage.NodePresence` remembers which nodes were seen to exist, one
bit for each document of the word index. Every commit reports the nodes it
changed there, with its version, before any read can see it, and those are looked
up again. What was seen counts for a read when the node has not changed since the
read's view, so a snapshot older than a change asks storage. With a decay policy
or suppressed nodes every read asks storage.

`search.ReadHitNodes` is the function that reads the nodes of hits and of a filter's
candidates together: for the search service, for the procedures, for the vector shortcut
of `MATCH`, for the text a reranker gets, for the ends of relationship hits, for the pages
of a cursor and for the payload of a Qdrant search. What a store cannot read together,
its callers read one by one (`ReadHitsSingly`). Whether a hit exists is one question,
`hitsPresent`. Other reads remain, each for a reason:

- **The stored vectors are needed**, which `ReadHitNodes` never returns: MMR, the exact
  vector search, the rights check of vector candidates, a Qdrant search that returns
  vectors, a statement that writes and so needs whole images, and a managed vector that
  the vector shortcut of `MATCH` scores again.
- **The image is already there:** `HitImage` returns the very node that gave the score,
  and the full-text procedures return the document they have captured in a transaction.
- **A certified snapshot:** `FulltextDocuments.RowNodes` reads whole nodes with vectors one
  by one from the snapshot its documents were certified in, and a catalog page of a
  cursor falls back to the bulk read of its engine, not to single reads.
- **The access check of a relationship** reads its two ends itself
  (`fine_grained_graph.go`), before the search knows which rows it returns.
- **How many is not known before:** a `where` on relationships and the relationship
  shortcut of `MATCH` read ends until enough rows have passed.
- **Relationships themselves:** storage has no read of many.
- **Only the embedding metadata** of a hit is asked for its places (`hitEmbedMeta`).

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
