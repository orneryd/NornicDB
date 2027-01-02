# Hybrid Search

Hybrid search combines keyword matching with vector similarity.

For durable START/PULL/DISCARD pagination, complete `id` and
`ranked_then_id` populations, and grouped child passages, see
[Search Continuation](search-continuation.md).

---

## Overview

NornicDB provides a **hybrid search system** that combines three retrieval strategies for best-of-both-worlds results:

1. **Vector Search** — Cosine similarity on high-dimensional embeddings for semantic understanding
2. **BM25 Full-Text Search** — Keyword search with TF-IDF scoring for exact term matching
3. **RRF (Reciprocal Rank Fusion)** — Industry-standard algorithm to merge rankings from both strategies

By default, **both sides see all node properties**:

- **Embedding text / vector search**: embeddings are built from **all node properties plus node labels** by default, excluding built-in metadata fields like `embedding`, `has_embedding`, timestamps, and similar internal keys. This is configurable through embedding include/exclude settings if you want to restrict which properties contribute to embeddings.
- **BM25 full-text search**: BM25 also indexes **all node properties**. A small set of common text fields such as `content`, `text`, `title`, and `name` are added first for better ranking, but searchability is not limited to those fields.

This is the same approach used by Azure AI Search, Elasticsearch, Weaviate, and Google Cloud Search.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Search Service                          │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────┐ │
│  │  Vector Index   │  │  Fulltext Index │  │   Storage   │ │
│  │  (Cosine Sim)   │  │    (BM25)       │  │   Engine    │ │
│  └────────┬────────┘  └────────┬────────┘  └──────┬──────┘ │
│           │                    │                   │        │
│           └────────────┬───────┘                   │        │
│                        │                           │        │
│              ┌─────────▼─────────┐                 │        │
│              │   RRF Fusion      │─────────────────┘        │
│              │ score = Σ(w/(k+r))│                          │
│              └─────────┬─────────┘                          │
│                        │                                    │
│              ┌─────────▼─────────┐                          │
│              │   Ranked Results  │                          │
│              └───────────────────┘                          │
└─────────────────────────────────────────────────────────────┘
```

---

## Full-Text Search Properties

BM25 indexes **all node properties**, but these properties are treated as **priority fields** for ranking:

| Property       | Description                |
| -------------- | -------------------------- |
| `content`      | Main content field         |
| `text`         | Text content (file chunks) |
| `title`        | Node titles                |
| `name`         | Node names                 |
| `description`  | Node descriptions          |
| `path`         | File paths                 |
| `workerRole`   | Agent worker roles         |
| `requirements` | Task requirements          |

After those priority fields, **all remaining properties are also indexed**. Property names are included alongside values, so searches can match both general text and field-oriented content.

Example: a search for `docker configuration` can match a node through `content`, `title`, or any other indexed property that contains those terms.

BM25 uses NFKC normalization, Unicode case folding, Unicode token splitting,
and exact tokens by default. NornicDB does not ship any language stemmers. If a
database needs stemming, install and select a trusted local plugin as described
in [BM25 Stemmer Plugins](bm25-stemmers.md).

### Upgrading a persisted keyword index

On the first build after upgrading to v1.5.5, NornicDB rebuilds BM25 checkpoints from format 2.3.0 using the graph store. Allow time for one keyword-index rebuild on large databases. Format 2.4.0 preserves field ownership when a node update moves words between properties that have different read permissions. The graph store requires no migration for this change.

Its format is now 2.5.0, and a keyword index of an earlier format is rebuilt once in the same way. Saved vectors and their graph are kept. An earlier version does the same with a file of format 2.5.0. The keyword index no longer keeps the text of a node, and it keeps the words of each property as numbers, so it needs much less memory and a smaller file.

## Embedding Text Inputs

The vector side of hybrid search depends on whatever text was embedded for the node.

By default, managed embeddings are generated from:

- node labels
- all node properties
- excluding built-in metadata/internal fields

That means hybrid search is not limited to a single `content` field unless you configure it that way.

If you set embedding include/exclude options, the vector side follows those rules, while the BM25 side still indexes all properties.

---

## RRF Algorithm

**Formula**: `RRF_score(doc) = Σ (weight_i / (k + rank_i))`

Where:

- `k` = constant (default: 60)
- `rank_i` = rank of document in result set i (1-indexed)
- `weight_i` = importance weight for result set i

### Adaptive Weights

The system automatically adjusts weights based on query characteristics:

| Query Type | Words | Vector Weight | BM25 Weight | Rationale              |
| ---------- | ----- | ------------- | ----------- | ---------------------- |
| Short      | 1-2   | 0.5           | 1.5         | Exact keyword matching |
| Medium     | 3-5   | 1.0           | 1.0         | Balanced               |
| Long       | 6+    | 1.5           | 0.5         | Semantic understanding |

---

## Usage

### REST API

The primary way to run hybrid searches is the REST search endpoint:

```bash
curl -X POST http://localhost:7474/nornicdb/search \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "query": "machine learning algorithms",
    "limit": 10,
    "labels": ["Document"]
  }'
```

Results include RRF metadata so you can see how each ranking strategy contributed:

```json
[
  {
    "node": {
      "id": "node-42",
      "labels": ["Document"],
      "properties": { "title": "Introduction to ML Algorithms", "...": "..." }
    },
    "matches": [
      { "kind": "chunk", "chunk": 0, "score": 0.83, "property": "title", "start": 0, "end": 29 },
      { "kind": "term", "term": "algorithms", "property": "title", "start": 19, "end": 29 }
    ],
    "score": 0.0312,
    "rrf_score": 0.0312,
    "vector_rank": 2,
    "bm25_rank": 1,
    "rerank_score": null
  }
]
```

`rerank_score` is the reranker's score, or null when no reranker scored the hit.
`score` is `rerank_score` where the reranker's scores ordered the results: then the search
method in the `X-NornicDB-Search-Method` header ends in `+rerank`. Else it is `rrf_score`, or
the index's own score in a search that wasn't fused, which has no `rrf_score`. A query so long
that it is searched in chunks is fused after the reranker, so without paging its `score` is
always `rrf_score`; a continued search is fused before it. The hits are in their order already.

### HTTP Search Request Fields

| Field                | Default | Description                                                        |
| -------------------- | ------- | ------------------------------------------------------------------ |
| `query`              | —       | The search text (required)                                         |
| `limit`              | 10      | Maximum number of results                                          |
| `labels`             | all     | Restrict results to nodes with any of these labels                 |
| `filters`            | none    | Candidate filters as `{"key": ["value1", "value2"]}`              |
| `include_properties` | all     | Return only these node property keys                               |
| `exclude_properties` | none    | Omit these keys; exclusion wins over `include_properties`          |
| `database`           | default | Logical database name to search                                    |
| `relationships`      | false   | Search relationships instead of nodes (see below)                  |

Property projection changes only the returned `properties` map. It does not
change matching or ranking. Use `NORNICDB_SEARCH_BM25_PROPERTIES` to control
which stored properties enter BM25 and rerank text, and
`NORNICDB_SEARCH_BM25_LABELS` to keyword-index only nodes carrying one of the
listed labels.

RRF tuning constants (`k`, vector/BM25 weights) are applied internally by the search service and are not exposed as HTTP request fields. For programmatic control over fusion weights or k, use the embedded Go API or the MCP `discover` tool. Internal RRF defaults are `k = 60` with adaptive vector/BM25 weights driven by query length (see the table above).

### Cypher Procedure

You can also run vector search from Cypher using `db.index.vector.queryNodes`:

```cypher
CALL db.index.vector.queryNodes('embeddings', 10, $queryEmbedding)
YIELD node, score
RETURN node.title, score
ORDER BY score DESC
```

See the [Vector Search Guide](vector-search.md) for full details on Cypher-based search.

---

## Fallback Chain

The search automatically falls back when needed:

1. **RRF Hybrid** (if embedding provided)
2. **Vector Only** (if BM25 returns no results)
3. **Full-Text Only** (if no embedding or vector search fails)

## Index persistence and startup

Loading a search index is different from generating embeddings. Node embeddings
are stored with the database and survive a restart.

With `NORNICDB_PERSIST_SEARCH_INDEXES=true`, startup loads reusable saved BM25,
vector and HNSW indexes from disk instead of rebuilding the search population.
The saved artifacts must match the index settings. If the database has changed
since they were built, startup compares them with the stored nodes and indexes
only what differs. A database without stored vectors builds its BM25 index at
each start, since loading and comparing it would not reliably be faster. If they are missing or incompatible, startup rebuilds the
derived indexes from database data, including the stored node vectors. Neither
requires generating those embeddings again.

Disabling search-index persistence also leaves stored node embeddings intact;
it changes whether the derived indexes can be restored on startup. New nodes or
changes that invalidate their embedded content are separate embedding work.

Relationship search stores its vectors separately; see
[Relationship search](#relationship-search) below. For checkpoint validation and
recovery details, see [Vector checkpoints](../architecture/vector-checkpoints.md).

## Caching

Search results are cached so that **repeated identical requests** (same query and options) return immediately from memory. The cache is shared by all entry points (HTTP `/nornicdb/search`, Cypher vector procedures, MCP, etc.).

- **Key:** Query text + options (limit, types/labels, rerank, MMR settings). Same inputs ⇒ cache hit.
- **Size:** Up to 1000 entries (LRU) and 64 MiB together; entries expire after 5 minutes (TTL). A larger result is not kept, and the same request searches again.
- **Invalidation:** The cache is cleared whenever the index changes (node created, updated, or removed), so results stay correct after mutations.

Use the same query and options for repeated calls to benefit from the cache (e.g. same search box query and limit).

---

## Performance (Apple M3 Max)

| Operation     | Scale          | Time   |
| ------------- | -------------- | ------ |
| Vector Search | 10K vectors    | ~8.5ms |
| BM25 Search   | 10K documents  | ~255µs |
| RRF Fusion    | 100 candidates | ~27µs  |
| Index Build   | 38K nodes      | ~5.4s  |

## Per-database search index control

Each database has two orthogonal master switches and two warming triggers. The default is `enabled=true, warming=startup` for both BM25 and vector — today's behaviour. Per-DB overrides via `PUT /admin/databases/{name}/config` always win over the global default.

| BM25         | Vector       | First search request                                                                |
| ------------ | ------------ | ----------------------------------------------------------------------------------- |
| on / startup | on / startup | Hybrid (this guide's default).                                                      |
| on / startup | on / lazy    | Synchronous wait while vector warms; first response includes vector results.        |
| on / lazy    | on / lazy    | Synchronous wait while both warm; first response is fully ranked.                   |
| on / startup | off / —      | Lexical-only 200, response carries `vector_enabled: false`.                         |
| off / —      | on / startup | Vector-only 200 (HNSW falls back to random insertion order; recall slightly lower). |
| off / —      | off / —      | 503 `search_disabled_for_database`, `retryable: false` — permanent.                 |

Search response shapes:

```jsonc
// 200 — both indexes serving
{
  "results": [...],
  "bm25_enabled": true,
  "vector_enabled": true
}

// 200 — vector disabled
{
  "results": [...],   // BM25-only
  "bm25_enabled": true,
  "vector_enabled": false
}

// 503 — both disabled (permanent)
{
  "error": "search is disabled for this database",
  "request_status": "search_disabled_for_database",
  "retryable": false,
  "bm25_enabled": false,
  "vector_enabled": false
}
```

The `bm25_enabled` and `vector_enabled` fields are present on every 200 response so clients can see which path produced the result set.

When BM25 is disabled but vector is enabled, the HNSW build falls back to **random insertion order** (no BM25 lexical seed). This regresses ANN recall slightly compared to the BM25-seeded build. Operators choosing this combination are doing so deliberately for memory or storage reasons; it's a documented tradeoff.

See **[Per-Database Search Index Flags](../operations/configuration.md#per-database-search-index-control)** for yaml examples and the full configuration matrix.

## Relationship Search

Text stored on a relationship, such as why two documents are linked, can be
searched by keyword and by meaning. Relationship search keeps indexes of its
own, so node search is unchanged, and is off by default:

```bash
NORNICDB_SEARCH_RELATIONSHIPS_ENABLED=true   # or search.relationships_enabled: true
```

- **Keyword text**: a relationship's type and every property, or only the
  listed property values: `NORNICDB_SEARCH_RELATIONSHIP_BM25_PROPERTIES`
  (`search.relationship_bm25_properties`) when set, otherwise
  `NORNICDB_SEARCH_BM25_PROPERTIES`, as for nodes.
- **Embedding text**: its properties as
  `NORNICDB_EMBEDDING_RELATIONSHIP_PROPERTIES_INCLUDE` / `_EXCLUDE`
  (`embedding_worker.relationship_properties_include` / `_exclude`) select
  them, each defaulting to `NORNICDB_EMBEDDING_PROPERTIES_INCLUDE` /
  `EXCLUDE`, after `type: <TYPE>` when `NORNICDB_EMBEDDING_INCLUDE_LABELS` is
  on. Relationships are embedded in the background with the database's
  embedder.
- **Only some relationships**: a relationship with none of the listed
  properties has no keyword text and no embedding text, so it isn't found.
  Setting both relationship lists to an opt-in property (for example
  `search_text`) indexes just the relationships that carry it, whatever the
  nodes' lists are.
- **Persistence**: relationship search loads saved vectors from
  `bm25.v2.relationships` when search-index persistence is enabled. It reuses
  a vector while the relationship's embedding text and everything that makes the
  vector are as they were: the property lists above, provider, mode, model,
  endpoint, dimensions, context, pooling and attention type, chunk size and
  overlap. The model that embeds the questions now decides: if another model stands
  in for the database's own one, it embeds the relationships again. Until a model is
  loaded, relationship search is by keywords only. The relationship keyword index is rebuilt from stored
  relationships. Missing or changed vectors are queued for embedding. Unlike node vectors, relationship vectors currently
  live in this optional search snapshot rather than the stored relationship
  body. With persistence disabled, they are not restored after a restart and
  eligible relationships are queued for embedding again. This is specific to
  relationship search, not the node-index startup behavior described above.

Search with `relationships: true` over HTTP, or with
`db.retrieveRelationships` in Cypher. Results are ranked by keyword and vector
similarity, fused by reciprocal rank as node results are; `labels` (HTTP) or
`types` (Cypher) filters by relationship type. Each HTTP result has a
`relationship` instead of a `node`:

```bash
curl -X POST http://localhost:7474/nornicdb/search \
  -H "Content-Type: application/json" \
  -d '{"query": "why these papers disagree", "relationships": true, "limit": 5}'
```

```json
[{"relationship": {"id": "r1", "type": "CONTRADICTS", "startNode": "a", "endNode": "b",
  "properties": {"reason": "..."}}, "score": 0.03, "vector_rank": 1, "bm25_rank": 2}]
```

```cypher
CALL db.retrieveRelationships({query: 'why these papers disagree', limit: 5})
YIELD relationship, start, end, score
RETURN type(relationship), start.title, end.title, score
```

Cypher supports [ranked relationship pages](cypher-rag-procedures.md#nodes-and-relationships-in-one-ranking).
The HTTP relationship endpoint returns one page. Its continuation fields (`n`, `qid`,
`mode`, `group_by`, `ranked_limit`) are refused with 400. A relationship hidden
from reads (decay, `db.visibility.suppress`) isn't returned. Without an
embedder, relationship search is keyword-only.

With [fine-grained access control](../security/fine-grained-access-control.md#search-and-vectors),
search uses the database's existing relationship index. A result requires
visibility of the relationship and both endpoints. Keyword hits must come
from a document built from readable fields. The
`graph.relationship.embedding.read` entitlement allows a stored managed
vector to contribute to vector-only or hybrid ranking.

## Related Guides

- [Vector Search](vector-search.md) — dedicated vector search guide with Cypher index examples
- [Data Import/Export](data-import-export.md) — importing data for search indexing
- [Per-Database Search Index Flags](../operations/configuration.md#per-database-search-index-control) — full flag reference
