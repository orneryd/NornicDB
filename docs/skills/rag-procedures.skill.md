---
name: nornicdb-rag-procedures
description: Build RAG pipelines in NornicDB using Cypher procedures — db.retrieve (hybrid vector + BM25 + RRF), db.rretrieve (retrieve + rerank), db.rerank (cross-encoder), db.infer (LLM call). Use when assembling end-to-end retrieval, reranking, or RAG flows from Cypher rather than hand-rolling vector and full-text procedures separately.
---

# RAG Procedures (Cypher API)

NornicDB exposes the entire retrieval-augmented-generation pipeline as Cypher procedures. The mental model is "Cypher all the way down": write `CALL db.<verb>({...})` with a map argument and `YIELD` the columns you want.

## The four verbs

| Procedure           | What it does                                    | Stages                                                             |
| ------------------- | ----------------------------------------------- | ------------------------------------------------------------------ |
| `db.retrieve(req)`  | Hybrid retrieval                                | vector + BM25, fused with RRF                                      |
| `db.rretrieve(req)` | Retrieve + rerank when reranker is configured   | adds cross-encoder rerank if `NORNICDB_SEARCH_RERANK_ENABLED=true` |
| `db.rerank(req)`    | Standalone rerank over user-supplied candidates | cross-encoder only                                                 |
| `db.infer(req)`     | LLM generation                                  | calls the configured inference manager                             |

All four take a single map argument. Most fields support both camelCase and snake_case; pick one and stick with it.

## `db.retrieve` — hybrid retrieval

```cypher
CALL db.retrieve({
  query:          'authentication patterns',   // required
  limit:          10,                          // default 50
  failClosed:     true,                        // require embedding; disable BM25 fallback
  minSimilarity:  0.5,                         // vector floor
  types:          ['Document', 'Memory'],      // label filter; alias: labels
  filters:        {lifecycle: 'active'},       // property filters
  candidateTarget: 50,                         // branch depth, independent of limit
  rrfK:           60,
  vectorWeight:   1.0,
  bm25Weight:     1.0,
  minRRFScore:    0.0,
  fallbackEnabled: false,
  rerankEnabled:  false,                       // explicit on/off
  rerankTopK:     100,
  rerankMinScore: 0.0,
  embedding:      $queryVector                 // optional pre-computed; alias: queryEmbedding / query_embedding
})
YIELD node, score, rrf_score, vector_rank, bm25_rank, search_method, fallback_triggered, fallback_reason, matches
RETURN node.id, node.title, score, search_method
ORDER BY score DESC
```

Behavior:

- `failClosed: true` (alias `fail_closed`) requires a usable numeric query embedding and disables strategy fallback, including BM25-only search when no embedding is available. It does not change ranking defaults. Invalid, non-finite, or non-integral count policy values error, including `rerankTopK` and `rerankMinScore`. Supplied embedding elements must all be numeric types; strings and dropped/coerced elements are rejected. The wrapped cause distinguishes a missing embedder, provider/timeout failure, empty output, or a non-vector embedding argument.
- If `embedding` is omitted and the embedder is configured, NornicDB embeds `query` server-side. Without `failClosed`, that path still falls back to BM25 when no embedding can be produced.
- Vector and BM25 results use equal weights by default. Set `vectorWeight` and `bm25Weight` for an explicit policy.
- `candidateTarget` controls each retrieval branch independently of the final `limit`; when omitted it is derived as `max(limit * 2, 20)` up to the configured maximum.
- `filters` (aliases: `propertyFilters`, `property_filters`) uses OR within each property and AND across properties. Scalar and array-valued node properties are supported.
- `minRRFScore: 0` retains single-branch results at deeper ranks; the default is `0.01`, which keeps a result found by one ranking only up to rank 40 (`1/(60+40)`). A page that the threshold leaves shorter than `limit` reports `fallback_triggered: true` and `fallback_reason: min_rrf_score`.
- `fallbackEnabled: false` returns the empty hybrid result instead of switching to vector-only and then BM25-only retrieval.
- `search_method` reports the winning path: `rrf_hybrid`, `rrf_hybrid+rerank`, `vector_only`, or `bm25_only`.
- `fallback_triggered: true` means one strategy returned nothing and the engine fell back.
- `fallback_reason` explains why the requested search path changed using a stable code such as `query_embedding_failed`, `query_embedding_unavailable`, `no_embedder`, `no_hybrid_results`, or `hybrid_search_failed`. Provider error text is logged, not returned to callers. An empty, missing or wrong-dimension vector from the provider is a failed embedding (`query_embedding_failed`), never cached; an embedding failure is reported over benign reasons, and only chunks searched with their embedding count in `query_chunks_searched`.
- `search_method` names `+rerank` only when the reranker ordered the results. When a requested rerank didn't (`rerank_failed`: the provider failed; `rerank_scores_flat`: it scored every candidate nearly the same; `rerank_no_candidates`: no candidate had content to score), the results keep their fused order and `fallback_triggered` is `true`. A failed rerank isn't cached.
- `matches` lists what made each hit match and where: `{kind: 'chunk', chunk, score}` for its best matching embedding chunks (up to 3) and `{kind: 'term', term}` for query term occurrences (up to 32, rarest terms first), each with `property`, `start`, `end`, its `[start, end)` in code points of that property, so `substring(node[m.property], m.start, m.end - m.start)` is the passage. Places are null for a chunk of an older embedding that kept no chunk texts. `page.results` carry `matches` too.
- A query longer than `NORNICDB_SEARCH_QUERY_MAX_CHUNKS` chunks of 512 characters (32 by default) is searched by its first chunks, with `fallback_reason: query_chunks_dropped` (unless an earlier fallback holds it) and, whatever the reason, `query_chunks_searched` / `query_chunks_total` as `db.retrieve` / `db.rretrieve` columns and in the metadata; `NORNICDB_SEARCH_QUERY_CHUNK_OVERFLOW=error` makes it fail instead. A search with no hits returns no rows; a continued search (`n`) returns its `page` with the chunk counts even then. A text query to `db.index.vector.queryNodes` / `queryRelationships` is embedded whole or fails (over the limit, or when a chunk's embedding fails).

### Experimental guided traversal

Enable `NORNICDB_EXPERIMENTAL_GUIDED_TRAVERSAL_ENABLED=true` on the server. The default is off. Supply a `guided` map on a ranked search to request traversal. A disabled or malformed request fails explicitly.

In an empty test database, create a bike, work order and workshop. Keep the returned bike identifier for the next statement.

```cypher
CREATE (b:GuideBike {title:'Green bike'}),
       (w:GuidePage {title:'Chain replacement',content:'bicycle repairs'}),
       (s:GuidePage {title:'North workshop',content:'bicycle repairs'}),
       (b)-[:HAS_ORDER {validFrom:'2026-01-01',validTo:'2026-03-01'}]->(w),
       (w)-[:REPAIRED_BY {validFrom:'2026-01-03',validTo:'2026-02-01'}]->(s)
RETURN id(b) AS bike
```

Bind `$bike` to that ID and `$when` to `'2026-01-03'`. When the two pages are indexed, the first two rows are Chain replacement and North workshop. At `'2026-02-01'` the second link has expired and the result is empty.

```cypher
CALL db.retrieve({query:'bicycle repairs', types:['GuidePage'], limit:2, minRRFScore:0.0,
  guided:{startId:$bike,firstType:'HAS_ORDER',type:'REPAIRED_BY',
          asOf:$when,width:8,pool:20,joint:true}})
YIELD node RETURN node.title AS title
```

Omit both `startId` and `firstType` to try the top-ranked pages themselves as bridges. With a configured embedder and indexed vectors the ordinary hybrid search supplies the candidates. Normal text fallback applies.

```cypher
CALL db.retrieve({query:'bicycle repairs', types:['GuidePage'], limit:2, minRRFScore:0.0,
  guided:{type:'REPAIRED_BY',asOf:'2026-01-03'}})
YIELD node RETURN node.title AS title
```

- Both pages must survive the caller's search policy. Every directed hop must be traversable, of the requested type and have readable finite bounds satisfying `validFrom <= asOf < validTo`. Dates use the database temporal conversion. This tests relationship validity in the current graph. It does not reconstruct deleted data.
- `pool` bounds search candidates (default and maximum 100). `width` bounds distinct bridges expanded in rank order (default 8, range 1–32). A typed adjacency read can still return many relationships at a hub.
- By default the best destination rank wins, with bridge rank breaking ties. `joint:true` adds the reciprocal ranks of both pages using the request's RRF constant. Optional `fields:true` requires one query embedding and readable, same-dimension named embeddings `title` and `body` on every candidate. A softmax over their cosine similarities supplies one extra rank vote.
- The first two rows preserve the selected bridge and destination. Spare rows follow candidate order, excluding the start and selected pair. `limit` defaults to 4 and must be between 2 and `pool`. Score columns keep the original search values. Reordering by score discards the path order. No eligible pair yields zero rows. A bounded miss cannot establish that no such fact exists.


### Breadth-first guided search

Use the same `guided` object on ranked retrieval. The outer query builds
the candidate list. Existing labels, predicates, scores, reranking and
`limit` keep their jobs. The graph determines which candidates are
reachable. No index is trained during ingestion.

| Question | Add to the existing request |
| --- | --- |
| Which two hits form a supported pair? | `guided:{type:'NEXT',asOf:$when}` |
| Which pair follows a known starting point? | Supply both `startId` and `firstType` as above |
| Which matches are closest to this starting point? | `guided:{startId:$id,type:'NEXT',maxDepth:3}` |
| Which earlier matches were reachable on a date? | Add `direction:'incoming'` and `asOf:$when` to the breadth-first request |

For example, bind `$id` to a maintenance step. A chain of `NEXT` links
connects the steps. Follow at most three links to find matching inspections.

```cypher
CALL db.retrieve({query:'inspection', limit:2,
  guided:{startId:$id,type:'NEXT',maxDepth:3,width:8,asOf:'2026-06-01'}})
YIELD node, score RETURN node.title, score
```

- `startId` accepts a local node ID or a database-qualified element ID.
  On builds with relationship endpoints, pass `elementId(r)` for a
  relationship. Bare IDs always identify nodes. A traversed relationship
  and its destination have separate identities even if their IDs coincide.
- `maxDepth` selects breadth-first search over one repeated type, from
  1 to 16 hops. Omit `firstType` and `joint`. This mode permits `limit:1`.
  The start is excluded. There is no padding with unreachable hits.
  `direction` accepts `outgoing` (default), `incoming` or `both`.
- `width` bounds bridge expansions across all levels, excluding the start.
  `pool` bounds the ranked list inspected after fusion. Neither limits
  a single hub's degree. Search predicates select results. Intermediate
  bridges outside the shortlist can be followed within the caller's graph.
- Shorter paths come first. Within a layer result order follows the
  shortlist. When the remaining expansion budget cannot cover a layer,
  one query vector can prioritize bridges by cosine similarity to their
  default embedding. Missing scores tie by ID. A misleading vector can
  hide a path. Increase the budget or use an exhaustive graph query when
  completeness matters.
- Breadth-first search without `asOf` follows the current visible graph
  without inspecting time fields. Supply it to require both readable
  bounds on **every** traversed link. An active link says when it applies.
  It does not establish when an event occurred. For a past database
  snapshot, see [temporal history](../user-guides/canonical-graph-ledger.md).
- The same selection runs after chunk fusion. Only a single query vector
  enables semantic bridge ordering or the optional `fields` vote.
  `fields` requires node candidates. The ranked cursor selects once and
  pages that bounded result. Supply `guided` only at creation. ID scans
  and ranked-then-ID scans have a different completeness contract.

The retrieval procedures are `db.retrieve`, `db.rretrieve`,
`db.retrieveGraph`, `db.rretrieveGraph` and `db.retrieveRelationships`.
Relationship hits can match the exact hop, or a typed relationship
destination. Keep relationship indexing enabled to return relationship
hits. See [network and tool examples](../api-reference/openapi.md#guided-search).
In Go, use the same options with the existing search service.

```go
opts := search.DefaultSearchOptions()
opts.Limit = 2
guide, err := search.ParseGuidedTraversal(map[string]any{
    "startId": id, "type": "NEXT", "maxDepth": 3, "asOf": "2026-06-01",
}, opts.Limit)
if err != nil { return err }
opts.Guided = guide
result, err := svc.Search(ctx, "inspection", embedding, opts)
```

### Durable continuation

Supplying `n`, `qid`, `discard`, `mode`, `groupBy`/`group_by`, or
`rankedLimit`/`ranked_limit` enables the continuation shape. The procedure then
returns one column named `page`; ordinary calls without those fields retain the
legacy `YIELD node, score, ...` columns.

```cypher
CALL db.retrieve({query: 'authentication patterns', mode: 'ranked', limit: 50, n: 10})
YIELD page
RETURN page

CALL db.retrieve({qid: $qid, n: 10}) YIELD page RETURN page
CALL db.retrieve({qid: $qid, discard: true}) YIELD page RETURN page
```

`page.results` contains result maps. Grouped results include `group_key` and a
`passages` list. Page metadata includes `qid`, `has_more`, `position`,
`returned`, `discovered`, `total`, `expires_at`, `released`, `mode`,
`ranked_count`, `eligible_count`, `ranked_pool_exhausted`,
`collection_exhausted`, and `completion`. `candidate_pool_exhausted` means a
configured candidate boundary ended ranked expansion without proving full ranked
exhaustion. `eligible_population_exhausted` means the complete eligible
population was emitted, including natural exhaustion in `ranked` mode when the
producer proves there are no more ranked matches. `max_results_reached` means
the caller's explicit result ceiling ended the stream before full collection
exhaustion. See
[Search Continuation](../user-guides/search-continuation.md).

## `db.rretrieve` — retrieve + auto-rerank

Same input shape as `db.retrieve`, but reranks when the reranker is available. Use this when you want "always rerank if you can":

```cypher
CALL db.rretrieve({
  query:      'zero-trust security architecture',
  limit:      20,
  rerankTopK: 100
})
YIELD node, score, search_method
RETURN node.id, score, search_method
```

If no reranker is configured, behaves identically to `db.retrieve` (no error).

## `db.rerank` — standalone reranker

Use it when you already have candidates from another source (manual ranking, federated search, cached list) and want to apply the cross-encoder:

```cypher
CALL db.rerank({
  query:      'authentication patterns',
  candidates: [
    { id: 'doc1', content: '...', score: 0.92 },
    { id: 'doc2', content: '...', score: 0.81 }
    // score is optional; aliases: bi_score, rrf_score
  ],
  rerankTopK: 50
})
YIELD id, content, original_rank, new_rank, bi_score, cross_score, final_score
RETURN id, final_score
ORDER BY final_score DESC
```

`db.rerank` exercises the cross-encoder when one is configured (`NORNICDB_SEARCH_RERANK_ENABLED=true` plus a provider). Without a configured reranker the procedure still succeeds and returns candidates in pass-through order — the `cross_score` and `final_score` simply equal the input `score`, and rank order is unchanged. When a configured reranker fails, the call fails with `rerank failed (<reranker>)`; the provider's error is in the server log. Candidates must include a non-empty `id`; missing `content` is allowed but will hurt rerank quality when the reranker is on.

## `db.infer` — LLM generation

```cypher
CALL db.infer({
  prompt:      'Summarize: ' + $context,   // aliases: query
  model:       'llama3:70b',               // optional; defaults to manager config
  max_tokens:  256,
  temperature: 0.0,
  top_p:       1.0,
  top_k:       0,
  stop_tokens: ['<|eot|>']
})
YIELD text, structured, model, usage, latencyMs, finishReason
RETURN text, finishReason, latencyMs
```

Chat form (when the inference manager exposes a chat endpoint):

```cypher
CALL db.infer({
  model: 'gpt-4o-mini',
  messages: [
    { role: 'system', content: 'You are a concise assistant.' },
    { role: 'user',   content: 'List three graph DB design patterns.' }
  ],
  max_tokens: 200, temperature: 0.0
})
YIELD text, model, usage, finishReason
RETURN text, finishReason
```

Notes:

- If `text` is valid JSON, `structured` is its parsed form. Otherwise `structured` is null.
- `usage` is `{ prompt_tokens, completion_tokens, total_tokens }` when the provider returns it.
- `db.infer` requires an inference manager. If none is configured the procedure errors with `inference manager is not configured`.

## End-to-end RAG in one query

```cypher
CALL db.rretrieve({ query: $userQuestion, limit: 5 })
YIELD node, score
WITH collect(coalesce(node.content, toString(node))) AS context, $userQuestion AS q

CALL db.infer({
  prompt: 'Use only this context:\n' + apoc.text.join(context, '\n---\n')
        + '\n\nQuestion: ' + q + '\nAnswer:',
  max_tokens: 300,
  temperature: 0.0
})
YIELD text
RETURN text AS answer
```

## Argument shorthand

For one-off interactive use, `db.retrieve` accepts a string or `$param` directly and treats it as `{query: <value>}`:

```cypher
CALL db.retrieve('authentication patterns') YIELD node, score RETURN node, score
CALL db.retrieve($q) YIELD node, score RETURN node, score
```

This shortcut is not available on `db.rerank` or `db.infer`, both of which require explicit map arguments.

## When to use which

- "Just give me good results" → `db.retrieve` (or `db.rretrieve` if you want the rerank when available).
- "I already have candidates from somewhere else" → `db.rerank`.
- "I need the model's answer, not search hits" → `db.infer`.
- "I want everything in one transaction" → chain them in a single Cypher statement.

## Tuning knobs

| Knob                              | Where                                        | Effect                                                                          |
| --------------------------------- | -------------------------------------------- | ------------------------------------------------------------------------------- |
| `limit`                           | `db.retrieve` request                        | Number of results returned                                                      |
| `n`                               | `db.retrieve` continuation                   | Maximum logical results in one page                                             |
| `qid`                             | `db.retrieve` continuation                   | Opaque token returned by a previous partial page                                |
| `discard`                         | `db.retrieve` continuation                   | Releases the qid without returning results                                      |
| `maxResults` / `max_results`      | `db.retrieve` continuation                   | Optional cumulative stream ceiling                                              |
| `mode`                            | `db.retrieve` continuation                   | `ranked`, `ranked_then_id`, or `id`                                             |
| `groupBy` / `group_by`            | `db.retrieve` continuation                   | Groups children by one flat string property                                     |
| `rankedLimit` / `ranked_limit`    | `db.retrieve` continuation                   | Explicit ranked boundary before the complete catalogue tail                     |
| `minSimilarity`                   | `db.retrieve` request                        | Drops vector results below this cosine score                                    |
| `types` / `labels`                | `db.retrieve` request                        | Restricts to specific labels                                                    |
| `filters` / `propertyFilters`     | `db.retrieve` request                        | Restricts by node property values                                               |
| `candidateTarget`                 | `db.retrieve` request                        | Candidate depth requested from each retrieval branch                            |
| `adaptiveOverfetch`               | `db.retrieve` request                        | Enables adaptive widening toward the candidate target                           |
| `rrfK`                            | `db.retrieve` request                        | Reciprocal-rank fusion constant                                                 |
| `vectorWeight` / `bm25Weight`     | `db.retrieve` request                        | Relative contribution of each retrieval branch                                  |
| `minRRFScore`                     | `db.retrieve` request                        | Drops fused results below this score; use `0` to retain deep single-branch hits |
| `fallbackEnabled`                 | `db.retrieve` request                        | Allows or forbids fallback after empty hybrid retrieval                         |
| `rerankTopK`                      | `db.retrieve` / `db.rretrieve` / `db.rerank` | Pool size sent to the cross-encoder in one request; `db.rerank` and one search also cap their returned rows at it, while `db.rretrieve` reranks successive pools of its fused order (one stable pool per admitted batch of rows) |
| `rerankMinScore`                  | same                                         | Floor on `final_score` after rerank                                             |
| `temperature` / `top_p` / `top_k` | `db.infer`                                   | Sampling controls; lower = more deterministic                                   |
| `max_tokens`                      | `db.infer`                                   | Length cap                                                                      |

## Failure modes worth knowing

- **Empty results.** Most often: index missing, no embedder configured, or `minSimilarity` too high. `db.retrieve` returns zero rows rather than error.
- **`query is required`.** You called `db.retrieve` with a map that doesn't have `query` (or `text`).
- **`db.rerank requires non-empty candidates`.** You passed an empty list. Make sure your candidate-gathering subquery actually produced rows before calling.
- **`inference manager is not configured`.** `db.infer` only works when the deployment has an LLM connector wired up. Check the runtime config.
- **Reranker degrades silently.** If reranking fails or is unavailable, the engine returns the pre-rerank ranking and sets `search_method` to the non-rerank path. Don't expect a hard error.

## Configuration recap

```bash
# Hybrid + adaptive RRF — no extra config; on by default
# Reranking
export NORNICDB_SEARCH_RERANK_ENABLED=true
export NORNICDB_SEARCH_RERANK_PROVIDER=local      # local | ollama | openai | http
export NORNICDB_SEARCH_RERANK_MODEL=bge-reranker-v2-m3-Q4_K_M.gguf
export NORNICDB_SEARCH_RERANK_API_URL=...         # for provider=http (Cohere, TEI, ...)
export NORNICDB_SEARCH_RERANK_API_KEY=...
```

For per-database reranking, use the canonical
`db.nornic.search.rerank.{enabled,provider,model,api.url,api.key}` settings in
the YAML `databases:` map or `PUT /admin/databases/{name}/config`. The
`NORNICDB_SEARCH_RERANK_*` variables above remain supported global environment
alternatives. Per-database reranker changes hot reload by rebuilding only that
database's search service; API keys are redacted from settings responses.

Inference (`db.infer`) provider configuration is part of NornicDB's heimdall/inference subsystem and is configured separately from search.

## See also

- `nornicdb-vector-search` — the vector and full-text indexes the retrieval procedures sit on top of.
- `nornicdb-managed-embeddings` — generating the embeddings consumed by retrieval.
- `nornicdb-knowledge-policies` — suppression and decay scoring that filter the candidates retrieval sees.
