# Search Continuation

NornicDB exposes one durable START/PULL/DISCARD contract through HTTP, native
gRPC, and the existing `db.retrieve` Cypher procedure. The opaque qid is shared
by these adapters when they use the same server process, authenticated
principal, and canonical database.

## Operations

| Operation | Fields                 | Result                                       |
| --------- | ---------------------- | -------------------------------------------- |
| START     | query/options plus `n` | First page and a qid while more work may remain |
| PULL      | `qid`, `n`             | Deterministic page at the token position     |
| DISCARD   | `qid`, `discard: true` | Releases the retained stream                 |

`n` is a page size. In `ranked` mode, `limit` is the initial retrieval depth,
not a lifetime ceiling. `max_results` is the optional explicit lifetime
ceiling. A terminal response has `has_more: false` and no next qid; inspect
`completion` to distinguish true exhaustion from a configured candidate budget
or a requested result ceiling.

In progressive ranked mode, a full buffered page returns immediately without
searching ahead to prove that another row exists. `has_more: true` means the
cursor is not known to be finished; it does not promise another nonempty page.
A later pull may return zero rows with `has_more: false`. Clients continue using
the returned qid until that terminal response, or explicitly discard it.

When fewer than `n` rows are buffered, a pull retrieves more until it can return
`n` rows or the search finishes. Expansion is demand driven; this does not add
a background population worker. Repeated tokens retain the same row positions,
although exhaustion and discovered-count metadata can advance as work finishes.

## Modes

| Mode             | Population                                         | Order                          |
| ---------------- | -------------------------------------------------- | ------------------------------ |
| `ranked`         | Progressively discovered canonical ranked hits     | Append-only ranked expansions  |
| `ranked_then_id` | Ranked prefix, then every other eligible result    | Ranked prefix, then logical ID |
| `id`             | Every eligible result without embedding or ranking | Logical ID                     |

`ranked_limit` fixes the ranked prefix in `ranked_then_id`. `group_by` names a
flat property containing a nonempty UTF-8 string. Grouping happens before
pagination: one logical asset consumes one page slot, while its ordered
`passages` collection retains matching child nodes. Grouping applies to
`ranked_then_id` and `id`, which build their population before the first page;
`ranked` mode pages hits as they are discovered, so `group_by` with `ranked`
(or with no `mode`, which is `ranked`) is an error. For grouped ranked results,
use `ranked_then_id`: its ranked groups come first, and a client that wants
only those stops at the first row whose `phase` is `catalog`.

`ranked_pool_exhausted` is conservative. It is `true` for `id` mode or when all
participating retrieval branches establish exhaustion without truncating their
candidate prefixes. A short approximate, filtered, or fused result does not
establish exhaustion. `ranked_limit` still selects a fixed ranked prefix; it
does not prove that further ranked candidates do not exist.

For a ranked continuation, `rerankTopK` sets the maximum number of candidates
in each Stage-2 reranking window. Rows beyond the first window remain reachable.
A deeper pull admits newly retrieved rows into new windows. The stream retains
each decision under the original query, including filtered rows, omitted rows
and failed windows. Earlier windows keep their order and scores without another
provider call, also when a later step finds other hits, falls back to another kind of search
or has no reranker any more. `rerankMinScore` applies inside each successfully reranked window.
Excluded rows do not consume page slots. Completion still depends on retrieval
exhaustion, `max_results`, `ranked_limit`, or an explicit candidate budget.

For a long query, retrieval fuses the chunk results before reranking. The
provider scores each new window once per distinct retained query chunk, up to
`NORNICDB_SEARCH_QUERY_MAX_CHUNKS` calls (32 by default). Each row keeps its
highest score across chunks, with ties in fused order. As soon as the answer to one chunk
is only an order without scores, the best place in any answer decides instead. A match in
the last chunk can therefore move a row to the front of its window. If any
chunk fails or returns an invalid response, the whole window keeps its fused
order and scores and the continuation reports a fallback.

When `ranked` mode reaches the natural end of an exact producer without a
candidate-budget boundary, the terminal page reports
`completion: "eligible_population_exhausted"`,
`ranked_pool_exhausted: true`, and `collection_exhausted: true`. This is the
same terminal reason used by complete modes when their full eligible population
has been emitted.

When `max_results` ends a stream before the complete eligible population is
emitted, the terminal page reports `completion: "max_results_reached"` and
`collection_exhausted: false`. `eligible_count` remains the discovered complete
population for `id` and `ranked_then_id`, so clients can distinguish a caller
ceiling from true collection exhaustion.

Progressive ranked continuation deepens short batches using the prepared query
embeddings, including each chunk of a multi-chunk query. A single short batch is
not treated as completion. If repeated deeper requests do not increase an
approximate vector or hybrid ranked producer's prefix, the stream stops at the
stable prefix and reports `completion: "candidate_pool_exhausted"` with
`ranked_pool_exhausted: false`. Exact BM25 producers and opaque integrations
still require proven exhaustion, an explicit candidate-budget signal, or an
explicit ceiling. The engine does not impose an arbitrary candidate ceiling:
retrieval may deepen to the searchable population. Go and Cypher callers may set
`MaxCandidateLimit` to impose a lower per-request budget. If that budget is
reached without proven exhaustion, an explicit candidate-budget signal, repeated
approximate-producer non-growth, or the requested `max_results`, the operation
fails with the existing capacity error instead of returning a falsely exhausted
page. HNSW establishes exhaustion only when its pre-filter candidate heap covers
the live index (excluding deleted entries) and the returned prefix is not
truncated. Unavailable embedding or retrieval branches do not prevent an exact,
selected BM25 fallback from completing. Replaying a candidate-budgeted request
does not increase its budget.

## HTTP

```http
POST /nornicdb/search
Content-Type: application/json

{
  "database": "nornic",
  "query": "sunset beach",
  "labels": ["Image"],
  "mode": "ranked_then_id",
  "group_by": "asset_id",
  "include_properties": ["title", "description", "asset_id"],
  "exclude_properties": ["raw_payload"],
  "limit": 500,
  "ranked_limit": 5000,
  "n": 50
}
```

The initial request's property projection is retained by the continuation;
pulls cannot broaden it. `exclude_properties` takes precedence when a key also
appears in `include_properties`.

Pull and discard use the same endpoint:

```json
{ "qid": "opaque-signed-token", "n": 50 }
```

```json
{ "qid": "opaque-signed-token", "discard": true }
```

When no continuation fields are supplied, HTTP preserves its legacy array
response. It gives the search method in the `X-NornicDB-Search-Method` header
and a fallback reason, when present, in `X-NornicDB-Search-Fallback-Reason`. A continuation request returns an
object containing `results`, `qid`,
`has_more`, `position`, `returned`, `discovered`, `total`, `expires_at`,
`search_method`, `fallback_triggered`, `fallback_reason`, `mode`, `ranked_count`,
`eligible_count`, `ranked_pool_exhausted`, `collection_exhausted`, and
`completion`.

## Native gRPC

Set `SearchTextRequest.n` to start. Send `SearchTextResponse.qid` in a later
request with a new `n`, or set `discard`. The additive request fields are
`qid`, `n`, `discard`, `max_results`, `mode`, `group_by`, `ranked_limit`,
`include_properties`, and `exclude_properties`. The property projection from
the start request is retained for every page; exclusion wins over inclusion.
`SearchHit` adds `phase`, `group_key`, and repeated `passages`. Native gRPC
uses the same `SearchHit` message for grouped child passages, so per-hit
metadata is preserved on both parent and child results.

## Cypher and Bolt drivers

Continuation-enabled `db.retrieve` calls return one `page` column:

```cypher
CALL db.retrieve({query: $query, mode: 'ranked', limit: 50, n: 10})
YIELD page RETURN page
```

Resume after reconnecting with any standard Neo4j driver:

```cypher
CALL db.retrieve({qid: $qid, n: 10}) YIELD page RETURN page
```

Ordinary `db.retrieve` calls without continuation options retain their existing
`node`, `score`, `rrf_score`, `vector_rank`, `bm25_rank`, `search_method`, and
`fallback_triggered` columns, plus `fallback_reason` when the requested search
path changed, `matches`, and `rerank_score`, the reranker's score or null. Each of a page's `results` (and their `passages`)
has the same `matches`: what made the hit match and where it lies in its
properties (see the Cypher RAG procedures guide). Bolt's standard numeric qid remains local to a
connection and transaction; it is not the opaque durable qid. A continuation
START also publishes the opaque token as additive `durable_qid` metadata on
Bolt's `RUN` `SUCCESS` message when more results exist.

`fallback_reason` is a stable diagnostic code, not a provider error string.
Current values are `query_embedding_failed`, `query_embedding_unavailable`,
`no_embedder`, `no_hybrid_results`, `hybrid_search_failed`, and, when a
requested rerank didn't order the results, `rerank_failed` (also when the reranker can't be reached),
`rerank_scores_flat` and `rerank_no_candidates`, and `rerank_min_score_not_applied`
when it ordered them without scores to compare `rerankMinScore` with, and `query_chunks_dropped`
when a long query had more chunks than `NORNICDB_SEARCH_QUERY_MAX_CHUNKS` (the
page then reports `query_chunks_searched` and `query_chunks_total`). This keeps
provider credentials and response bodies out of caller-visible metadata while
the corresponding warning log retains the operational error. A reason stays for the
whole continued search: later steps add to it and never clear it.

`fallback_reason` is also `min_rrf_score` when fused results under
`minRRFScore` were dropped and fewer than the limit remain.

## Security, consistency, and lifetime

Durable continuation is disabled by default. Operators enable it by setting
`memory.search_cursor_max` to a positive process-wide cursor limit, or by
setting `NORNICDB_SEARCH_CURSOR_MAX`. Zero means disabled.
`memory.search_cursor_ttl` (or `NORNICDB_SEARCH_CURSOR_TTL`) sets the fixed
lifetime in milliseconds and defaults to `300000` (five minutes). Ordinary
searches without continuation fields are unaffected when the feature is
disabled.

`n` on START and PULL must be a positive integer at most
`memory.search_cursor_max_page_size` (or
`NORNICDB_SEARCH_CURSOR_MAX_PAGE_SIZE`). The default maximum is **500**;
set a positive integer to raise or lower it. This page limit is separate from
the initial retrieval `limit` and the overall `max_results` ceiling.
HTTP and Cypher page maps advertise `max_page_size`, including on START.
Native gRPC advertises it in the `max_page_size` response header metadata,
without changing the protobuf response.

An oversized page returns HTTP 400 with `request_status: "page_size_exceeded"`
and `max_page_size`. Native gRPC returns `InvalidArgument` with an `ErrorInfo`
detail (`reason: "PAGE_SIZE_EXCEEDED"`, metadata `request_status`,
`max_page_size`, and `http_code: "400"`). Bolt returns
`Neo.ClientError.Statement.ArgumentError` with `request_status` and
`max_page_size` in FAILURE metadata; Cypher errors also identify
`page_size_exceeded` and the maximum in their message. A malformed qid retains
its existing invalid-continuation error. Retry a valid qid with a smaller `n`
after an oversized-page error.

Qids are signed, fixed-expiry, process-local tokens. Registry state stores a
keyed owner/database digest, not credentials. Pull and discard require the same
validated principal and canonical database. A different server instance cannot
resume a process-local qid, so multi-instance deployments require affinity.

Ranked streams preserve emitted membership, order, and score metadata while
hydrating current node values. Complete `id` and `ranked_then_id` populations
also bind the graph mutation revision and continuation policy generation; a
change invalidates the qid rather than returning an inexact eligible count.

Complete builds fail instead of truncating when scan, member, passage, retained
descriptor byte, build-duration, or concurrent-build limits are exceeded.
The shared registry additionally enforces global and per-owner active-stream
and reported retained-byte limits. Complete streams report their compact
descriptor bytes to this admission layer; streams that do not implement byte
reporting are still governed by stream-count limits.

Continuation errors have stable protocol mappings:

| Condition                             | HTTP                                                   | Native gRPC          | Bolt/Cypher over Bolt                            |
| ------------------------------------- | ------------------------------------------------------ | -------------------- | ------------------------------------------------ |
| Disabled                              | `409 continuation_disabled`                            | `FailedPrecondition` | `Neo.ClientError.Statement.UnsupportedOperation` |
| Capacity saturated                    | `503 continuation_saturated`, `Retry-After`, retryable | `ResourceExhausted`  | `Neo.TransientError.General.DatabaseUnavailable` |
| Expired, released, or invalidated qid | `410 continuation_gone`                                | `NotFound`           | `Neo.ClientError.Statement.EntityNotFound`       |
| Malformed or wrong-scope qid          | `400 continuation_invalid`                             | `InvalidArgument`    | client error                                     |

Wrong-scope qids are deliberately indistinguishable from malformed qids; the
server does not reveal whether another owner or database has a matching cursor.

Prometheus exposes `nornicdb_search_cursors_active`,
`nornicdb_search_cursor_retained_bytes`, and
`nornicdb_search_cursor_events_total{outcome}`. The outcome label is a closed
set and structured lifecycle events omit qids, owners, queries, and database
identifiers.

Complete builds prefer projected prefix streaming when the storage engine
supports it. During materialization the builder only decodes properties needed
for eligibility: `group_by`, filter keys, `type`, and temporal-constraint
fields. Page pulls still hydrate full nodes before returning results. Requests
with an `AuthorizeNode` callback use full-node streaming because the callback
may inspect arbitrary properties. Engines without streaming support use
`AllNodes` fallback, whose temporary full node slice is outside retained
descriptor admission; operators using a fallback engine must budget for that
additional build-time memory.

### Stream lifetime

Reading the last page releases the stream's count and retained-byte capacity
immediately. Earlier qids then return `continuation_gone` on PULL; deterministic
replay is available only while the stream is active. DISCARD with any valid
same-owner/database qid succeeds after completion, a previous discard, expiry,
invalidation or database drop. It never releases another stream's capacity.

If a PULL returns a cancellation or deadline-exceeded error during page
production, the previously issued qid remains active. Retry that same qid with a
fresh request/context to resume at the same position. The failed attempt does
not advance the cursor or extend its fixed TTL. Other producer errors retire
the stream and release its capacity.

Once a produced page is handed to the transport, failed delivery retires its
stream, including a disconnect or timeout during delivery. HTTP detects delivery
failure outside the timeout middleware's response buffer. Successfully delivered
qids remain usable across requests/connections until a terminal outcome or their
fixed TTL. Abandoned catalog cursors invalidated by writes/backfill/policy changes
are collected by registry maintenance and before a capacity rejection. Database
reset/drop retires that database's cursors without closing the shared registry.

HTTP transactions, GraphQL and the search endpoint keep delivery ownership until
the response's cursor references are written and its final page flush succeeds.
Bolt recognizes cursor references in encoded records, including pages returned
as JSON text or nested values. RUN metadata does not acknowledge a page: PULL
must deliver its records. A FAILURE requiring RESET immediately retires
undelivered pages; references already delivered remain resumable. Partial
DISCARD retires references in the selected records using the same record encoder.
Projected or selected results that omit a cursor reference release that page's
admission when the response/result ends. Independent records and statements keep
separate delivery ownership. A reset/drop also invalidates a service's pending
first-page preparation, so old work cannot publish a cursor afterward.

Pure one-shot `db.rretrieve($request)` calls retain result caching. Eligibility
uses the same evaluated continuation options as execution; START/PULL/DISCARD
always reach the registry. Qids bound their self-contained database-name payload
to 64 KiB and reject longer encoded input before allocating decoded storage.
