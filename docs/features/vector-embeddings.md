# Vector Embeddings

**Automatic embedding generation for semantic search.**

## Overview

NornicDB automatically generates vector embeddings for nodes, enabling:

- Semantic similarity search
- Hybrid search (vector + text)
- Automatic relationship inference
- Clustering and categorization

**Storage model:** NornicDB-managed embeddings are stored on nodes in `ChunkEmbeddings` (the first chunk is the main embedding). Client-managed vectors (e.g. via Qdrant gRPC) are stored in `NamedEmbeddings`.
See `docs/architecture/embedding-search.md` for details.

## Embedding Providers

| Provider       | Latency   | Cost | Quality |
| -------------- | --------- | ---- | ------- |
| Ollama (local) | 50-100ms  | Free | High    |
| OpenAI         | 100-200ms | $$$  | Highest |
| OrcaRouter     | Network-dependent | Usage-based | Model-dependent |
| Voyage AI      | 100-200ms | $$$  | Highest |
| Local GGUF     | 30-80ms   | Free | High    |

## Configuration

### Ollama (Recommended)

```bash
# Start Ollama
ollama serve

# Pull embedding model
ollama pull mxbai-embed-large

# Configure NornicDB
export NORNICDB_EMBEDDING_ENABLED=true
export NORNICDB_EMBEDDING_PROVIDER=ollama
export NORNICDB_EMBEDDING_API_URL=http://localhost:11434
export NORNICDB_EMBEDDING_MODEL=mxbai-embed-large
export NORNICDB_EMBEDDING_DIMENSIONS=1024
```

### OpenAI

```bash
export NORNICDB_EMBEDDING_PROVIDER=openai
export NORNICDB_EMBEDDING_API_KEY=sk-...
export NORNICDB_EMBEDDING_MODEL=text-embedding-3-small
```

### OrcaRouter

OrcaRouter uses the existing generic embedding settings; there are no
Orca-specific environment variables. Selecting `orca` supplies the API URL,
model, and dimension defaults, while explicit generic values override them.

```bash
export NORNICDB_EMBEDDING_ENABLED=true
export NORNICDB_EMBEDDING_PROVIDER=orca
export NORNICDB_EMBEDDING_API_KEY=your-orca-key
# Defaults:
# NORNICDB_EMBEDDING_API_URL=https://api.orcarouter.ai
# NORNICDB_EMBEDDING_MODEL=openai/text-embedding-3-small
# NORNICDB_EMBEDDING_DIMENSIONS=1536
```

### Voyage AI

```bash
 export NORNICDB_EMBEDDING_PROVIDER=voyage
export NORNICDB_EMBEDDING_API_KEY=pa-...
export NORNICDB_EMBEDDING_MODEL=voyage-4-large
export NORNICDB_EMBEDDING_DIMENSIONS=1024
```

For provider-managed document chunking, add `NORNICDB_EMBEDDING_MODE=contextualized` and use `voyage-context-4`. See [Voyage AI](../advanced/embeddings/voyage-ai.md).

### Local GGUF

```bash
export NORNICDB_EMBEDDING_PROVIDER=local
export NORNICDB_EMBEDDING_MODEL=mxbai-embed-large    # filename stem under NORNICDB_MODELS_DIR
export NORNICDB_MODELS_DIR=/models                   # directory containing the .gguf files
export NORNICDB_EMBEDDING_GPU_LAYERS=-1              # auto-detect
```

The local provider resolves the model file as `${NORNICDB_MODELS_DIR}/${NORNICDB_EMBEDDING_MODEL}.gguf`.

### Which properties are embedded

By default, the embedding worker builds text from **all node properties** and **node labels**. Managed embedding metadata is stored internally (`EmbedMeta`) to avoid property namespace pollution. You can limit this so that only specific properties are used, or exclude others.

**Use cases:**

- **Embed only one field** (e.g. `content`) so you don’t re-embed stored vectors or noisy fields.
- **Exclude internal or large fields** (e.g. `internal_id`, `raw_html`) from the text sent to the embedder.

**YAML** (in your config file under `embedding_worker`):

```yaml
embedding_worker:
  properties_include: [content] # Only these keys (empty = all)
  properties_exclude: [internal_id, raw_html]
  include_labels: true # Prepend labels (default: true)
```

**Environment variables:**

```bash
# Embed only the "content" property (and labels)
export NORNICDB_EMBEDDING_PROPERTIES_INCLUDE=content

# Embed only content and title
export NORNICDB_EMBEDDING_PROPERTIES_INCLUDE=content,title

# Exclude internal fields (all other properties still embedded)
export NORNICDB_EMBEDDING_PROPERTIES_EXCLUDE=internal_id,raw_html

# Omit labels from embedding text (e.g. when using a single field)
export NORNICDB_EMBEDDING_INCLUDE_LABELS=false
```

If `properties_include` is set, only those keys are used (and exclude still applies). If only `properties_exclude` is set, all properties except those keys are used. See [Configuration Guide](../operations/configuration.md#embedding-text-which-properties-are-used) for full details.

These lists also scope the property map supplied to structured embedding providers. With both lists empty the worker reads the full node. An authorization predicate can inspect other fields locally, but the provider receives only the selected properties. A successful embedding writes the vector and its metadata and preserves every stored property. Relationship embeddings follow the relationship-specific include and exclude lists, which default to the node settings.

### Which nodes are automatically embedded

Managed embedding admits all user nodes by default. To limit the pending queue by node label, configure:

```bash
export NORNICDB_EMBEDDING_LABELS_INCLUDE=Document,Chunk
export NORNICDB_EMBEDDING_LABELS_EXCLUDE=AuditLog,Job
```

The YAML equivalents under `embedding_worker` are `eligible_labels: [Document, Chunk]` and `excluded_labels: [AuditLog, Job]`. At least one eligible label must match when the include list is nonempty; any excluded label blocks the node even if another label is eligible. An empty include list allows all labels, including unlabeled nodes. Filtering applies to every way by which a node comes to the queue, retries included, and is checked once more right before its text is sent. Filtered nodes do not enter the provider queue or contribute to pending/processed counts.

Per-database overrides use `db.nornic.embedding.labels.include` and `db.nornic.embedding.labels.exclude` via `PUT /admin/databases/{db}/config`. They override the global lists independently and require a process restart to take effect; `pendingRestart` reports this state. Changing the filter removes disallowed *pending* markers on startup refresh, but does not remove vectors already stored on nodes. Rebuild or clear those embeddings explicitly if the existing vector index must reflect the new policy. `NORNICDB_EMBEDDING_INCLUDE_LABELS` is unrelated: it only controls whether labels appear in the text sent to the provider.

## Automatic Embedding

### On Node Creation

When a node is created, embeddings are generated automatically:

```go
node, err := db.CreateNode(ctx, []string{"Document"}, map[string]any{
    "title":   "Machine Learning Basics",
    "content": "An introduction to ML concepts...",
})
// Embedding is generated asynchronously
```

The worker is woken once the writes have paused for `NORNICDB_EMBED_TRIGGER_DEBOUNCE` (2 seconds by default). So a text that is written several times in a row is usually sent once. A worker that is already at work, for other texts, takes up each state that it finds, and then such a text can be sent a few times. Texts that arrive one by one then go out in small requests, often each in one of its own; a longer `NORNICDB_EMBED_BATCH_DELAY`, the rest after each request, collects more of them if the provider takes several texts in one request. While clients write without a pause, the worker is woken twice that time after the first write, and again. `0s` wakes it with every write. How soon a text is sent after that depends on the texts that wait before it, on `NORNICDB_EMBED_BATCH_DELAY`, and on running HTTP statements, to which the worker gives way.

With asynchronous writes a text can be read by the worker only when its buffer is written. A text whose buffer is written later than the last wake-up waits for the next write, or for the scan every `NORNICDB_EMBED_SCAN_INTERVAL`. With the default settings the buffer is written long before. Nodes written directly on a storage engine with `BulkCreateNodes` wake nobody either.

### On Node Creation

```go
result, err := db.ExecuteCypher(ctx, `CREATE (n:KnowledgeFact {
    content: "User prefers dark mode for coding",
    title: "Preference"
}) RETURN n`, nil)
// Embedding is generated automatically from content + title
```

## Embedding Queue

Embeddings are processed asynchronously for performance:

```go
// Check queue status
if status := db.EmbedQueueMonitoringStats(ctx); status != nil {
    fmt.Printf("Pending: %d\n", status.Pending)
    fmt.Printf("In flight: %d\n", status.InFlight)
}
```

### Monitor Queue

```bash
curl http://localhost:7474/status | jq .embeddings
```

```json
{
  "enabled": true,
  "provider": "ollama",
  "model": "mxbai-embed-large",
  "pending": 42,
  "processed_total": 15234,
  "errors": 0
}
```

### Trigger Regeneration

```bash
# Regenerate managed embeddings in one database
curl -X POST 'http://localhost:7474/nornicdb/embed/trigger?regenerate=true&database=mydb' \
  -H "Authorization: Bearer $TOKEN"
```

The optional `database` parameter limits clearing to a concrete database and
its vector index. Other databases retain their embeddings and the shared
worker keeps running. The request requires database read/write access and
administrator permission. Unknown databases return 404; composite databases
must be targeted through a constituent. The 202 response includes the selected
database. Regeneration runs asynchronously; worker statistics remain server-wide.
Omitting `database` preserves the legacy regeneration behavior.

Clearing is per node and not atomic: the reset scans the selected nodes that
currently hold managed vectors, clears each one through its own node update, and
reports the number of nodes it actually cleared. A stored record the scan cannot
decode, or that does not belong to the key holding it, fails the reset before any
node is cleared; a node the reset cannot read or write stops it and returns the
number already cleared together with the error, so a partial reset is never
reported as complete (re-run it to finish). Hidden (suppressed) stored nodes are
cleared too, and each cleared node is queued for regeneration by its own update,
so a reset never rebuilds the pending queue of another database or namespace.

### Recover Terminal Failures

What happens to a node whose text got no vector depends on what the provider says:

- **The provider is away or refuses everybody:** no connection, an answer that breaks off, 401, 402,
  403, 404, 409, 425, 429, 502, 503, 504. No text counts this as its own failure. The provider is
  left alone for 2, 4, 8 ... up to 60 seconds, or for as long as it asks for (`Retry-After`, at
  most 15 minutes; only Voyage's is read), for new texts too. After that it gets a call with one
  text, and with each success the calls double until they are full again. Databases with another
  provider go on.
- **The text is refused:** 400, 413, 422 and any other 4xx, or no usable vector. This counts, and
  after `NORNICDB_EMBED_MAX_RETRIES` retries the text is given up. A wrong setting that the
  provider answers in this way, such as another number of dimensions, therefore gives texts up
  as well: correct it, and then retry them as below. A failed save of the vectors counts too.
- **Nobody can know:** 408, 500 and any other 5xx, the time limit, or an answer that can't be
  read, such as the page of a proxy. This does not count either.

These waits are the earliest time of the next try, as new texts go first. With several workers
each can ask with one text if the provider answers slowly. If many texts in a row fail while others
would not, those behind them wait as well. A provider that is exchanged in the settings of a
database is asked when the wait is over. A restart, or a reset of the worker, forgets the wait.
Relationships have their own worker, which waits 30 seconds after a failure.

A text that fails by itself in the first or the last way goes behind the others, and is never given
up. It is tried ever more rarely. It is counted in `pending` of `/nornicdb/embed/stats`, which stays
above 0, and each try by itself in `failed`. It is not in the list of failures below. Which text it
is and why it fails is in the server's log, at each try by itself: `Failed to embed node <id>, it
stays pending and is tried again in <time> at the earliest: <answer>`. A call for several texts that
fails has one line without their IDs, as it says nothing about any of them.

List and retry the texts that were given up:

```bash
curl 'http://localhost:7474/nornicdb/embed/failures?limit=100' \
  -H "Authorization: Bearer $TOKEN"

# Retry selected nodes. Use an empty body or empty node_ids to retry all.
curl -X POST http://localhost:7474/nornicdb/embed/retry-failures \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"node_ids":["picture-123"]}'
```

### Pause and Resume Automatic Embedding

An administrator can pause automatic embedding while the databases stay in use, for
example to stop the cost of a provider, for maintenance or while much is imported:

```cypher
CALL apoc.embedding.pause()  YIELD paused, pending
CALL apoc.embedding.resume() YIELD paused, pending
CALL apoc.embedding.status() YIELD paused, pending
```

```bash
curl -X POST http://localhost:7474/nornicdb/embed/pause  -H "Authorization: Bearer $TOKEN"
curl -X POST http://localhost:7474/nornicdb/embed/resume -H "Authorization: Bearer $TOKEN"
curl http://localhost:7474/nornicdb/embed/status         -H "Authorization: Bearer $TOKEN"
# {"paused": true, "pending": 42}
```

- **Names.** The three procedures are [NornicDB extensions](apoc-functions.md#nornicdb-extensions);
  Neo4j has no such command. The [APOC configuration](apoc-functions.md) can switch them
  off as any other `apoc.*` procedure, for example with `apoc.embedding.*: false`; the
  HTTP routes stay. A plugin can't replace them.
- **Scope.** The pause holds for all databases of the server. The calls can be made in
  any database, `system` included; in a composite database they need a `USE` with one
  of its constituents, as every `CALL` does. They need an administrator who may use all
  databases. With fine-grained access control the actions `embedding.pause`,
  `embedding.resume` and `embedding.status.read` decide instead: whoever has one for all
  databases may use it, an administrator or not.
- **While paused,** no further text of a node or relationship is let through to the provider.
  That holds from the answer to the pause on, also for the rest of a long text or of a
  batch that was being sent. A request that is with the provider already is finished, and
  its vectors are saved. All others stay pending, and none is dropped or marked as failed.
  Nodes that are written meanwhile join them. Relationships for relationship search wait
  as well.
- **Where "with the provider" begins.** The server asks for the last time when the
  connection to the provider is ready, right before the first byte of the text. From then
  on the request counts as with the provider, and its text is sent to the end, also if the
  pause answers in between. That is the permission to hand the text over, not a receipt:
  if the connection breaks after it, nobody can tell whether the text has arrived, and it
  counts as a failed attempt. So a request that still waits for its connection when the
  pause answers does not send its text, and one that the service redirects (307, 308) or
  that has to be repeated does not send it again. A provider that an application brings is asked
  for before each call. So is a local model before each text; one that waits for the model
  by then may still be worked on, and does not leave the server.
- **A text can be sent, and paid for, more than once:** if it takes several requests and
  one of them may not leave or fails, if its node is written while it is with the
  provider, or if a request fails after the provider has worked on it. It then starts
  anew. The parts that are still in the embedding cache of the server
  (`NORNICDB_EMBEDDING_CACHE_SIZE`) are not sent again. Voyage does not use that cache
  for the texts of nodes, and a provider that is set for one database has none.
- `pending` counts the nodes that wait, those in work included, but not the
  relationships. A number that stays the same does not mean that no node is in work: the
  provider can be slow. `stats.in_flight` of `/nornicdb/embed/stats` shows that. With
  write-behind (`NORNICDB_ASYNC_WRITES_ENABLED`) a failed node that is deleted leaves the
  number when the deletion is written to the store.
- **After the resume** all pending nodes are embedded. A node that the provider refuses
  is tried again and then listed as failed, as always.
- **One database only.** `db.nornic.embedding.enabled=false` in
  `PATCH /admin/databases/<name>/config` switches automatic embedding of one database
  off, without a restart, its relationships and the retries of its failed nodes
  included. That also holds if the database is stopped at that moment. The nodes of a
  database that is switched off are not in `pending`, because a resume does not embed
  them. When it is switched on again they count as soon as the server has looked through
  its nodes, also during a pause.
- **A stopped database** (`STOP DATABASE`, with fine-grained access control) is not
  embedded, neither its nodes nor its relationships, and they are not in `pending`. When
  it is started they are taken up without a further step. The vectors of a request that
  was with the provider when it was stopped are still saved. The same holds for nodes
  whose database does not exist yet, for example after an offline import: `CREATE
  DATABASE` takes them up, and so does the restore of a backup that has the database.
- **What counts is the moment of the request.** A text is sent only if its database is
  switched on and started, no excluded label applies, and the server is not paused. The
  server checks that before each request, with the node as it is stored then. So a node
  that is deleted, gets an excluded label or loses its database while it waits for its
  turn is not sent.
- **The state is stored** in the `system` database. A server that was paused starts
  paused, before anything is embedded, also with another provider or model. It takes
  effect at once: in an explicit transaction, `ROLLBACK` does not undo it. A restore of
  a backup changes neither a pause nor its absence. If the stored state cannot be read,
  the server starts paused and logs it. It is stored like any other commit: with the
  default write-ahead log settings, a power cut right after the answer can lose the
  last change. See [Durability](../operations/durability.md).
- **Not affected** are queries and searches, questions that are embedded for a search
  (`db.retrieve`, `db.index.vector.embed`) and writes `WITH EMBEDDING`.
- **Trigger, regeneration and retry** (`/nornicdb/embed/trigger`,
  `/nornicdb/embed/retry-failures`, the GraphQL mutation `triggerEmbedding`) are
  accepted while paused, and their nodes wait.
  A regeneration is answered with `202`: it was accepted. The old vectors are removed in
  the background, and vector search does not find those nodes until they are embedded
  again after the resume. Without fine-grained access control a server in memory or in a
  cluster can't remove them: there the old vectors stay, and nothing is embedded again.
  With fine-grained access control the regeneration of one database and a retry are sent
  with the rights of the caller. If the server is started again before those nodes are
  embedded, they are listed as failed, and `/nornicdb/embed/retry-failures` takes them up.
- **In a cluster** each server embeds its own copy of the data, a standby too. So each
  server is paused and resumed by itself.
- `/nornicdb/embed/stats` shows `stats.paused`, and the Embeddings page of the browser
  the status "Paused". Where automatic embedding is not enabled there is no `stats`, and
  the page shows "Disabled", also when the server is paused. That route gives the count
  100 ms and answers `503` if it takes longer, which can happen when very many nodes
  wait, for example 200,000; `/nornicdb/embed/status` counts to the end.

## Manual Embedding

### Embed Query

```go
// Generate embedding for search query
embedding, err := db.EmbedQuery(ctx, "What are the ML basics?")
if err != nil {
    return err
}

// Use for vector search
results, err := db.HybridSearch(ctx, "", embedding, nil, 10)
```

### Embed on Request in Cypher

`db.index.vector.embed` returns one vector and stores nothing. It uses the embedding
settings of the database the statement runs in, and needs read access only:

```cypher
CALL db.index.vector.embed('red teapot') YIELD embedding RETURN embedding
```

**What the vector is for.** Some models embed a question and the document that answers it
differently. The vector is made for a question unless you say otherwise:

```cypher
CALL db.index.vector.embed('A red teapot of glazed clay', {inputType: 'document'}) YIELD embedding
RETURN embedding
```

`inputType` is `'query'` (the default) or `'document'`; any other option or value is an
error. Every provider accepts it. With one that makes no difference between the two
(Ollama, OpenAI, OrcaRouter and local GGUF models) both give the same vector. For a
provider that cuts documents itself, the text is one document with one piece, as in a write
`WITH EMBEDDING`. A long text is cut and its vectors are averaged, for both input types.

### Pictures and Other Content Parts

With a [multimodal model](../advanced/embeddings/voyage-ai.md#multimodal-documents-and-text-queries)
the same argument also takes a list of content parts, in the order in which the model
shall read them. One list gives one vector:

| Part | Content |
| --- | --- |
| `{type: 'text', text: …}` | a text that is not blank |
| `{type: 'image_base64', image_base64: …}` | a data URI, `data:image/png;base64,…`; PNG, JPEG, WEBP or GIF, up to 20 MB decoded |
| `{type: 'image_url', image_url: …}` | an `http` or `https` address, which the provider reads and NornicDB does not |

A list has at most 32,000 parts, and the request to the provider at most 30 MB. That is about
22 MB of pictures, and less where JSON needs several bytes for a character of a text. A
longer request is refused before anything is sent. The limits are NornicDB's own and hold for a
call; the model's limit in tokens is often reached earlier. A stored node has no limit for all
its parts together.

A STRING is always embedded as a text, also when it holds the JSON of such a list, as
`_embedding_content` of a node can: the vector then says nothing of the picture. Pass the list
itself.

One list holds pictures of one of the two kinds only. These are the parts that the property
[`_embedding_content`](../advanced/embeddings/voyage-ai.md#multimodal-documents-and-text-queries)
of a stored node takes. The embedding worker makes the same vector of them as a call with
`{inputType: 'document'}`. Two things are for a stored node only: it has no limit for the whole
list, and a value that is not a STRING, such as a date, is taken as the text it has in JSON.

Search with a picture. The third argument of `db.index.vector.queryNodes` and
`db.index.vector.queryRelationships` takes the parts directly, always as a question:

```cypher
// $picture: [{type: 'image_base64', image_base64: 'data:image/jpeg;base64,…'}]
CALL db.index.vector.queryNodes('product_pictures', 10, $picture) YIELD node, score
RETURN node.name, score
```

or with the vector, for example to use it twice:

```cypher
CALL db.index.vector.embed($picture) YIELD embedding
CALL db.index.vector.queryRelationships('catalogue_pictures', 10, embedding) YIELD relationship, score
RETURN relationship.page, score
```

Store the vector of a picture that stays where it is:

```cypher
MATCH (p:Product {name: 'teapot'})
CALL db.index.vector.embed([{type: 'text', text: p.name},
                            {type: 'image_url', image_url: 'https://example.com/teapot.jpg'}],
                           {inputType: 'document'}) YIELD embedding
CALL db.create.setNodeVectorProperty(p, 'picture', embedding)
RETURN p.name
```

`db.create.setRelationshipVectorProperty` does the same for a relationship.

- **A picture is not stored.** It is not in a log, a trace or the audit log. If a provider
  repeats it in an error in the spelling in which it was sent, it is taken out, and pieces of
  fewer than 8 characters of its data can stay. The answer of a call with content parts is not
  cached: the same call again is a new request to the provider. An answer for a text is cached
  as before.
- **Pass a picture as a parameter**, not inside the text of the statement. Logs leave texts in
  a statement out as well, but the server keeps the statement itself in memory.
- **A model for texts only** refuses a list before anything is sent.
- **Size of a request.** An HTTP request holds 10 MB at most, which is a picture of about
  7.5 MB; a larger one is answered with `400` and "invalid request body". Bolt takes
  pictures up to the 20 MB above. Over WebSocket one message holds 64 KB at most by default,
  so the client has to split the request, as Bolt allows.
- A call from Cypher is not held back by a
  [pause of automatic embedding](#pause-and-resume-automatic-embedding).
- `db.retrieve` and the other searches that also rank by words, and writes `WITH EMBEDDING`,
  take texts only.

### Pre-computed Embeddings

```go
// Store node with pre-computed embedding
db.ExecuteCypher(ctx, `CREATE (n:KnowledgeFact {
    content: $content
}) RETURN n`, map[string]any{
    "content": "Important information",
})
// Pre-computed embeddings can be set via the vector index API
```

## Embedding Dimensions

| Model                  | Dimensions | Memory/Vector |
| ---------------------- | ---------- | ------------- |
| mxbai-embed-large      | 1024       | 4KB           |
| text-embedding-3-small | 1536       | 6KB           |
| text-embedding-3-large | 3072       | 12KB          |

### Configuration

```bash
export NORNICDB_EMBEDDING_DIMENSIONS=1024
```

## Caching

### Embedding Cache

```bash
# Cache 10,000 embeddings in memory
export NORNICDB_EMBEDDING_CACHE_SIZE=10000
```

### Cache Behavior

- Identical text returns cached embedding
- Cache is LRU (Least Recently Used)
- Cache is not persisted across restarts

## Search with Embeddings

### Vector Search

```go
// Pure vector similarity search
results, err := db.FindSimilar(ctx, nodeID, 10)
```

### Hybrid Search

```go
// Combine vector + text search
results, err := db.HybridSearch(ctx,
    "machine learning",    // Text query
    queryEmbedding,        // Vector query
    []string{"Document"},  // Labels
    10,                    // Limit
)
```

### RRF Fusion

Results are combined using Reciprocal Rank Fusion:

```
RRF_score = Σ 1/(k + rank_i)
```

Where `k` is typically 60.

## Indexing

### Vector Index (Auto Strategy)

Embeddings are indexed using an auto-selected strategy:

- **GPU brute-force (exact)** when GPU is enabled and `N` is within the configured threshold
- **CPU brute-force (exact)** only when `NORNICDB_VECTOR_CPU_BRUTE_MAX_N` opts in below a chosen threshold
- **HNSW (ANN)** by default when GPU brute-force or clustering is not selected

```go
// Indexing/search strategy is selected automatically at runtime.
// HNSW parameters (when used) are tuned for quality/speed balance:
//   M: 16
//   efConstruction: 200
//   efSearch: 50
```

### Rebuild Index

```bash
curl -X POST http://localhost:7474/nornicdb/search/rebuild \
  -H "Authorization: Bearer $TOKEN"
```

## Best Practices

### Content Preparation

```go
// Good: Combine relevant fields
content := fmt.Sprintf("%s\n%s", title, description)
memory := &Memory{Content: content}

// Bad: Too little context
memory := &Memory{Content: "yes"}
```

### Batch Processing

With a configured `*nornicdb.DB`, a context with a deadline and a slice of
`*nornicdb.Node` values, use the standard library's `slices` package to group
writes. Each node gets a new ID. The wait checks the database queue, so
other producers may also affect how long it takes.

```go
// With an embedder configured, limit each group to 100 pending nodes.
for batch := range slices.Chunk(nodes, 100) {
    for _, node := range batch {
        if _, err := db.CreateNode(ctx, node.Labels, node.Properties); err != nil {
            return err
        }
    }
    if err := db.WaitForEmbeddings(ctx); err != nil {
        return err
    }
}
```

### Monitor Quality

```go
// Check embedding coverage
result, _ := db.ExecuteCypher(ctx, `
    MATCH (n)
    WHERE n.embedding IS NOT NULL
    RETURN count(n) as with_embedding
`, nil)
```

## Troubleshooting

### Embeddings Not Generating

1. Check embedding service:

   ```bash
   curl http://localhost:11434/api/embed \
     -d '{"model":"mxbai-embed-large","input":"test"}'
   ```

2. Check queue:

   ```bash
   curl http://localhost:7474/status | jq .embeddings
   ```

3. Check logs:
   ```bash
   docker logs nornicdb | grep -i embed
   ```

### Slow Embedding

1. Use GPU acceleration
2. Increase batch size
3. Use embedding cache
4. Consider local GGUF models

## Disabling vector search per database

The per-database setting `db.nornic.search.vector.enabled` (default `true`) is
the **strongest** memory-pressure lever: it prevents the in-memory ANN substrate
from being populated at all, even when embeddings exist on disk.
`NORNICDB_SEARCH_VECTOR_ENABLED` remains the supported global environment
alternative.

### Distinct from `NORNICDB_EMBEDDING_ENABLED`

| Flag                                    | Stops the embed worker? | Loads existing embeddings into RAM?  |  Vector queries work?   |
| --------------------------------------- | :---------------------: | :----------------------------------: | :---------------------: |
| `NORNICDB_EMBEDDING_ENABLED=true`       |           no            |                 yes                  |           yes           |
| `NORNICDB_EMBEDDING_ENABLED=false`      |           yes           | **yes** (user-set vectors stay live) |           yes           |
| `db.nornic.search.vector.enabled=false` |           no            |                **no**                | no (returns no results) |

`EMBEDDING_ENABLED=false` only stops automatic generation. User-set vectors written via `SET n.embedding = [...]`, `WITH EMBEDDING`, or external import are still durable in Badger and still iterated into the in-memory ANN substrate by today's search service. `SEARCH_VECTOR_ENABLED=false` is the stronger guarantee: those durable vectors are NOT iterated into RAM and no ANN strategy serves vector queries.

### Exports-only pattern

A common combination for downstream systems like Qdrant or Weaviate that keep their own vector indexes:

```yaml
memory:
  search_vector_enabled: false # don't load embeddings into NornicDB's ANN substrate
embedding:
  enabled: true # do generate them
```

NornicDB writes the embeddings to durable Badger storage; an external pipeline (e.g. CDC into Qdrant) consumes them. NornicDB itself never builds HNSW / IVF / GPU brute-force structures and `db.index.vector.queryNodes` returns empty results with a WARN log.

### `db.index.vector.queryNodes` against a vector-disabled database

Returns zero rows and emits a `WARN` log line:

```
db.index.vector.queryNodes called against vector-disabled database — returning empty result
  subsystem=vector_search index_name=<index>
```

The query does **not** error — composite queries that gracefully handle empty vector results continue to succeed. Operators see the misconfiguration in logs.

## See Also

- **[Vector Search](../user-guides/vector-search.md)** - Search guide
- **[Hybrid Search](../user-guides/hybrid-search.md)** - RRF fusion
- **[GPU Acceleration](gpu-acceleration.md)** - Speed up embeddings
- **[Per-Database Search Index Flags](../operations/configuration.md#per-database-search-index-control)** — control BM25 and vector indexes per database
