# Vector Search Guide

Use vector search to find nodes with similar embeddings.

For durable pagination of canonical text/hybrid search results, see
[Search Continuation](search-continuation.md). The continuation API extends
`/nornicdb/search`, native `NornicSearch/SearchText`, and `db.retrieve`; it does
not change the low-level vector index procedures documented here.

---

## Overview

NornicDB provides vector search with:

- **Automatic indexing** - All node embeddings are indexed automatically
- **Cypher integration** - `db.index.vector.queryNodes` procedure
- **String auto-embedding** - Pass text, get results (no pre-computation)
- **GPU acceleration** - 10-100x speedup with Metal/CUDA/OpenCL
- **Hybrid search** - RRF fusion of vector + BM25
- **Caching** - 450,000x speedup for repeated queries

> Important: semantic search requires embeddings. Embedding generation is disabled by default in current releases; enable it with `NORNICDB_EMBEDDING_ENABLED=true` (or `nornicdb serve --embedding-enabled`) or provide vectors yourself.

---

## Managed generation by database

Open **Embeddings** in the browser to compare database generation settings. Each standard database has an immediate On/Off switch, name/status filters, and save feedback. Database administrators can change these settings without restarting. System databases are excluded; configure each constituent of a composite database separately.

Turning generation off does not delete existing embeddings. Work already claimed may finish. Relationships and the retries of failed nodes wait as well. To stop generation in all databases at once, use [Pause and Resume Automatic Embedding](../features/vector-embeddings.md#pause-and-resume-automatic-embedding); a database is embedded only if it is on and the server is not paused. Turning it on requests a background pending-index scan, including eligible records written while generation was off. Label inclusion/exclusion rules still apply, for new nodes and for retries. A stopped database is not embedded until it is started. The server must have an enabled, configured embedding worker; a database switch does not start or configure the provider.

The API uses the same setting. `PATCH` changes only submitted overrides and preserves other settings:

```bash
curl -X PATCH http://localhost:7474/admin/databases/mydb/config \
  -u admin \
  -H 'Content-Type: application/json' \
  -d '{"overrides":{"db.nornic.embedding.enabled":"false"}}'
```

Enter the admin password when prompted. Use `"true"` to resume. `GET /admin/databases/mydb/config` reports the active value in `effective`. These settings persist across restarts. `PUT` retains its existing full-replacement semantics. Disabling generation does not disable vector search or change embedding-provider configuration.

## How Vector Search Works

### Two Types of Indexes

NornicDB maintains **two complementary vector index systems**:

#### 1. Internal Automatic Index (Zero Configuration)

NornicDB automatically maintains an internal vector index that:

- **Indexes nodes** with managed embeddings in `node.ChunkEmbeddings` (main embedding is `ChunkEmbeddings[0]`)
- **Updates automatically** when nodes are created, updated, or deleted
- **Requires no setup** - works out of the box
- **Used by** REST API (`/nornicdb/search`) and hybrid search

```go
// This happens automatically at database startup:
db.searchService = search.NewService(storage, 1024, nil)

// Nodes are indexed automatically via storage callbacks:
// OnNodeCreated → searchService.IndexNode(node)
// OnNodeUpdated → searchService.IndexNode(node)
// OnNodeDeleted → searchService.RemoveNode(nodeID)
```

`search.Service.IndexNode()` also indexes `node.NamedEmbeddings` (client-managed vectors, e.g. Qdrant gRPC) as vector entries of that node (one per vector name).

### HNSW Construction Acceleration

Large vector indexes are built through HNSW. On supported Apple Metal hosts, NornicDB attempts GPU-assisted construction by default: the GPU scores nearest-neighbor candidates in batches, while the CPU still performs final HNSW graph mutation and reciprocal linking. If Metal is unavailable or a build kernel fails, construction restarts through the normal CPU builder and the persisted HNSW artifact format remains unchanged.

| Variable                                     | Default | Description                                                            |
| -------------------------------------------- | ------- | ---------------------------------------------------------------------- |
| `NORNICDB_HNSW_BUILD_GPU_ENABLED`            | `true`  | Attempt GPU-assisted HNSW construction.                                |
| `NORNICDB_HNSW_BUILD_GPU_BATCH_SIZE`         | `2048`  | Vectors per construction batch.                                        |
| `NORNICDB_HNSW_BUILD_GPU_CANDIDATE_K`        | `128`   | Candidate neighbors requested from the accelerator before CPU linking. |
| `NORNICDB_HNSW_BUILD_GPU_DISTANCE_PRECISION` | `fp32`  | Build candidate-search precision.                                      |

#### 2. User-Defined Cypher Indexes (Optional)

Create named indexes for specific labels/properties:

```cypher
CALL db.index.vector.createNodeIndex(
  'embeddings',      // Your index name
  'Document',        // Node label to filter
  'embedding',       // Property name to search (also used as a NamedEmbeddings key if present)
  1024,              // Vector dimensions
  'cosine'           // Similarity: 'cosine', 'euclidean', or 'dot'
)
```

**Key insight:** User-defined indexes are **metadata only** - they specify which nodes to search and where to find embeddings. The actual embeddings come from either:

1. `node.NamedEmbeddings[index.property]` (or `"default"` when no property is configured)
2. The specified property (e.g., `node.Properties["embedding"]` when it contains a vector array)
3. `node.ChunkEmbeddings[0..N]` (best score across chunks)

### Embedding Lookup Order (Cypher `db.index.vector.queryNodes`)

When `db.index.vector.queryNodes` runs, it finds embeddings in this order:

```
1. NamedEmbeddings[index.property] (or "default")
2. node.Properties[index.property] (vector array)
3. ChunkEmbeddings[0..N]
```

This means **user-defined indexes can match managed embeddings** (via `ChunkEmbeddings`) and/or property vectors.

---

## Quick Start

### Cypher (Recommended)

```cypher
// String query (auto-embedded)
CALL db.index.vector.queryNodes('embeddings', 10, 'machine learning tutorial')
YIELD node, score
RETURN node.title, score
ORDER BY score DESC

// Direct vector array (Neo4j compatible)
CALL db.index.vector.queryNodes('embeddings', 10, [0.1, 0.2, 0.3, 0.4])
YIELD node, score
```

### Go API

```go
// Search for similar content (labels=nil searches all labels)
results, err := db.Search(ctx, "AI and learning algorithms", nil, 10)
for _, result := range results {
    fmt.Printf("Found: %s (score: %.3f)\n", result.Title, result.Score)
}
```

---

## Cypher Vector Search

### `db.index.vector.queryNodes`

| Parameter    | Type                   | Description                 |
| ------------ | ---------------------- | --------------------------- |
| `indexName`  | String                 | Name of the vector index    |
| `k`          | Integer                | Number of results to return |
| `queryInput` | Array/String/Parameter | Query vector or text        |

**Query Input Types:**

```cypher
// 1. String Query (Auto-Embedded) ✨ NORNICDB EXCLUSIVE
CALL db.index.vector.queryNodes('idx', 10, 'database performance')
YIELD node, score

// 2. Direct Vector Array (Neo4j Compatible)
CALL db.index.vector.queryNodes('idx', 10, [0.1, 0.2, 0.3, 0.4])
YIELD node, score

// 3. Parameter Reference
CALL db.index.vector.queryNodes('idx', 10, $queryVector)
YIELD node, score
```

While a valid named vector index is rebuilding, `queryNodes` and `queryRelationships` return the
retryable `search index being built` error. The same rule applies to `queryNodes('default', ...)`
without a named vector index while the search service builds. Wait for the build to finish before
retrying; these procedures do not scan stored vectors as a substitute for an incomplete index.

## Qdrant gRPC: Text Queries (Upstream `Points.Query`)

If you have the Qdrant gRPC endpoint enabled, you can also run **text queries** using the upstream Qdrant protobuf contract (no custom protos).

**Requirements:**

- `NORNICDB_QDRANT_GRPC_ENABLED=true`
- `NORNICDB_EMBEDDING_ENABLED=true` (needed to embed the query text)

**Concept:**

- Use `qdrant.Points/Query` with `Query.nearest(VectorInput.document(Document{text: ...}))`.

See **[Qdrant gRPC Endpoint](qdrant-grpc.md)** for setup, configuration, and multi-language client examples.

### Storing Embeddings via Cypher

```cypher
// Single property
MATCH (n:Document {id: 'doc1'})
SET n.embedding = [0.7, 0.2, 0.05, 0.05]

// Multi-line SET with optional user metadata
MATCH (n:Document {id: 'doc1'})
SET n.embedding = [0.7, 0.2, 0.05, 0.05],
    n.embedding_dimensions = 1024,
    n.embedding_model = 'mxbai-embed-large',
    n.has_embedding = true
```

### Inline Embedding During Mutations (`WITH EMBEDDING`)

For mutations where vectors must be available immediately after the write, use `WITH EMBEDDING` on the same Cypher statement:

```cypher
CREATE (d:Doc {id: 'v1', content: 'vector ready now'})
WITH EMBEDDING
RETURN d.id
```

This performs embedding generation in the mutation transaction, so the node is queryable by vector search right away.

For additional patterns (`UNWIND`, `MERGE`, `SET`), see the Cypher guide section: `Inline Embedding on Mutations (WITH EMBEDDING)`.

### Creating Vector Indexes

```cypher
CALL db.index.vector.createNodeIndex(
  'embeddings',      // index name
  'Document',        // node label
  'embedding',       // property name (also used as a NamedEmbeddings key if present)
  1024,              // dimensions
  'cosine'           // similarity function: 'cosine', 'euclidean', or 'dot'
)
```

> 💡 **Tip:** Managed embeddings are stored internally (`ChunkEmbeddings` + `EmbedMeta`). Even if a node has no `node.Properties["embedding"]`, Cypher/vector search can still match it via managed/internal embeddings and/or `NamedEmbeddings`.

---

## REST API (Hybrid Search)

The REST API uses NornicDB's **internal automatic index** for combined vector + BM25 search:

```bash
# Hybrid search (vector + BM25 with RRF fusion)
curl -X POST http://localhost:7474/nornicdb/search \
  -H "Content-Type: application/json" \
  -H "Authorization: Bearer $TOKEN" \
  -d '{
    "query": "machine learning algorithms",
    "limit": 10,
    "labels": ["Document", "Memory"]
  }'
```

**Response:**

```json
{
  "status": "ok",
  "results": [
    {
      "id": "node-123",
      "title": "ML Basics",
      "score": 0.92,
      "rrf_score": 0.034,
      "vector_rank": 1,
      "bm25_rank": 3
    }
  ],
  "search_method": "hybrid",
  "metrics": {
    "vector_search_time_ms": 12,
    "bm25_search_time_ms": 8,
    "fusion_time_ms": 1
  }
}
```

---

## When to Use Each Approach

| Use Case                       | Recommended Approach                                               |
| ------------------------------ | ------------------------------------------------------------------ |
| General semantic search        | REST API `/nornicdb/search`                                        |
| Neo4j driver compatibility     | `db.index.vector.queryNodes` with user index                       |
| Filter by specific label       | User-defined index with label filter                               |
| Custom embedding property      | User-defined index with property name                              |
| Use managed embeddings         | Either (Cypher uses `ChunkEmbeddings`; HTTP uses `search.Service`) |
| Hybrid vector + keyword search | REST API (built-in RRF fusion)                                     |

---

## Go API

### Basic Search

```go
// Generate embedding
embedder, _ := embed.New(&embed.Config{
    Provider: "ollama",
    APIUrl:   "http://localhost:11434",
    Model:    "mxbai-embed-large",
})

embedding, _ := embedder.Embed(ctx, "Machine learning is awesome")

// Store node with embedding via Cypher
db.ExecuteCypher(ctx, `CREATE (n:KnowledgeFact {
    content: "Machine learning enables computers to learn from data",
    title: "ML Basics"
}) RETURN n`, nil)

// Search
results, _ := db.Search(ctx, "AI and learning algorithms", nil, 10)
```

### Batch Embedding

```go
texts := []string{
    "Python is a programming language",
    "Go is fast and concurrent",
    "Rust provides memory safety",
}

embeddings, _ := embedder.BatchEmbed(ctx, texts)
// 2-5x faster than sequential embedding
```

### Cached Embeddings (450,000x Speedup)

```go
// Wrap any embedder with caching
cached := embed.NewCachedEmbedder(embedder, 10000) // 10K cache

// First call: ~50-200ms
emb1, _ := cached.Embed(ctx, "Hello world")

// Second call: ~111ns (450,000x faster!)
emb2, _ := cached.Embed(ctx, "Hello world")

// Check stats
stats := cached.Stats()
fmt.Printf("Cache: %.1f%% hit rate\n", stats.HitRate)
```

**Server defaults:**

```bash
nornicdb serve                        # 10K cache (~40MB)
nornicdb serve --embedding-cache 50000  # Larger cache
nornicdb serve --embedding-cache 0      # Disable
```

### Async Embedding

This Go example uses an open `*nornicdb.DB`, an initialized `embed.Embedder`
and a context with a deadline. The database takes ownership of the provider.

```go
// Register the provider once for the database background worker.
if !db.SetEmbedder(embedder) {
    return fmt.Errorf("database rejected embedder")
}

// Create a node with content to embed.
if _, err := db.CreateNodeWithID(ctx, "doc-1", []string{"Document"}, map[string]any{
    "content": "Some content",
}); err != nil {
    return err
}

// Wait for pending work with a caller-supplied deadline.
if err := db.WaitForEmbeddings(ctx); err != nil {
    return err
}
```

---

## GPU Acceleration

### Enable GPU

```go
gpuConfig := &gpu.Config{
    Enabled:          true,
    PreferredBackend: gpu.BackendMetal, // or CUDA, OpenCL, Vulkan
    MaxMemoryMB:      8192,
}

manager, _ := gpu.NewManager(gpuConfig)
index := gpu.NewEmbeddingIndex(manager, gpu.DefaultEmbeddingIndexConfig(1024))

// Add embeddings and sync
for _, emb := range embeddings {
    index.Add(nodeID, emb)
}
index.SyncToGPU()

// Search (10-100x faster!)
results, _ := index.Search(queryEmbedding, 10)
```

### GPU Backends

| Backend    | Platform       | Performance | Notes              |
| ---------- | -------------- | ----------- | ------------------ |
| **Metal**  | Apple Silicon  | Excellent   | Native M1/M2/M3    |
| **CUDA**   | NVIDIA         | Highest     | Requires toolkit   |
| **OpenCL** | Cross-platform | Good        | Best compatibility |
| **Vulkan** | Cross-platform | Good        | Future-proof       |

---

## Hybrid Search

Combines vector similarity with BM25 full-text search using RRF (Reciprocal Rank Fusion):

```cypher
// Via Cypher
CALL db.index.vector.queryNodes('memories', 20, 'authentication patterns')
YIELD node, score
WHERE node.type IN ['decision', 'code'] AND score >= 0.5
RETURN node
```

```go
// Via Go API: HybridSearch fuses vector + BM25 internally (RRF)
results, _ := db.HybridSearch(ctx, "machine learning", nil /* queryEmbedding optional */, nil /* labels */, 10)
```

---

## Performance Tuning

### Vector Strategy Selection

NornicDB chooses the fastest available vector-search strategy at runtime:

1. **K-means clustered search** (when clustering is enabled and clustered)
2. **GPU brute-force (exact)** (when GPU is enabled and the dataset is within the configured threshold)
3. **CPU brute-force (exact)** only when `NORNICDB_VECTOR_CPU_BRUTE_MAX_N` opts in below a chosen threshold
4. **HNSW (ANN)** by default for CPU-only datasets

GPU brute-force is **exact** and typically stays competitive to much larger `N` than CPU brute-force due to massive parallelism.
CPU brute-force is opt-in. With the default `NORNICDB_VECTOR_CPU_BRUTE_MAX_N=0`, the pipeline uses HNSW regardless of dataset size unless GPU brute-force or clustering is selected.

Tuning knobs:

```bash
# Opt into CPU brute-force below this N; 0 keeps HNSW as the CPU default.
export NORNICDB_VECTOR_CPU_BRUTE_MAX_N=0

# Use GPU brute-force when N is in this range (defaults shown)
export NORNICDB_VECTOR_GPU_BRUTE_MIN_N=5000
export NORNICDB_VECTOR_GPU_BRUTE_MAX_N=15000
```

### Compressed ANN profile (`quality=compressed`)

NornicDB also supports a compressed ANN profile for large-scale memory economics:

```bash
export NORNICDB_VECTOR_ANN_QUALITY=compressed
```

When enabled, the query path uses IVF/PQ compressed candidate generation with bounded exact reranking. If compressed prerequisites are not satisfied for a run, the service logs diagnostics and falls back safely.

High-level tradeoff (latest benchmark snapshot, averaged):

```text
Dataset size ->      1500      3000      6000      12000
HNSW latency      ~5.81us   ~5.75us   ~5.83us   ~5.64us
IVFPQ latency    ~23.0us   ~42.6us   ~38.9us   ~48.7us
```

```text
Dataset size ->        1500      3000      6000      12000
HNSW heap delta      ~1.56MiB  ~1.57MiB  ~1.57MiB  ~1.58MiB
IVFPQ heap delta     ~1.57MiB  ~2.08MiB  ~2.08MiB  ~2.08MiB
```

Use this profile when memory-scaled ANN operation is more important than lowest-latency single-query performance. For full knobs and operational tuning, see `docs/operations/configuration.md` ("Compressed ANN mode (IVFPQ)").

### Compressed HNSW coordinates

HNSW can keep compressed coordinates for graph traversal, independently of the
`fast`, `balanced`, or `accurate` graph preset. Original vectors continue to
build the graph and rescore the candidate pool by default. Lexical insertion
order, signature tie-breaking, and lexical query entry points remain enabled.
In an [encrypted database](../compliance/encryption.md#saved-search-indexes) with
its vectors on disk, a graph with `scalar` coordinates is built by those instead,
because reading an original there means decrypting it.

```bash
export NORNICDB_VECTOR_ANN_QUALITY=fast
export NORNICDB_VECTOR_HNSW_QUANTIZATION=scalar  # none | scalar | pq | binary
export NORNICDB_PERSIST_SEARCH_INDEXES=true     # file-backed originals/checkpoints
```

| Mode | Coordinate storage at 1,024 dimensions | Scoring |
| --- | --- | --- |
| `scalar` (`int8`) | 1,024 bytes + a 4-byte scale per vector | Signed int8 dot product with per-vector symmetric scales |
| `pq` (`product`) | 256 bytes at the default 16× ratio, plus shared codebooks | Float query against product-codeword lookup tables |
| `binary` | 128 bytes | Sign bits and Hamming distance |

These sizes exclude graph links, originals, storage caches, and process memory.
Keeping originals permits exact rescoring; compression ratios are not RSS ratios.
This initial compressed HNSW path accelerates cosine queries. Dot and Euclidean
queries retain their existing original-vector scoring paths.

PQ accepts `NORNICDB_VECTOR_HNSW_PQ_COMPRESSION=4|8|16|32|64` (default `16`),
`NORNICDB_VECTOR_HNSW_PQ_TRAINING_SAMPLE_MAX` (default `10000`), and
`NORNICDB_VECTOR_HNSW_PQ_TRAINING_ITERATIONS` (default `10`). Training prioritizes
lexical seeds, then samples the remaining population deterministically. Books
train independently using squared distance, matching encoding. A collection with
fewer than 256 live vectors remains uncompressed until it has enough training
vectors; its strategy reports quantization as pending. Product codes here are
non-residual codes on the HNSW graph; the existing `quality=compressed` IVF-PQ
routing mode remains available separately.

Qdrant gRPC clients can instead set `CreateCollection.quantization_config` to
scalar int8, product, or binary. The collection stores that policy and reapplies
it after restart, including when global quantization is disabled. All named
vectors in one collection must share a policy. Scalar quantile clipping other
than `1` and changing quantization through `UpdateCollection` are currently
unsupported and return explicit errors.

`SearchParams.quantization` (also forwarded by Query, Recommend, and SearchGroups)
controls each request:

- `ignore=true` traverses original coordinates.
- `rescore=true` (the default) ranks discovered candidates with original vectors.
- `oversampling>=1` expands the rescoring pool; binary often needs a larger pool.
- `rescore=false` returns approximate scores through the final public consumer.
  Binary scores are approximate proxies, rather than exact cosine values.

Binary storage also accepts `NORNICDB_VECTOR_HNSW_BINARY_QUERY_BITS=1|4|8`
(default `1`), or Qdrant `BinaryQuantization.query_encoding=Binary|Scalar4Bits|Scalar8Bits`.
The 4/8-bit query variants preserve query magnitudes while stored vectors still
use one bit per dimension. Bitplane/popcount scoring costs more than Hamming
scoring, and can improve candidate ranking. Two-bit and 1.5-bit stored encodings
are currently unsupported and return explicit errors.

`params.exact=true` evaluates the indexed population with original vectors.
For Go callers the equivalent fields are `SearchOptions.QuantizationIgnore`,
`QuantizationRescore`, and `QuantizationOversampling` (zero means the default 1).
Recall depends on embedding distribution, graph beam, and rescoring depth;
measure the full corpus before choosing a compressed mode. Native ARM64 int8
scoring and portable Go scoring use the same exact signed-integer accumulation.
CUDA/Vulkan construction still requires device validation on those platforms.

### Vectors in files and exact searches

With `NORNICDB_PERSIST_SEARCH_INDEXES=true` and a data directory the vectors stay in a
file, four bytes for each number, and are read through the operating system's file
cache. An exact search (`params.exact=true`, and every search by dot product or
Euclidean distance) goes over all of them, and so does any search while the vector
graph is being built. What follows holds for these. A search through an index on a
property also compares all vectors that lie at that property, so that it finds those that
the graph misses; for that it always reads the vectors themselves.

Hits with the same cosine come in the order of their IDs, and with a limit the lowest IDs
are taken: in exact searches, in searches by property, in every search while there is no
graph, and in searches for relationships. With a graph and no property, the graph decides
which of many equal nodes it finds.

One case is an exception: an indexed search with a filter, or for a label that few nodes
have, when the vectors for its index lie partly at a property and partly under a name, or
when nodes have vectors under several names. It can miss nodes with a better score or a
lower ID, and return its hits out of the order of scores and IDs. An exact search does
neither.

The server keeps an int8 code of each vector for these searches, in `vectors.vec.codes`
beside `vectors.vec`. For vectors that are not in memory a search goes over the codes and
reads the vectors that can be hits; vectors that are in memory it compares themselves. It
decides that for 1,024 vectors at a time, by the first and the last page of them. Hits, order
and scores are the same as without codes. On macOS and the BSDs the server cannot ask what is
in memory: it makes no codes there, and searches read the vectors, as before.

- **When they are made:** in the background, after a search that went over the vector file. So
  a database that searches through its vector graph and gets no exact searches has none,
  except for searches that go over the file while the graph is still being built. They
  outlive a restart, and the log says whether they were taken over, or why the file is not
  used; if there is no file, it says nothing. For vectors written later they are made after
  the next such search, for 1,024 at a time, so the last ones of the file may have none.
  They are made anew after the vector file was compacted, and after the indexes were rebuilt
  through the HTTP API. Until a vector has its code, the vector itself is read,
  which takes as long as without codes.
- **How they are read:** in pieces of 1,024 codes, by up to eight readers at once. There are
  no more than half as many readers as processors, or two with two or three processors, and
  fewer while other searches have them. Each has a buffer for one piece: 2 MB
  with 2,048 numbers, twice that in an encrypted store. The readers that work at one time
  have 16 MiB for all searches together, and each search has one reader beside that limit.
  Buffers are kept for the next search of their database until Go collects them.

A code takes one byte for each number, filled up to a multiple of four, and eight more: with
2,048 numbers a quarter of the vector, 2 GB for a million of them. With fewer than about 16
numbers it is a larger part, and with one or two more than the vector itself. If the codes cannot
be made, for example because the disk is full, the server removes their file, logs that
once and goes on without them until it is restarted or the vector file is compacted. The file
can be deleted while the server is stopped; the server makes it again. An earlier version
does not read it and may delete it, and then the codes are made again after the next update.

`coded_vectors` and `code_bytes` in the `vector_storage` part of the search status show how
many vectors have a code, and the size of the file. Each piece has a checksum, which is
compared at every use. One that does not fit it is not used: the search reads its vectors
themselves, the server makes the piece again, logs that the first time and counts it in
`damaged_code_blocks`, which begins anew when the codes do. After a start a piece is checked
when it is read for the first time; until then it counts as made. If that number grows, look at the
disk. As with the vector file before, nothing else may shorten the files of
the search index or replace them in place while the server runs.

In an encrypted store the codes are encrypted like the vectors. A damaged vector there, or
in any store one that is cut off at the end of the file, ends a search with an error when
the vector is read. Over codes a search reads the vectors that can be hits, and some more
beside them; damage in the others is not noticed by it.

Every hit needs its own vector for the exact score, so the codes help most when few
vectors are hits. The more there are, the more is read; when half of the vectors are
hits, a search can take as long as without codes.

### Dimensions

| Dimensions | Speed    | Quality | Model Examples    |
| ---------- | -------- | ------- | ----------------- |
| 384        | Fast     | Good    | all-MiniLM-L6-v2  |
| 768        | Balanced | Better  | e5-base           |
| 1024       | Slower   | Best    | mxbai-embed-large |
| 3072       | Slowest  | Highest | OpenAI ada-002    |

### Similarity Thresholds

`db.Search` itself does not take a threshold argument — apply a score cutoff in the caller (or use the REST/Cypher path with `WHERE score >= ...`):

```go
results, _ := db.Search(ctx, query, nil, 10)
filtered := results[:0]
for _, r := range results {
    if r.Score >= 0.7 {
        filtered = append(filtered, r)
    }
}
```

### Tips

1. **Use caching** - 450,000x speedup for repeated queries
2. **Enable GPU** - 10-100x speedup for search
3. **Set thresholds** - Eliminate weak matches early
4. **Batch operations** - 2-5x faster than sequential

---

## Common Patterns

### RAG (Retrieval-Augmented Generation)

```go
// 1. Search for context
results, _ := db.Search(ctx, userQuery, nil, 5)

// 2. Build context
context := ""
for _, r := range results {
    context += r.Content + "\n"
}

// 3. Generate with context
response := llm.Generate(userQuery, context)
```

### Semantic K-Means Clustering

```go
results, _ := db.Search(ctx, seed, nil, 100)
clusters := groupBySimilarity(results, 0.8)
```

---

## Configuration

### Environment Variables

```bash
NORNICDB_EMBEDDING_ENABLED=true
NORNICDB_EMBEDDING_API_URL=http://localhost:8080
NORNICDB_EMBEDDING_MODEL=mxbai-embed-large
NORNICDB_EMBEDDING_DIMENSIONS=1024
NORNICDB_EMBEDDING_CACHE_SIZE=10000
NORNICDB_KMEANS_MIN_EMBEDDINGS=1000  # Minimum embeddings before K-means clustering
```

**K-Means cluster count (auto by default):**

- The number of clusters is chosen from the dataset size when clustering runs: **K ≈ √(n/2)** (min 10, max 8192). For ~900k embeddings this yields ~670 clusters (~1350 vectors per cluster) instead of a fixed 100.
- Override with `NORNICDB_KMEANS_NUM_CLUSTERS=500` (or any positive value) to use a fixed K.

**K-Means Clustering Threshold:**

- `NORNICDB_KMEANS_MIN_EMBEDDINGS` (default: 1000): Minimum number of embeddings required before K-means clustering is triggered. Below this threshold, brute-force search is used as it's faster for small datasets.

  **Performance Scaling (Benchmarked):**
  - 2,000 embeddings: 14% faster (61ms → 65ms avg)
  - 4,500 embeddings: 26% faster (35ms → 47ms avg)
  - 10,000+ embeddings: 10-50x faster

  **Tuning:**
  - 1000 (default): Safe for most workloads, proven benefit
  - 500-1000: Latency-sensitive applications (14-26% speedup)
  - 100-500: Testing or small datasets
  - 2000+: Very large datasets, maximize speedup

### Verify Status

```bash
curl http://localhost:8080/health
# Check "embedding" section
```

---

## NornicDB vs Neo4j

| Feature                    | Neo4j GDS | NornicDB |
| -------------------------- | --------- | -------- |
| Vector array queries       | Yes | Yes |
| String auto-embedding      | No | Yes |
| Multi-line SET with arrays | No | Yes |
| Managed embedding storage  | No | Yes |
| Server-side embedding      | No | Yes |
| GPU acceleration           | No | Yes |
| Embedding cache            | No | Yes |

---

## Troubleshooting

| Issue              | Solution                                         |
| ------------------ | ------------------------------------------------ |
| Slow search        | Enable GPU, use caching, reduce dimensions       |
| Poor results       | Increase dimensions, lower threshold, use hybrid |
| Out of memory      | Reduce batch size, enable GPU (uses VRAM)        |
| No embedder error  | Configure embedding service or use vector arrays |
| Dimension mismatch | Ensure all embeddings use same model             |

---

## Disabling vector search per database

`db.nornic.search.vector.enabled=false` prevents NornicDB from building or
serving any vector index for that database. The supported global environment
alternative is `NORNICDB_SEARCH_VECTOR_ENABLED=false`. Set it when:

- Memory pressure: durably stored embeddings still take RAM when iterated into the in-memory ANN substrate at boot. Disabling skips that load entirely.
- Exports-only deployments: NornicDB generates embeddings but a downstream system (Qdrant, Weaviate, custom pipeline) owns the index.
- Lexical-only search: only fulltext search makes sense for the workload.

When vector is disabled:

- `POST /nornicdb/search` returns BM25-only 200 responses with `vector_enabled: false` in the body. If BM25 is also disabled, responses are 503 `search_disabled_for_database` (not retryable).
- `db.index.vector.queryNodes` Cypher procedure returns zero rows with a `WARN` log, without scanning stored embeddings.
- The Qdrant gRPC bridge surfaces a structured error to external clients.

See **[Per-Database Search Index Flags](../operations/configuration.md#per-database-search-index-control)** for the full configuration matrix and yaml examples.

## Lazy warming

`db.nornic.search.vector.warming=lazy` defers the vector index build until the
first inbound search query for that database. Its supported global environment
alternative is `NORNICDB_SEARCH_VECTOR_WARMING=lazy`. The first request
**blocks synchronously** while the build runs (any `Service.Search` caller —
HTTP, Bolt, GraphQL, gRPC, Cypher procedures — gets the same behavior).
Subsequent requests are warm. This is useful for multi-tenant deployments where
most databases are idle at any moment.

During a rebuild, committed node and relationship refreshes retain identifiers
and reservation tokens instead of vector payload copies. Repeated accepted
refreshes coalesce per identity; the build reads the current stored image when
it installs them. Commit replies do not wait for the copied-payload queue to
empty. Search visibility still waits for the queued refresh to be installed.
This requires a storage engine with read-snapshot support.

The payload queue retains its 64 MiB maximum and may make direct payload-based
index calls wait. Stored-refresh metadata instead grows with the number of
distinct changed identities, rather than their vector sizes or update count;
it is released when drained. This is not a fixed total memory limit for an
unlimited number of distinct concurrent mutations.

Health checks must NOT target `/nornicdb/search` for `lazy` databases — see [Low Memory Mode → Caveat: health checks](../operations/low-memory-mode.md#defer-search-loading).

## Texts with many chunks

The background worker stores one vector for each chunk of a text. The HNSW graph
takes several milliseconds for each vector, so a text with thousands of chunks
needs a while. Searches find all chunks of the text as soon as the worker
reports it as embedded, or as soon as a write with vectors of its own has
returned. They never find old and new chunks of a text side by side.

Until a chunk has its links in the graph, each search compares the question with
it directly. Vector searches are therefore a little slower while a long text goes
in. Other clients do not wait until all of its chunks are in the graph, but these
waits remain:

- A commit waits while the storage saves the vectors of a long text. With
  thousands of chunks that can take several seconds.
- With [k-means clustering](../advanced/k-means-clustering/README.md)
  (`NORNICDB_KMEANS_CLUSTERING_ENABLED`), each chunk still goes into its cluster
  while searches and commits wait, with `NORNICDB_VECTOR_IVF_HNSW_ENABLED`
  including its way into the graph of the cluster.
- A write to the same node, in the moment after its vectors are saved and before
  the index has them, can wait until all of them are in the graph.

## Related Docs

- [K-Means Clustering](../advanced/k-means-clustering/README.md) - GPU/CPU IVF candidate generator
- [Functions Index](../api-reference/cypher-functions/README.md) - Vector similarity functions
- [Search Implementation](../performance/searching.md) - Hybrid search internals
- [Per-Database Search Index Flags](../operations/configuration.md#per-database-search-index-control) — control BM25 and vector indexes per database

---

## External reference

[Neo4j search indexes](https://neo4j.com/docs/cypher-manual/current/indexes/search-indexes/) describes Neo4j vector and full-text search. Its syntax and behavior may differ from NornicDB.
