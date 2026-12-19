# Project details

Find supported interfaces, deployment options, migration resources, and benchmark results.

## Quick Start

```bash
# Homebrew
brew tap orneryd/nornicdb && brew install nornicdb && brew services start nornicdb

# arm64 / Apple Silicon
docker run -d --name nornicdb -p 7474:7474 -p 7687:7687 -v nornicdb-data:/data timothyswt/nornicdb-arm64-metal-bge:latest

# amd64 / CPU only
docker run -d --name nornicdb -p 7474:7474 -p 7687:7687 -v nornicdb-data:/data timothyswt/nornicdb-amd64-cpu-bge:latest
```

Open [http://localhost:7474](http://localhost:7474) for the admin UI. For NVIDIA CUDA hosts, use `timothyswt/nornicdb-amd64-cuda-bge:latest`. For Vulkan hosts, use `timothyswt/nornicdb-amd64-vulkan-bge:latest`.

---

> Note: Docker on macOS does not expose Metal acceleration. The Apple Silicon image still runs, but GPU acceleration on macOS requires a native install from the [releases page](https://github.com/orneryd/NornicDB/releases) or a local build.

---

- Use the [Hot-Path Cypher Cookbook](performance/hot-path-query-cookbook.md) to find query patterns with specialized executors.
- Copy the relevant [NornicDB skills](skills/) into `.claude/skills/` for Claude Code.

## What NornicDB Is

NornicDB combines graph traversal, vector retrieval, and historical reads. It supports Neo4j clients through Bolt and Cypher, Qdrant clients through gRPC, and applications through REST and GraphQL.

The architecture draws from [research](https://github.com/orneryd/NornicDB/blob/main/docs/research/papers/persistence-semantics-nornicdb/references.bib) in Temporal GraphRAG, agent memory systems, event-sourced decision memory, and persistence semantics for AI agents. These ideas appear in NornicDB as graph-native support for temporal facts, canonical knowledge versioning, replayable history, policy-driven memory retention, and audit-friendly retrieval.

## Why NornicDB Is Different

- **Neo4j-compatible by default**: Bolt + Cypher support for existing drivers and applications.
- **Knowledge-layer policies** control score decay and promotion. Auto-TLP can infer relationships.
- **Graph, vector, and ledger semantics in one engine**: hybrid retrieval, graph traversal, canonical graph ledger modeling, tritemporal facts, as-of reads, txlog queries, and receipts do not require a second database.
- **Protocol flexibility without splitting the system**: REST, GraphQL, Bolt/Cypher, Qdrant-compatible gRPC, and additive Nornic gRPC live on the same platform.
- **Hardware-accelerated execution**: Metal/CUDA/Vulkan pathways for high-throughput graph + semantic workloads.
- **Operational flexibility**: full images (models included), BYOM images, and headless API-only deployments.

## Deployment Patterns

NornicDB is being used in internal production deployments for stack-consolidation workloads where graph traversal, vector retrieval, and auditability need to live in the same system.

- **Agent and Graph-RAG systems**: replacing a Neo4j + Qdrant + embeddings stack with a single deployment for task tracking, dependency graphs, and retrieval pipelines.
- **Translation and evaluation workflows**: replacing a document store plus embeddings pipeline with a single deployment for graph-native retrieval and faster aggregation paths.

## Transactional Guarantees & Isolation

NornicDB implements Snapshot Isolation at the storage layer. Each transaction is anchored to a specific MVCC version, so point reads, label scans, and snapshot-visible graph traversals resolve against the same committed view of the graph.

- **Repeatable reads within a transaction**: transactions see their own buffered writes, but not commits that land after their read snapshot.
- **Conflict detection at commit**: concurrent graph mutations against the same logical state fail with a normalized `ErrConflict` instead of silently overwriting newer data.
- **Explicit historical reads**: MVCC pruning preserves the current head and a retained floor per logical key; requests below that retained floor fail safely with `ErrNotFound`.
- **Search remains current-state focused**: current search paths are intentionally separate from historical MVCC state.

See [transaction implementation details](user-guides/transactions.md), [historical reads and MVCC retention](user-guides/historical-reads-mvcc-retention.md), and the [canonical graph ledger guide](user-guides/canonical-graph-ledger.md).

## Performance Snapshot

The [Northwind comparison](performance/benchmarks/database-comparison/comparison.md) reports 14 query workloads against the same 48,000 products and 48,000 orders. It includes query latency, end-to-end throughput, result verification, energy, memory, and storage measurements.

### BEIR Retrieval Quality

The reproducible BEIR SciFact evaluation uses the official 300-query test qrels. With exact hybrid RRF retrieval followed by reranking the top 100 candidates, NornicDB recorded:

| Embeddings + reranker                          |   Recall@10 |  Recall@100 |     nDCG@10 |      MRR@10 |     MAP@100 |
| ---------------------------------------------- | ----------: | ----------: | ----------: | ----------: | ----------: |
| BGE-M3 + native BGE-M3 reranker                |     0.82510 |     0.93563 |     0.72292 |     0.69447 |     0.69215 |
| v1.4.4: Titan V2 + Cohere Rerank 3.5 (Bedrock) | **0.86956** | **0.96667** | **0.77282** | **0.74710** | **0.74278** |

The BGE-M3 row runs fully locally. The Titan V2 row uses Amazon Titan Text Embeddings V2 and Cohere Rerank 3.5 on AWS Bedrock. These scores are configuration-specific rather than an official leaderboard placement. See the [BEIR retrieval benchmark](performance/retrieval-recall-benchmark.md#recorded-scifact-results) for the protocol, baselines, confidence intervals, and published-reference context.

### Hybrid Retrieval Benchmarks

This benchmark compares vector search alone with vector search followed by one hop of graph traversal.

**Local benchmark** (67,280 nodes, 40,921 edges, 67,298 embeddings, HNSW CPU-only index):

| Workload       | Transport |   Throughput |   Mean |    P50 |     P95 |     P99 |     Max |
| -------------- | --------- | -----------: | -----: | -----: | ------: | ------: | ------: |
| Vector only    | HTTP      | 19,342 req/s | 511 us | 470 us |  750 us |  869 us | 1.02 ms |
| Vector only    | Bolt      | 22,309 req/s | 444 us | 428 us |  629 us |  814 us |  968 us |
| Vector + 1 hop | HTTP      | 11,523 req/s | 859 us | 699 us | 1.54 ms | 3.46 ms | 4.71 ms |
| Vector + 1 hop | Bolt      | 13,291 req/s | 747 us | 637 us | 1.29 ms | 3.24 ms | 4.47 ms |

**Remote benchmark** (GCP, 8 vCPU, 32 GB RAM):

- Vector only: ~110.7 ms P50
- Vector + 1 hop: ~112.9 ms P50
- The delta between local and remote matched network RTT closely enough that end-to-end latency was network-bound rather than compute-bound.

See the [hybrid retrieval benchmark write-up](performance/hybrid-query-benchmarks.md) for methodology, caveats, and reproduction queries, and see [Graph-RAG: NornicDB vs Typical](architecture/graph-rag-nornicdb-comparison.md) for the architectural implications.

### UCLouvain automata-learning benchmark

UCLouvain researchers used NornicDB to map cyber-physical systems with the L* automata-learning algorithm. The benchmark ran 1,443 state-transition queries per database. NornicDB completed the run in 32.74 seconds, compared with 72.43 seconds for Neo4j.

| DATABASE     | CALLS    | AVG TIME (ms) | TOTAL (s) |
| ------------ | -------- | ------------- | --------- |
| **NornicDB** | **1443** | **22.69**     | **32.74** |
| Neo4j        | 1443     | 50.20         | 72.43     |

### Query execution and index construction

- **Hybrid execution model (streaming fast paths + general engine)**: NornicDB uses shape-specialized streaming executors for common traversal/aggregation patterns while retaining a general Cypher path for coverage and correctness.
- **Scannerless recursive-descent (SRD) parser by default**: the `nornic` parser scans the raw query text with no lexer and no parse tree — clause boundaries and precedence are found by scanning for top-level keywords and operators — so hot-path routing is allocation-free. The `antlr` parser remains for strict parsing and diagnostics.
- **Shared Cypher 5 / 25 grammar**: `LET`, `FILTER`, and `FOR` reading clauses execute in the existing pipeline with an optional `CYPHER 5` / `CYPHER 25` header. The SRD parser accepts them without a header; the ANTLR parser requires `CYPHER 25` for them and parses the header itself.
- **HNSW build acceleration from insertion-order optimization**: BM25-seeded insertion order reduced a 1M embedding build from ~27 minutes to ~10 minutes (~2.7x) in published tests by reducing traversal waste during construction, without changing core quality knobs.
- **Shared seed strategy across indexing stages**: the same lexical seed extraction supports HNSW insertion ordering and improves k-means centroid initialization spread for vector pipeline efficiency.

Read more:

- [Cypher parser modes and execution trade-offs](architecture/cypher-parser-modes.md)
- [How we sped up HNSW construction 2.7x](https://dev.to/orneryd/how-i-sped-up-hnsw-construction-27x-2jhn)

## More Setup Options

### Docker (Recommended)

```bash
# Apple Silicon (includes bge-m3 embedding model)
docker run -d --name nornicdb \
  -p 7474:7474 -p 7687:7687 \
  -v nornicdb-data:/data \
  timothyswt/nornicdb-arm64-metal-bge:latest  # Apple Silicon
  # timothyswt/nornicdb-amd64-cuda-bge:latest  # NVIDIA GPU
```

Open [http://localhost:7474](http://localhost:7474) for the admin UI.

Need a different image/profile (Heimdall, BYOM, CPU-only, Vulkan, headless)?

- [Docker image quick reference](getting-started/image-quick-reference.md)
- [Docker images section](#docker-images)
- [Quick start guide](getting-started/quick-start.md)

### From Source

```bash
git clone https://github.com/orneryd/NornicDB.git
cd NornicDB
go build -o nornicdb ./cmd/nornicdb
./nornicdb serve
```

### Connect

Use any Neo4j driver — Python, JavaScript, Go, Java, .NET:

```python
from neo4j import GraphDatabase

driver = GraphDatabase.driver("bolt://localhost:7687")
with driver.session() as session:
    session.run("CREATE (n:Memory {content: 'Hello NornicDB'})")
```

## Why Switch from Neo4j?

- **99.8% lower overall mean query latency** on the current 48k-product / 48k-order Northwind comparison (413.40x ratio), with matching result fingerprints.
- **Measured retrieval quality** on the official 300-query BEIR SciFact test set, including 0.72292 nDCG@10 with native BGE-M3 reranking.
- **Native graph + vector** in one engine (no separate vector sidecar required).
- **GPU acceleration paths** (Metal/CUDA/Vulkan) for semantic + graph workloads.
- **Drop-in compatibility** via Bolt + Cypher for existing applications.
- **Canonical graph ledger model** for temporal validity, tritemporal fact modeling, as-of reads, and audit-oriented mutation tracking.

> [Neo4j → NornicDB skill](skills/neo4j-migration.skill.md) · runnable Python/Go/Node scripts in [`scripts/migration/neo4j/`](../scripts/migration/neo4j/).

## Why Switch from Qdrant?

- **Graph + vector in one engine**: combine semantic retrieval with native graph traversal and Cypher queries.
- **Qdrant gRPC compatibility preserved**: keep Qdrant-style gRPC workflows while adding graph-native capabilities.
- **Hybrid retrieval built in**: vector + BM25 fusion and optional reranking in the same query pipeline.
- **Canonical truth modeling**: versioned facts, temporal validity windows, tritemporal facts, and as-of reads for governance-heavy use cases.
- **Protocol flexibility**: use REST, GraphQL, Bolt/Cypher, Qdrant-compatible gRPC, and additive Nornic gRPC on one platform.

> [Qdrant → NornicDB skill](skills/qdrant-migration.skill.md) · [gRPC surface skill](skills/grpc.skill.md) · runnable Python/Go/Node scripts in [`scripts/migration/qdrant/`](../scripts/migration/qdrant/).

## Features

### Retention Policies

Retention policy enforcement is available, but it is disabled by default and must be explicitly enabled. When retention is off, NornicDB does not create the retention manager and does not start the retention sweep background worker. When enabled, retention supports label-aware policy evaluation, legal holds, GDPR erasure tracking, and admin APIs.

See [Retention Policies](user-guides/retention-policies.md) and [Configuration](operations/configuration.md#retention-policies-opt-in).

### Neo4j Compatible

Designed to work with existing Neo4j drivers and Bolt/Cypher workflows, with minimal or no application changes for supported query shapes.

- **Bolt Protocol** — Use official Neo4j drivers
- **Cypher Queries** — Full query language support
- **Cypher 25** — `LET`, `FILTER` and `FOR` reading clauses with the optional `CYPHER 5` / `CYPHER 25` header
- **Schema Management** — Constraints, indexes (single- and multi-property), vector indexes
- **Qdrant gRPC API Compatible** — Works with Qdrant-style gRPC vector workflows

> **Agent skill:** [Bolt Client](skills/bolt-client.skill.md) — connection defaults, retry classification, MERGE under concurrent writers, batch sizing.

### Knowledge-Layer Scoring

Profile-driven decay and promotion scoring with the [Ebbinghaus-Roynard four-layer decomposition](https://arxiv.org/pdf/2604.11364). The engine does not hardcode cognitive tiers. Operators model their own labels and lifecycle rules using Cypher DDL.

Typical deployments map the four-layer decomposition onto labels such as:

- **Knowledge**: durable fact labels using `NO DECAY` or neutral profiles
- **Memory**: episodic/session labels using bounded half-life decay
- **Wisdom**: stable directive labels using conservative decay plus promotion rules
- **Evidence/links**: edge types with their own decay and suppression behavior

Those categories are conventions, not built-in engine classes. NornicDB provides the authoring and diagnostics surface:

- `CREATE/ALTER/DROP/SHOW DECAY PROFILE`
- `CREATE/ALTER/DROP/SHOW PROMOTION PROFILE`
- `CREATE/ALTER/DROP/SHOW PROMOTION POLICY`
- `decayScore(entity)`, `decay(entity)`, `policy(entity)`, `reveal(entity)`
- `CALL kp.info|profiles|policies|resolve|deindexStatus()`

```cypher
CREATE DECAY PROFILE working_memory OPTIONS {
  halfLifeSeconds: 604800,
  function: 'exponential',
  visibilityThreshold: 0.10
}

CREATE DECAY PROFILE session_retention
FOR (n:SessionRecord)
APPLY {
  DECAY PROFILE 'working_memory'
  n.tenantId NO DECAY
}

MATCH (n:SessionRecord) WHERE decayScore(n) > 0.5
RETURN n ORDER BY decayScore(n) DESC
```

> See [Knowledge-Layer Policies](user-guides/knowledge-layer-policies.md), [Decay Profiles](user-guides/decay-profiles.md), [Promotion Policies](user-guides/promotion-policies.md), and [Ebbinghaus-Roynard Bootstrap](user-guides/ebbinghaus-roynard-bootstrap.md).
>
> **Agent skills:** [Knowledge Policies](skills/knowledge-policies.skill.md) · [Decay Tuning](skills/decay-tuning.skill.md) · [Promotion Policies](skills/promotion-policies.skill.md)

### Auto-Relationships

When automatic relationship inference is enabled, it uses these signals:

- **Embedding Similarity** — Related concepts link together
- **Co-access Patterns** — Frequently queried pairs connect
- **Temporal Proximity** — Same-session nodes associate
- **Transitive Inference** — A→B + B→C suggests A→C

### Vector Search

Native semantic search with GPU acceleration and hybrid retrieval support.

> See [Vector Search Guide](user-guides/vector-search.md) and [Qdrant gRPC Endpoint](user-guides/qdrant-grpc.md).
>
> **Agent skills:** [Vector & Full-Text Search](skills/vector-search.skill.md) · [Managed Embeddings](skills/managed-embeddings.skill.md) · [RAG Procedures](skills/rag-procedures.skill.md)

**Cypher (Neo4j-compatible):**

```cypher
CALL db.index.vector.queryNodes('embeddings', 10, 'machine learning guide')
YIELD node, score
RETURN node.content, score
```

**Hybrid search (REST):**

```bash
curl -X POST http://localhost:7474/nornicdb/search \
  -H "Content-Type: application/json" \
  -d '{"query": "machine learning", "limit": 10}'
```

More API entry points:

- **GraphQL** hybrid search: `POST /graphql` with `search(query, options)`
- **gRPC** (Qdrant-compatible): `Points.Search` / `Points.Query(Document.text)`
- **Nornic native gRPC**: `NornicSearch/SearchText` (additive client)
- See `docs/user-guides/nornic-search-grpc.md` for additive proto setup without forking Qdrant drivers.

### Heimdall AI Assistant

Heimdall responds to natural-language requests for database status, metrics, and health checks.

```bash
# Enable Heimdall
NORNICDB_HEIMDALL_ENABLED=true ./nornicdb serve
```

**Natural Language Queries:**

- "Get the database status"
- "Show me system metrics"
- "Run health check"

**Plugin System:**

- Create custom actions the AI can execute
- Lifecycle hooks (PrePrompt, PreExecute, PostExecute)
- Database event monitoring for autonomous actions
- Inline notifications with proper ordering

See [Heimdall AI Assistant Guide](user-guides/heimdall-ai-assistant.md) and [Plugin Development](user-guides/heimdall-plugins.md).

### APOC Functions

Load the bundled APOC plugin to run these examples. The server also provides a subset of APOC functions directly.

```cypher
// Text processing
RETURN apoc.text.camelCase('hello world')  // "helloWorld"
RETURN apoc.text.slug('Hello World!')      // "hello-world"

// Math and scoring
RETURN apoc.math.sigmoid(0)                     // 0.5
RETURN apoc.scoring.cosine([1,0], [0,1])        // 0.0

// Collections
RETURN apoc.coll.sum([1, 2, 3, 4, 5])      // 15
```

Drop custom `.so` plugins into `/app/plugins/` for automatic loading. See the [APOC Plugin Guide](features/plugin-system.md).

## Docker Images

All images available at [Docker Hub](https://hub.docker.com/u/timothyswt).

### ARM64 (Apple Silicon)

| Image                                          | Size   | Description                           |
| ---------------------------------------------- | ------ | ------------------------------------- |
| `timothyswt/nornicdb-arm64-metal-bge-heimdall` | 1.1 GB | **Full** - Embeddings + AI Assistant  |
| `timothyswt/nornicdb-arm64-metal-bge`          | 586 MB | **Standard** - With BGE-M3 embeddings |
| `timothyswt/nornicdb-arm64-metal`              | 148 MB | **Minimal** - Core database, BYOM     |
| `timothyswt/nornicdb-arm64-metal-headless`     | 148 MB | **Headless** - API only, no UI        |

### AMD64 (Linux/Intel)

| Image                                     | Size    | Description                          |
| ----------------------------------------- | ------- | ------------------------------------ |
| `timothyswt/nornicdb-amd64-cuda-bge`      | ~4.5 GB | **GPU + Embeddings** - CUDA + BGE-M3 |
| `timothyswt/nornicdb-amd64-cuda`          | ~3 GB   | **GPU** - CUDA acceleration, BYOM    |
| `timothyswt/nornicdb-amd64-cuda-headless` | ~2.9 GB | **GPU Headless** - API only          |
| `timothyswt/nornicdb-amd64-cpu`           | ~500 MB | **CPU** - No GPU required            |
| `timothyswt/nornicdb-amd64-cpu-headless`  | ~500 MB | **CPU Headless** - API only          |

**BYOM** = Bring Your Own Model (mount at `/app/models`)

```bash
# With your own model
docker run -d -p 7474:7474 -p 7687:7687 \
  -v /path/to/models:/app/models \
  timothyswt/nornicdb-arm64-metal:latest

# Headless mode (API only, no web UI)
docker run -d -p 7474:7474 -p 7687:7687 \
  -v nornicdb-data:/data \
  timothyswt/nornicdb-arm64-metal-headless:latest
```

### Headless Mode

For embedded deployments, microservices, or server-only use cases, NornicDB supports headless mode, which disables embedded UI assets, SPA/bootstrap routes, and browser IDEs while keeping core APIs available.

**Runtime flag:**

```bash
nornicdb serve --headless
```

**Environment variable:**

```bash
NORNICDB_HEADLESS=true nornicdb serve
```

**Build without UI (smaller binary):**

```bash
# Native build
make build-headless

# Docker build
docker build --build-arg HEADLESS=true -f docker/Dockerfile.arm64-metal .
```

## Configuration

```yaml
# nornicdb.yaml
server:
  bolt_port: 7687
  http_port: 7474
  host: localhost

database:
  data_dir: ./data
  async_writes_enabled: true
  async_flush_interval: 50ms
  async_max_node_cache_size: 50000
  async_max_edge_cache_size: 100000

embedding:
  enabled: true
  provider: local # or ollama, openai
  model: bge-m3.gguf
  url: ""
  dimensions: 1024

embedding_worker:
  chunk_size: 8192
  chunk_overlap: 50

memory:
  decay_enabled: true
  decay_interval: 3600
  auto_links_enabled: true
  auto_links_similarity_threshold: 0.82
```

## Use Cases

- **AI Agent Memory** — Persistent, queryable memory for LLM agents
- **Knowledge Graphs** — Auto-organizing knowledge bases
- **RAG Systems** — Vector + graph retrieval in one database
- **Graph-RAG for LLM Inference** — Simplify retrieval pipelines by combining graph traversal, hybrid search, and provenance in one engine
- **Session Context** — Decaying conversation history
- **Research Tools** — Connect papers, notes, and insights
- **Canonical Truth Stores** — Versioned facts, temporal validity, and append-only mutation history in a graph model
- **Financial Systems** — Loan/risk state reconstruction with as-of reads and audit receipts
- **Compliance & RegTech** — KYC/AML state changes, policy/rule versioning, and non-overlapping validity enforcement
- **Audit Platforms** — Correlate graph mutations to WAL sequence ranges and receipt hashes
- **AI Governance & Lineage** — Track model assertions, overrides, and fact provenance over time

## Documentation

Start with the docs hub for role/task navigation, then use the issue index for symptom-first troubleshooting:

- Public documentation site: [https://orneryd.github.io/NornicDB/](https://orneryd.github.io/NornicDB/)
- [Documentation Hub](README.md)
- [Issue Index](issues-index.md)

| Guide                                                                         | Description                                                        |
| ----------------------------------------------------------------------------- | ------------------------------------------------------------------ |
| [Getting Started](getting-started/README.md)                             | Installation & quick start                                         |
| [Docker Image Quick Reference](getting-started/image-quick-reference.md) | Full runtime image matrix                                          |
| [Hot-Path Cypher Cookbook](performance/hot-path-query-cookbook.md)       | Proven query shapes for fast latency                               |
| [Agent Skills](skills/README.md)                                         | Claude/agent skill files for the Cypher surface                    |
| [API Reference](api-reference/README.md)                                 | Cypher functions & procedures                                      |
| [User Guides](user-guides/README.md)                                     | Complete examples & patterns                                       |
| [Performance](performance/README.md)                                     | Benchmarks vs Neo4j                                                |
| [Neo4j Migration](neo4j-migration/README.md)                             | Compatibility & feature parity                                     |
| [Migration Scripts](../scripts/migration/README.md)                              | Runnable Neo4j and Qdrant → NornicDB migrations (Python, Go, Node) |
| [Architecture](architecture/README.md)                                   | System design & internals                                          |
| [Docker Guide](../docker/README.md)                                              | Build & deployment                                                 |
| [Development](development/README.md)                                     | Contributing & development                                         |

Additional deep dives referenced above:

- [Hybrid query benchmarks](performance/hybrid-query-benchmarks.md)
- [Canonical graph ledger](user-guides/canonical-graph-ledger.md)
- [Historical reads and MVCC retention](user-guides/historical-reads-mvcc-retention.md)
- [Cypher parser modes](architecture/cypher-parser-modes.md)

## Comparison

| Platform     | Category                          | Query Language Support (and protocol)                                              | Native Vector Search     | Canonical Graph + Temporal Ledger Pattern                     | Queryable Mutation Log + Receipts                    | Embedded/Self-Hosted Focus |
| ------------ | --------------------------------- | ---------------------------------------------------------------------------------- | ------------------------ | ------------------------------------------------------------- | ---------------------------------------------------- | -------------------------- |
| **NornicDB** | Graph + Vector + Canonical Ledger | **Cypher via Bolt**; also HTTP/GraphQL and gRPC (Qdrant-compatible + NornicSearch) | **Yes**                  | **Yes**                                                       | **Yes**                                              | **Yes**                    |
| Neo4j        | Graph DB                          | Cypher via Bolt/HTTP                                                               | Yes                      | Partial (manual modeling)                                     | Partial (logs exist, not first-class receipts model) | Server-first               |
| Memgraph     | Graph DB                          | openCypher via Bolt/HTTP                                                           | Partial/varies by setup  | Partial (manual)                                              | Partial (manual/integration)                         | Server-first               |
| TigerGraph   | Graph analytics DB                | GSQL via REST++/native endpoints                                                   | Partial/extension-driven | Partial (manual)                                              | Partial (manual/integration)                         | Server-first               |
| Qdrant       | Vector DB                         | Qdrant query/filter API via gRPC/REST                                              | Yes                      | No (not graph-native)                                         | No                                                   | Server-first               |
| Weaviate     | Vector DB                         | GraphQL + REST APIs                                                                | Yes                      | Partial (knowledge graph features, not Cypher property graph) | No                                                   | Server-first               |
| Amazon QLDB  | Ledger DB                         | PartiQL via AWS API/SDK                                                            | No                       | Partial (ledger + temporal history, not graph-native)         | Yes (ledger-native)                                  | Managed service            |

> Snapshot is capability-oriented and high-level; exact behavior depends on edition/configuration and workload design.

## Building

### Native Binary

```bash
# Basic build
make build

# Headless (no UI)
make build-headless

# With local LLM support
make build-localllm
```

### Docker Images

```bash
# Download models for Heimdall builds (automatic if missing)
make download-models        # BGE-M3 + qwen3-0.6b (~750MB)
make check-models          # Verify models present

# ARM64 (Apple Silicon)
make build-arm64-metal                  # Base (BYOM)
make build-arm64-metal-bge              # With BGE embeddings
make build-arm64-metal-bge-heimdall     # With BGE + Heimdall AI
make build-arm64-metal-headless         # Headless (no UI)

# AMD64 CUDA (NVIDIA GPU)
make build-amd64-cuda                   # Base (BYOM)
make build-amd64-cuda-bge               # With BGE embeddings
make build-amd64-cuda-bge-heimdall      # With BGE + Heimdall AI
make build-amd64-cuda-headless          # Headless (no UI)

# AMD64 CPU-only
make build-amd64-cpu                    # Minimal
make build-amd64-cpu-headless           # Minimal headless

# Build all variants for your architecture
make build-all

# Deploy to registry
make deploy-all             # Build + push all variants
```

### Cross-Compilation

```bash
# Build for other platforms from macOS
make cross-linux-amd64     # Linux x86_64
make cross-linux-arm64     # Linux ARM64
make cross-rpi             # Raspberry Pi 4/5
make cross-windows         # Windows (CPU-only)
make cross-all             # All platforms
```

## Roadmap

### Completed

- [x] Neo4j Bolt protocol
- [x] Configurable RBAC and oAuth support
- [x] Cypher query engine (52 functions)
- [x] Cypher 25 shared grammar foundation — `LET`, `FILTER`, `FOR` reading clauses and the `CYPHER 5` / `CYPHER 25` header
- [x] Correctly-rounded math — musl `libm` ports for `exp`/`log`/`pow` and trigonometry
- [x] MCP database pinning — `/mcp/{database}` targets one database for every tool call
- [x] Memory decay system
- [x] GPU acceleration (Metal, CUDA)
- [x] Vector & full-text search
- [x] Auto-relationship engine
- [x] HNSW vector index
- [x] Metadata/Property Indexing (single- and multi-property)
- [x] SIMD Implementation
- [x] Clustering support
- [x] Sharding (Composite DB + Remote Constituents)
- [x] Data Explorer UI (Browser query editor, semantic search, node details)
- [x] GDPR Compliance
- [x] per-DB Search Index Overrides for BM2 and HNSW as independently levers for deferred or skipped construction (`docs/plans/okf-admin-import-export-plan.md`)
- [x] Bulk Import Tool
- [x] Cross-platform GPU-assisted HNSW construction with CPU-serving persistence parity (`docs/plans/archive/gpu-hnsw-construction-plan.md`)
- [x] Production message localization (message catalog, all core phases complete) (`docs/plans/archive/localization-consolidation-plan.md`)

### Planned (from `docs/plans`)

- [ ] Neo4j-compatible end-to-end streaming execution + wrapper driver/ORM (`docs/plans/neo4j-compatible-streaming-driver-and-server-plan.md`)
- [ ] UI enhancement backlog (search/config/admin UX improvements) (`docs/plans/ui-enhancements.md`)
- [ ] Fine-grained RBAC: security administration commands and graph privileges, including property-based rules ([#935](https://github.com/orneryd/NornicDB/issues/935))
- [ ] User impersonation: `IMPERSONATE` privilege and Bolt `imp_user` ([#936](https://github.com/orneryd/NornicDB/issues/936))
- [ ] Change Data Capture: `txLogEnrichment`, `db.cdc.*` procedures and change events ([#937](https://github.com/orneryd/NornicDB/issues/937))
- [ ] Query API v2 (typed JSON transactions, bookmarks, impersonated user)
- [ ] Full Cypher 25 conformance beyond the shared grammar foundation (`docs/plans/cypher-convergence-plan.md`)

## Contributors

Special thanks to everyone who helps make NornicDB better. See [CONTRIBUTORS.md](../CONTRIBUTORS.md) for a list of community contributors.

## License

MIT License — See [LICENSE.md](../LICENSE.md) for details.

Patent rights are handled via a defensive non-assertion grant in [PATENTS.md](../PATENTS.md). This keeps the project open for broad use (including commercial use) while adding patent retaliation protection.

See [NOTICES.md](../NOTICES.md) for third-party license information, including bundled AI models (BGE-M3, Qwen2.5) and dependencies.

---

<p align="center">
  <em>Psygnosis is a play on words or portmanteau meaning “mind" + "knowledge” in greek</em>
</p>
