# NornicDB Metrics Reference

Auto-generated from `pkg/observability/catalog_*.go` and `registry.go` (excluding tests). Total: 86 metrics.

## Audit

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_audit_events_lost_total` | counter | - | Audit events whose line could not be written, for example on a full disk, or not be flushed, so that nobody knows whether it is on the disk. Above 0 the audit trail may have a gap. |

## Auth

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_auth_attempts_total` | counter | `result`, `protocol` | Authentication attempts by result (closed enum: success, failure, denied) and protocol (closed enum: bolt, http, grpc). No `user`/`user_id`/`email`/`ip` labels — Phase 3 D-03a forbidden-label panic is the registration-time gate. Per-protocol observation site lives in the protocol adapter  |

## Bolt

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_bolt_connections_active` | gauge | `transport` | Number of currently-active Bolt protocol connections by transport. Transport enum closed (tcp, tcp_tls, ws, ws_tls). |
| `nornicdb_bolt_connections_rejected_total` | counter | `reason` | Bolt connections rejected before session loop start. Reason enum closed (max_connections, sniff_timeout, auth_timeout, tls_handshake, ws_handshake, oversized_message, requires_tls, unrecognized_prefix, ws_disabled). |
| `nornicdb_bolt_connections_total` | counter | `result`, `transport` | Bolt connections terminated by result and transport. Result enum closed (CONTEXT D-11: success, error, timeout). Transport enum closed (tcp, tcp_tls, ws, ws_tls). |
| `nornicdb_bolt_message_duration_seconds` | histogram | `op` | Per-message dispatch duration. PULL chunks NOT separately observed (D-11b — chunk timing rolls up into parent PULL). |
| `nornicdb_bolt_messages_total` | counter | `op`, `result` | Bolt messages dispatched by op and result. Op enum closed (CONTEXT D-11a: hello, run, pull, begin, commit, discard, reset, goodbye, route, ack_failure). Result enum closed (success, error). |
| `nornicdb_bolt_packstream_decode_errors_total` | counter | `reason` | Packstream decode failures classified by closed reason enum. Reason enum closed (CONTEXT D-11c: truncated, invalid_marker, wrong_type, oversize). Free-form err.Error() MUST NEVER reach this Vec — classification via reasonFromError() at decode boundary. |
| `nornicdb_bolt_session_duration_seconds` | histogram | - | Wall-clock lifetime of each Bolt session (accept → close). |
| `nornicdb_bolt_websocket_oversized_total` | counter | - | WebSocket messages dropped because they exceeded the configured frame size limit. |

## Cache

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_build_info` | gauge | - | Build identification (constant 1; metadata in const labels). Labels: version, commit, go_version, backend. |
| `nornicdb_cache_evictions_total` | counter | `cache`, `reason` | Cache evictions per cache and reason. Reason enum closed (CONTEXT D-12b: lru, ttl, capacity, manual). |
| `nornicdb_cache_hits_total` | counter | `cache` | Cache hits per cache. Cache enum is closed (CONTEXT D-12). |
| `nornicdb_cache_misses_total` | counter | `cache` | Cache misses per cache. Cache enum is closed (CONTEXT D-12). |
| `nornicdb_cache_size_bytes` | gauge | `cache` | Approximate cache size in bytes per cache (gauge). |
| `nornicdb_process_uptime_seconds` | gauge | - | Wall-clock seconds since the bag was constructed (≈ process start). |

## Cypher

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_cypher_active_transactions` | gauge | - | Currently-open Cypher transactions. Inc on Begin; Dec on Commit/Rollback (deferred pair). |
| `nornicdb_cypher_planner_cache_hits_total` | counter | - | Hits in the live Cypher statement-analysis cache used by query execution. |
| `nornicdb_cypher_planner_cache_misses_total` | counter | - | Misses in the live Cypher statement-analysis cache used by query execution. |
| `nornicdb_cypher_planner_cache_size` | gauge | - | Current normalized statement-analysis cache occupancy (entries). |
| `nornicdb_cypher_planner_duration_seconds` | histogram | `op_type` | Cypher planning step latency (parse + plan + cache lookup). Tenant-independent — planner cost is the same per op_type regardless of database. |
| `nornicdb_cypher_queries_total` | counter | `op_type` | Cypher queries by op_type (closed enum: read, write, schema, admin, fabric, parse_error). database label included when tenant-labels-enabled per D-08. |
| `nornicdb_cypher_query_duration_seconds` | histogram | `op_type` | Cypher query latency seconds. Same label-set as queries_total so _total and _seconds_count series have identical cardinality. |
| `nornicdb_cypher_rows_returned_rows` | histogram | `op_type` | Cypher result-set size in rows. Long-tail buckets per RowCountBuckets (1 to 1M). |
| `nornicdb_cypher_slow_queries_total` | counter | - | Cypher queries that exceeded slow_query_threshold_seconds. Matches the Phase 2 D-04c slow-query log emission gate. |
| `nornicdb_cypher_slow_query_threshold_seconds` | gauge | - | Configured slow-query threshold (seconds). GaugeFunc — reflects cfg.Logging.SlowQueryThreshold() on every scrape; no event wiring required for config reload (D-15b). Returns 0 on callback panic (RISK-8 mitigation). |
| `nornicdb_cypher_transaction_conflicts_total` | counter | - | MVCC conflicts surfaced from storage at the Cypher transaction wrapper (D-16: storage detects, Cypher counts; storage layer never imports observability — preserves AGENTS.md §8 separation). |

## Embed

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_embed_cache_hits_total` | counter | - | Embedding cache hits (in-process LRU keyed by FNV-1a hash of input text). Bridges into the cross-cutting Cache bag at the call site. |
| `nornicdb_embed_cache_misses_total` | counter | - | Embedding cache misses (compute-and-store path). Bridges into the cross-cutting Cache bag. |
| `nornicdb_embed_duration_seconds` | histogram | `provider`, `model`, `mode` | Per-call embedding latency by provider/model/mode. Uses EmbeddingLatencyBucketsSeconds (long-tail to 600s per MET-05) — local llama can be slow on first warmup. |
| `nornicdb_embed_ffi_panics_total` | counter | `mode` | Recovered CGo / purego panics from local llama.cpp FFI call sites. mode = build-tag-derived backend at panic time (closed enum: gpu, cpu, cuda, metal, vulkan). Per D-09: server stays up — counter increments and panic converts to error. |
| `nornicdb_embed_processed_total` | counter | `provider`, `model`, `result`, `mode` | Embedding processing outcomes by provider (closed enum: ollama, openai, local, other), model (open-ish; ceiling 250), result (closed enum: success, failure, cached), and mode (closed enum: gpu, cpu, cuda, metal, vulkan). Cardinality bounded by RESEARCH §Q11. |
| `nornicdb_embed_queue_depth` | gauge | - | Embedding queue depth (nodes pending embedding) at scrape time. GaugeFunc — reads EmbedProbe.QueueLen() on every scrape; returns 0 on probe panic (RISK-8 mitigation). |
| `nornicdb_embed_worker_running` | gauge | - | Embedding worker lifecycle indicator (1 = running, 0 = stopped). Set at StartWorkers/Stop hook sites per D-15b binary-state distinction; NOT a GaugeFunc. |

## Http

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_http_in_flight_requests` | gauge | - | Number of HTTP requests currently being processed. |
| `nornicdb_http_request_body_bytes` | histogram | `method`, `path_template` | HTTP request body size in bytes (Content-Length). |
| `nornicdb_http_request_duration_seconds` | histogram | `method`, `path_template`, `status_class` | HTTP request latency seconds. Labels: method, path_template (r.Pattern), status_class (1xx-5xx), database (when tenant-labels enabled per D-08). |
| `nornicdb_http_requests_total` | counter | `method`, `path_template`, `status_class` | HTTP requests by method, path_template, status_class. Same label-set as request_duration_seconds (database when D-08 flag enabled). |
| `nornicdb_http_response_body_bytes` | histogram | `method`, `path_template` | HTTP response body size in bytes (bytes written by handler). |

## Knowledge_policy

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_knowledge_policy_access_flush_batch_rows` | histogram | - | Row count of each AccessFlusher flush. p99 near maxBufferSize indicates backpressure; consider raising maxBufferSize or lowering DecayInterval. |
| `nornicdb_knowledge_policy_access_flush_buffer_fullness` | gauge | - | Fraction of AccessFlusher buffer occupancy (0.0..1.0). GaugeFunc reading len(buffer)/maxBufferSize on every scrape. Sustained >0.9 indicates the flush interval can't keep up. |
| `nornicdb_knowledge_policy_access_flush_duration_seconds` | histogram | - | End-to-end wall-clock time for AccessFlusher.Flush(). Correlates with storage write p99 on the same process. |
| `nornicdb_knowledge_policy_decay_score` | histogram | `entity_kind` | Post-decay score distribution (0.0..1.0), sampled 1/32 to bound hot-path cost. Bimodal = healthy, flat = misconfigured half-life. See ObserveDecayScoreSampled chokepoint. |
| `nornicdb_knowledge_policy_deindex_enqueued_total` | counter | `entity_kind` | Entities enqueued for secondary-index removal after a visibility flip (EnqueueDeindexIfSuppressed). Upstream cost generator for label/edge_between/temporal/embedding index rebuilds. |
| `nornicdb_knowledge_policy_on_access_mutations_total` | counter | `result` | On-access policy evaluations by result (closed enum: applied, skipped_no_policy, error). Fires from resolveOnAccessPolicy / applyOnAccessMutations in pkg/knowledgepolicy/on_access_runtime.go. |
| `nornicdb_knowledge_policy_read_filter_dropped_total` | counter | `entity_kind` | Nodes/edges dropped by the read-path decay filter (pkg/storage/badger_decay_filter.go). Fired via the atomic-pointer global bridge to avoid threading a meter through every storage iterator signature. Experimental for first two releases — label axis may be revised once real-world cardinality is observed. |
| `nornicdb_knowledge_policy_reconcile_total` | counter | `trigger` | Policy-change reconcile passes by trigger (closed enum: schema_change, startup, manual). Fired from ReconcileDecaySuppressionWithChanges. |
| `nornicdb_knowledge_policy_scored_total` | counter | `entity_kind`, `result` | Knowledge-policy scoring evaluations by entity_kind (closed enum: node, edge, property) and result (closed enum: visible, suppressed, no_decay). Fires on every Scorer.score() call; suppressed/visible ratio = working-set attrition rate. |
| `nornicdb_knowledge_policy_suppressions_total` | counter | `entity_kind`, `reason` | Suppression events by entity_kind and reason (closed enum: below_threshold, score_floor, on_access, explicit_flag, rule_cap). Subset of scored_total{result=\ |

## Mvcc

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_mvcc_active_readers` | gauge | - | Count of currently-open MVCC reader snapshots. Returns 0 on probe panic (RISK-8 mitigation). |
| `nornicdb_mvcc_oldest_reader_age_seconds` | gauge | - | Wall-clock age (seconds) of the oldest active MVCC reader snapshot. Returns 0 on probe panic (RISK-8 mitigation). |
| `nornicdb_mvcc_pinned_bytes` | gauge | - | Cumulative bytes pinned by all active MVCC reader snapshots (RISK-2 accessor on storage.BadgerEngine). Returns 0 on probe panic (RISK-8 mitigation). |
| `nornicdb_mvcc_pressure_band` | gauge | `database`, `band` | Effective MVCC lifecycle pressure band indicator. Active band = 1, others = 0. Closed band enum: normal, warn, high, critical. |

## Registry

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_otel_bsp_dropped_spans_total` | counter | - | Cumulative spans dropped due to BSP backpressure (TRC-02). |
| `nornicdb_otel_bsp_queue_depth` | gauge | - | Current depth of the BatchSpanProcessor queue (TRC-02). |
| `nornicdb_otel_sample_rate_mismatch_total` | counter | - | Cumulative peer-replica sample-rate mismatches observed (TRC-24). Populated by Phase 7 replication wiring. |

## Replication

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_replication_apply_duration_seconds` | histogram | - | Per-command apply latency at the replicator chokepoint. Phase-3-locked LatencyBucketsSeconds (≤10s tail). Hot-path: single Bound observer cached in pkg/replication.Replicator struct field per MET-25. No labels — per-cluster distribution. |
| `nornicdb_replication_apply_index` | gauge | - | Last applied log index. Set at apply-advance log sites (D-15a). Per-cluster — no labels. |
| `nornicdb_replication_commit_index` | gauge | - | Last committed log index. Set at commit-advance log sites (D-15a). Per-cluster — no labels. |
| `nornicdb_replication_lag_bytes` | gauge | `peer` | Unacknowledged replication command payload bytes on an HA primary with the native WAL adapter; absent when byte accounting is unavailable. The peer label uses PeerConfig.ID when set and PeerConfig.Addr otherwise. Mode-aware cardinality ceiling: ha_standby=8, raft=16, multi_region=64 (D-05a). Stale peers are removed by the peer metrics GC component (D-05b). |
| `nornicdb_replication_lag_entries` | gauge | `peer` | Per-peer replication lag in log entries. Same peer-label discipline as lag_bytes. Mode-aware ceiling per D-05a. |
| `nornicdb_replication_last_contact_seconds` | gauge | `peer` | Unix timestamp of the last successful HA heartbeat with each peer, or zero before first contact. The value stays fixed during failed heartbeats. Operators alert on `time() - nornicdb_replication_last_contact_seconds{...} > N` per Phase 9 Helm/Grafana plan. Per-peer; mode-aware ceiling per D-05a. |
| `nornicdb_replication_leader_changes_total` | counter | - | Total leader-boundary transitions (non-leader→leader OR leader→non-leader). Keystone alert metric for cluster instability. Increments at lifecycle log sites (D-15a). |
| `nornicdb_replication_role` | gauge | - | Current replication role as numeric enum (-1=unknown, 0=follower, 1=candidate, 2=leader, 3=standby). Set at the same lifecycle log sites that emit 'became leader' etc. (D-15a). Per-cluster — no labels. |
| `nornicdb_replication_rtt_seconds` | histogram | `peer` | Per-peer round-trip time observed at AppendEntries response chokepoint. Same peer-label discipline as lag_bytes. Mode-aware ceiling per D-05a. |
| `nornicdb_replication_term` | gauge | - | Current Raft term. Set at term-change log sites (D-15a). Per-cluster — no labels. |

## Search

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_search_candidates_rows` | histogram | - | Distribution of candidate counts per search request (vector + BM25 candidates considered before the fuse stage trims to SearchOptions.Limit). RowCountBuckets (1 to 1M). |
| `nornicdb_search_cursor_events_total` | counter | `outcome` | Durable search cursor lifecycle events by closed outcome. |
| `nornicdb_search_cursor_retained_bytes` | gauge | - | Reported descriptor bytes retained by durable search cursors. |
| `nornicdb_search_cursors_active` | gauge | - | Current process-local durable search cursors. |
| `nornicdb_search_duration_seconds` | histogram | `database`, `mode`, `stage` | Per-stage search latency by [database], mode, stage. stage is a closed enum {embed, index, fuse} representing the three pipeline phases. Hot-path: pre-bound observers cached in pkg/search.Service struct fields per MET-25. database label gated by tenant flag (D-08). |
| `nornicdb_search_index_size_bytes` | gauge | `kind` | Search index size in bytes by kind (closed enum: hnsw, bm25). Populated by Set() at index-build/load events; GaugeFunc fallback reads SearchProbe.IndexSizeBytes(kind) on every scrape (D-15b; defer-recover returns 0 on panic per RISK-8 mitigation). |
| `nornicdb_search_index_size_bytes_live` | gauge | `kind` | Estimated bytes across loaded databases. HNSW counts live float32-equivalent vector payload. BM25 counts retained procedure corpora. Neither measures resident memory. |
| `nornicdb_search_requests_total` | counter | `database`, `mode`, `result` | Search requests by [database], mode (closed enum: vector, bm25, hybrid), and result (closed enum: success, no_results, error). database label gated by tenant flag (D-08). |

## Storage

| Metric | Type | Labels | Description |
|--------|------|--------|-------------|
| `nornicdb_storage_bytes` | gauge | `kind` | Storage size in bytes by kind (closed enum: nodes, edges, index, mvcc, metadata, wal, search). Physical Badger family sizes and pending NornicDB journal bytes are sampled every 30s. |
| `nornicdb_storage_compaction_duration_seconds` | histogram | `level` | BadgerDB compaction wall-clock time by level. |
| `nornicdb_storage_compactions_total` | counter | `level`, `result` | BadgerDB compactions by level and result. Bounded by BadgerDB's compaction-level surface — no user input flows to label values. |
| `nornicdb_storage_edges_total` | gauge | - | Total edge count in storage. GaugeFunc — reads StorageProbe.EdgeCount() on every scrape; returns 0 on probe panic (RISK-8 mitigation). |
| `nornicdb_storage_id_dict_counter_edges` | gauge | - | Monotonic counter of edge numIDs ever allocated. |
| `nornicdb_storage_id_dict_counter_nodes` | gauge | - | Monotonic counter of node numIDs ever allocated. Does not decrease — recycled numIDs don't change this number; the freelist gauge tracks reusable parked IDs. |
| `nornicdb_storage_id_dict_freelist_edges` | gauge | - | Edge numIDs parked on the debounced freelist. |
| `nornicdb_storage_id_dict_freelist_nodes` | gauge | - | Node numIDs parked on the debounced freelist awaiting TTL expiry. When it drops to zero, allocation falls back to bumping the counter. |
| `nornicdb_storage_index_rebuild_total` | counter | `database`, `index`, `result` | Index-rebuild events by [database], index (closed enum: label, edge_between, temporal, embedding, user_created), and result (success, failure, aborted). D-13c: arbitrary user index names bucket to user_created — closed-enum discipline prevents cardinality bombs. |
| `nornicdb_storage_nodes_total` | gauge | - | Total node count in storage. GaugeFunc — reads StorageProbe.NodeCount() on every scrape; returns 0 on probe panic (RISK-8 mitigation). |
| `nornicdb_storage_op_duration_seconds` | histogram | `op` | Storage operation latency by op (closed enum: get, put, delete, scan). Hot-path: pre-bound observers cached in BadgerEngine struct fields (MET-25). |
| `nornicdb_storage_wal_lag_bytes` | gauge | - | Bytes of the root NornicDB write-ahead journal that no recovery snapshot has retired yet. The next snapshot is due when it reaches half the size of the last one. Excludes covered files that retention keeps and Badger value-log capacity. |

