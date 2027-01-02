# Memory accounting and limits

Choose a process/container budget, then tune storage and query work within it. No NornicDB setting makes arbitrary workloads immune to out-of-memory termination.

## Accounting boundaries

| Control or measurement | What it covers | Limitation |
| --- | --- | --- |
| Container/OS hard limit | Memory charged by the OS to a process or cgroup. | The kernel can terminate the process. Shared cgroups include other processes and file cache. |
| Go runtime target | Go-managed heap, stacks, and runtime memory through a soft GC target. | Not a total RSS cap; native models, GPU memory, mappings, and kernel charges need separate headroom. |
| Application soft maximum | Sampled Linux cgroup usage plus reservations for admitted work. | Does not immediately account for every allocation or preempt all accepted work. |
| Transaction estimates | Tracked query structures, staged writes, and shared transaction pools. | Not the process's physical memory, all caches, or every operator allocation. |
| Cache/buffer options | Particular entry counts, Badger arenas/caches, generations, or indexes. | Not one combined application byte cap. Entry and operation counts are not bytes. |
| Database storage-byte quotas | Persisted graph storage accounting. | Not RAM. Storage-size calculation is separate from startup recovery and query memory. |

Read Go heap, RSS, cgroup usage/limits, native allocations, and GPU allocation separately. A low live heap can coexist with high RSS/cgroup usage because idle heap pages, mappings, file cache, or other processes remain charged. Do not sum overlapping measurements as independent allocations.

## Badger read cache budgets

Each open Badger engine tracks four independent budgets for cached graph data. Logical databases sharing an engine draw from the same budgets. Count a separate set for each isolated engine.

| Cached data | Default estimated byte limit | Default count limit |
| --- | ---: | --- |
| Full and query node images, including vectors | 256 MiB shared by both maps | 10,000 entries per map |
| Individual relationship bodies | 256 MiB | 10,000 entries |
| Complete relationship lists by type | 256 MiB | 50 types |
| Decoded MVCC node bodies | 256 MiB | 10,000 entries |

The first three budgets total 768 MiB. Including decoded MVCC bodies brings the total to **1 GiB per engine** if all four fill. These limits apply to estimated retained bytes. The engine does not reserve 1 GiB at startup. Leave additional room for Badger block and index caches, active transactions, search indexes, compaction and the Go runtime. Measure peak RSS during concurrent writes and snapshots.

An oversized relationship update invalidates the previous cached value even when the replacement cannot fit. A type scan that exceeds its budget still returns the complete result. The next request reads it again, so a single large scan can use more memory than the cache retains.

In server configuration, `database.badger_node_cache_max_entries` controls the entry counts for node images, relationship bodies and decoded MVCC bodies. `database.badger_edge_type_cache_max_types` controls the type count. [Low-memory mode](low-memory-mode.md) can reduce these counts. Neither setting changes the byte limits.

Direct Go callers can set `storage.BadgerOptions.NodeCacheMaxBytes` to apply the same limit independently to each of the first three budgets. Use `NodeBodyCacheMaxBytes` for decoded MVCC bodies. Zero selects the default for either option.

### Process-wide SST read cache

Badger shares one pool for SST block and encrypted table index reads across the
process. Shared logical databases, isolated databases and Qdrant collections
all draw from this pool. Store identity keeps their cached data separate.

Set `NORNICDB_BADGER_READ_CACHE_BYTES` to a whole number of bytes before starting
NornicDB. The pool assigns two thirds to blocks and one third to encrypted table
indexes. For example, `NORNICDB_BADGER_READ_CACHE_BYTES=100663296` budgets 64 MiB
for blocks and 32 MiB for indexes. With the setting unset, the first engine
selects the process budget from its profile. Normal server startup uses 384 MiB
and low-memory startup uses 12 MiB. Embedded callers opening engines with mixed
profiles can set the environment variable to choose the budget independently of
open order. Restart to apply a different budget.

These capacities cover admitted SST read cache entries. Graph image caches,
memtables, search indexes and temporary read buffers have separate costs. The
pool releases its retained entries when the last engine closes. If a workload
benefits from multiple large active stores, tune the process budget against its
combined working set.

## Go runtime target

The canonical settings accept a non-negative **integer number of bytes**:

| Surface | Setting |
| --- | --- |
| YAML | `memory.go_runtime_limit_bytes: "6442450944"` |
| Environment | `NORNICDB_GO_MEMORY_LIMIT_BYTES=6442450944` |
| CLI | `--go-memory-limit-bytes=6442450944` |

Unset, the server uses 60% of the tighter detected finite cgroup or physical-memory limit, unless an existing `GOMEMLIMIT` fits. A configured target above the detected ceiling is lowered to that 60% value with a startup warning. Explicit `0` disables NornicDB automatic sizing and skips applying a new Go target. It does not clear an already active `GOMEMLIMIT` or a target set by the host application. On a bare host, `GOMEMLIMIT=off` remains an explicit unlimited choice; a finite cgroup retains its protective automatic target. If neither limit can be detected, automatic resolution preserves an existing runtime target or leaves it unlimited. Server startup fails if an active cgroup memory limit is unreadable or malformed, since falling back to host RAM could exceed the container limit. Embedded hosts that need this fail-closed behavior should call `MemoryConfig.ResolveRuntimeLimitChecked`. Detection happens at startup; a configuration reload does not resize the process-wide Go heap target automatically.

This is a **Go runtime soft target**, not a process RSS cap. File mappings, native embedding models, query concurrency, and other processes still need physical headroom. On a bare 16 GiB host, auto targets about 9.6 GiB of Go-managed memory; qualify peak RSS for the workload before sizing a production host. An embedded caller must apply the same policy explicitly as described below.

For finite cgroups, upgrading from v1.5.5 lowers the automatic target from 85% to 60%. Bare hosts without a finite cgroup previously left the target unset; they now derive 60% from detected physical RAM. An explicit byte target or an existing `GOMEMLIMIT` within the detected ceiling retains its configured value. Operators who choose a higher target should measure peak resident and cgroup memory during their largest concurrent writes; a higher Go target can leave too little room for storage mappings, file cache and native memory.

Canonical byte settings do not accept `auto` or a `g` suffix. Deprecated `NORNICDB_MEMORY_LIMIT`, YAML `memory.runtime_limit`, and `--memory-limit` accept integer **MiB** or `auto`. Legacy `6144` and canonical `6442450944` both describe 6 GiB. Conflicting aliases at the same configuration surface fail startup; canonical wins when both are equal. Do not copy MiB values into a byte setting.

`serve` resolves and applies runtime memory before storage opens. Embedded applications must call `cfg.Memory.ResolveRuntimeLimit()` and `cfg.Memory.ApplyRuntimeMemory()` for the same runtime policy. GC controls are process-wide; another DB does not create its own heap or runtime limit.

## Admission and transaction caps

```yaml
# Example budgets for an 8 GiB container; qualify against your workload.
memory:
  go_runtime_limit_bytes: "6442450944"
  application_soft_max: "6g"
  transaction_total_max: "2g"
  transaction_max: "512m"
  recovery_interval_ms: 5000
  recovery_rearm_ms: 30000
```

Admission and transaction settings use bytes with binary `k`, `m`, `g`, or `t` suffixes. They default to `0`: disabled/unlimited. Automatic runtime sizing does not enable them.

| Scope | Setting |
| --- | --- |
| One transaction | Default `memory.transaction_max` / `NORNICDB_MEMORY_TRANSACTION_MAX`; database override `db.memory.transaction.max`. |
| Database transaction pool | Database override `db.memory.transaction.total.max`. |
| Process transaction pool | `memory.transaction_total_max` / `NORNICDB_MEMORY_TRANSACTION_TOTAL_MAX` (`dbms.memory.transaction.total.max`). |
| Application admission | `memory.application_soft_max` / `NORNICDB_MEMORY_APPLICATION_SOFT_MAX`. |

Database transaction overrides are dynamic for subsequent statements. Runtime/application settings and the process transaction-pool limit require restart/reconfiguration of the owner. Running statements retain captured ceilings and shared retained charges. See [Transaction accounting, errors, and transport admission](transaction-memory-limits.md) for the detailed contract.

### Application pressure

When enabled, the DB policy samples Linux cgroup usage every 250 ms. Samples older than two seconds or unavailable samples reject admission. Headroom is the greater of 128 MiB or 10% of the application maximum, with measured ancestor capacity also enforced. On a host without a usable cgroup usage reading, the policy does not substitute RSS; enabled admission can remain unavailable. Docker Desktop's Linux containers have a different accounting boundary from their Windows/macOS host.

Request metadata/body forecasts and buffered-commit forecasts belong to the shared policy until their work ends. Retries do not free accepted work or bypass stale readings. Cooperative reservations do not impose a hard memory ceiling.

After pressure rejection, the sampler can collect and return idle Go heap pages. Starts are separated by `recovery_interval_ms` (default 5000); another attempt requires a released admitted lease or the quiet rearm interval (default 30000). Rearm must be at least the minimum interval. Rejected retries do not force collections. Native memory and file cache can keep admission closed after reclamation.

## Storage and search working sets

- [Low-memory mode](low-memory-mode.md) selects smaller Badger arenas/caches. It does not enable admission or change WAL sync policy.
- Keep async writes off unless buffered throughput is needed. The generation operation cap is not a byte cap; large properties/vectors can dominate memory. Application admission reserves forecasts for retained buffered commits when enabled.
- Accepted-WAL recovery targets 8 MiB of retained payload per application batch. An oversized commit is processed alone; decoding and other state can exceed that target.
- Lazy search warming defers load/build until first use. It does not unload indexes after requests or reduce the eventual warmed working set.
- A full-text index of `db.index.fulltext` keeps a copy of its texts in memory. The copy stays while searches use it, however short memory is: without it every search would need one of its own. When the memory that a garbage collection cannot give back passes 95% of the runtime target, or the application headroom is used up, every copy goes that no search uses at that moment. Only the one that was used last in each database is spared for a while, a second at least. Several indexes that do not fit into memory together are therefore read again and again when they are searched in turn. No collection is forced for this. Under the application limit garbage and file cache alone cost no copy, but before a request is refused, which all memory in use decides, unused copies go. The one that was used last goes too if the request has its room by that; otherwise it stays. The next search reads the index again. Searches that come meanwhile share that reading, unless it fails: then each reads for itself. A user who may not read all of the indexed data needs a copy of their own; up to four of these are kept, and only where all memory in use, garbage included, leaves room for them. While memory is short none is: each ends with its search. Where there is no room for one more, all copies that no search uses at that moment go before it is made. Many such users searching at once still need a copy each.
- Streaming snapshots/backups avoid whole-corpus materialization, but buffers, dictionaries, indexes, and concurrent queries still need headroom.
- Native model weights, inference contexts, GPU offload, and drivers need separate budgets. Use external inference or smaller models when needed.

## Diagnose before raising caps

```bash
docker stats --no-stream nornicdb
docker inspect --format '{{.State.OOMKilled}} {{.State.ExitCode}}' nornicdb
```

Exit 137 means SIGKILL; it does not alone prove an OOM kill. Exit 143 indicates SIGTERM. Check container state, orchestrator events, cgroup `memory.events`, and host/kernel logs. On cgroup v2 inspect `memory.current`, `memory.max`, and `memory.stat` in the relevant cgroup.

Reduce concurrency and result sizes, bound traversals, tune the measured cache/model working set, then retest. Independent limits can still compete for the same physical budget. Do not disable WAL or delete recovery files to reduce memory use.

## Implementation reference

[Runtime limit resolution](../../pkg/config/cgroup_memory.go), [units and aliases](../../pkg/config/config.go), [CLI runtime/low-memory setup](../../cmd/nornicdb/main.go), [DB policy ownership](../../pkg/nornicdb/db.go), [sampling/reservations](../../pkg/memory/policy.go), and [pressure reclamation](../../pkg/memory/policy_recovery.go).
