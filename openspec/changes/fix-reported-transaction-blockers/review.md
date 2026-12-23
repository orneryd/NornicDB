# Integration review disposition

Runtime source reviewed: `4bde8c6c3`, relative to `c91d4ddf7`.
DeepSeek performed a read-only review; the parent owns these dispositions and
runs the actual public-path checks. Graph retrieval was stale and advisory.

| Finding | Evidence and disposition |
| --- | --- |
| DELETE wait timing differs from SET's direct-value refresh | DELETE must preserve the controlling condition that admits a deletion. A holder count changed during the wait must not admit removing a newly used node. Rechecking the actual locked image, or rejecting retryably, is the report's approved contract; the new implementation intentionally checks every refreshed DELETE guard. The deterministic retained-lock wait control passes under the race detector and preserves holders=2. Ordinary write-locked SET counters retain their existing behavior. |
| DELETE row context differs from SET RHS context | The canonical predicate evaluator receives the complete row map and binds its statement context when needed (`evaluateRowPredicateMode`). The pattern template also receives that row directly. SET additionally binds scalar values for its later value-expression write applicator. Public scalar, function and pattern-map DELETE controls pass under the race detector. |
| Optional admitted clauses could conceal an omitted caller | The production pipeline runner passes `clauses[:idx]` to DELETE in `pipeline_executor.go`; the public inline-property failure was reproduced before the correction and passes afterward. Direct helper tests may omit clause history because it is not available at that helper boundary. |
| Labeled EXISTS/COUNT patterns remain conservatively guarded | Labels are mutable entity state. The topology-only proof excludes bare endpoint identities and static relationship types; labels, property maps, dynamic types and scalar conditions retain source checks. Token readers and reference collection are shared with the canonical parsers. Focused topology and existing Bolt absence-guard checks pass. |
| Non-empty FOREACH list-source coverage | The inherited public `foreach_list_gates_own_literal` report regression exercises a non-empty decision list followed by a literal SET on its own source; the stale decision is rejected. The CREATE-source and 12 implicit counter forms also pass focused checks. Empty and nested-empty bodies retain no mutation dependency. |
| Original changed-ID API floor check moved to shared owner | `snapshotIndexChanges` checks the pruned/uncertain floor before reading or reusing any scope (`badger_transaction_index_scope.go`). The original API retains deleted/relabel-out identities. The explicit writer API alone chooses a smaller complete current label population. |
| Pending deletion/relabel retirement in label repair | Cascade deletion removes the pending body. Native RejectConnected intentionally retains readable metadata until commit, as the existing TestDeleteConnectedNode requires; final commit retires it. Candidate IDs are supersets. New native immediate/deferred deletion, relabel-out and property-change controls pass. Public property/composite indexed DELETE, relabel and key-change controls also pass under the race detector without reviving a query match. An initial test assumed immediate native metadata retirement for RejectConnected; that assumption was corrected to the established API contract rather than changing its production behavior. |

Shared ownership review: both index population alternatives use
`repairNodeIndexBatchLocked`; both exported node-candidate APIs use
`nodeCandidatesSinceSnapshot`; DELETE reuses the retained entity locks and
canonical write guard evaluation; predicate source discovery reuses the existing
pattern/label and semantic-reference readers. No alternate native commit,
serialization, encryption, or publication path was introduced.

## CI duplicate review

The exact-head CI comment on PR #2502 analyzed 135 added/rewritten functions at
`f74221942a40de1aa146754cda1d9369b93c0aa0` against `436ce7c84`. Its job passed;
that is advisory candidate discovery, not an automatic clean-code verdict. The
parent inspected both implementations and their consumers for all four candidates.
Local execution remains omitted per the user's instruction to use CI.

| Candidate | Evidence, sharing considered, and disposition |
| --- | --- |
| `RequiresCommitValidation` / `HasPendingNodeMutations` / `HasPendingEdgeMutations` | The first checks operation-free `edgeCreateNoOps` and `mutationSources.entries`; the other two check physical pending/deleted node or edge overlays. The implicit wrapper separately checks OperationCount and RequiresCommitValidation; graph-count and index fast paths use physical-overlay predicates. `TestMutationSourcesRequireCommitValidationWithoutOperations` proves source-only transactions need validation despite OperationCount=0 and rejects stale sources without creating a publication. Replacing the predicate with either physical-overlay method would restore the reported lost-update defect. The common mutex/boolean syntax is not an interchangeable decision; a generic boolean wrapper would obscure these distinct field owners and remove no domain work. Keep separate predicates. |
| `setPinnedIndexReservationHeadHook` / `setDurableCacheHook` | Both implement the same small lock/set/restore test-instrumentation idiom, but own independent mutex/function pairs. One receives a NodeID during pinned head inspections; the other receives a uint64 at durable publication boundaries. `TestKeyedReadChurnPinnedReservationNegativeProofCachesAndInvalidates` (in transaction_index_keyed_churn_test.go) uses physical-head counts to establish negative-proof reuse and invalidation; durable-cache controls interpose publication and cleanup boundaries. Calling the durable setter cannot install the NodeID callback and sharing its state would mix independent concurrency schedules. A new generic hook type could abstract only this plumbing, requiring both existing owners and their census declarations to change, with no common publication/inspection behavior to consolidate. Retain the two typed instrumentation owners for this correction. |
| `sortedReservationSequences` / localization `sortedKeys` | Both use the standard collect-map-keys-and-sort primitive. The former consumes map[uint64]struct{} and produces exact ordered reservation identities for inflight-proof invalidation. The latter consumes map[string]struct{} inside scripts/localization_inventory's package main and produces deterministic inventory output. It cannot be imported as a runtime owner; its string signature cannot accept reservations. Moving this seven-line primitive into a new generic cross-package utility would add a dependency solely to wrap standard sorting, without sharing domain decisions or removing a separately maintained algorithm. Keep the runtime uint64 helper and existing standalone inventory helper. Pinned-proof invalidation controls and the fresh localization check both passed. |
| `pipelineMergeAggregateGates` / `pipelineMergeAggregateSources` | The actual entity identity/dominance/deduplication algorithm is already the same `pipelineEntitySourceSet.add` owner. Sources allocate a projection-column slice once, select one column and charge its storage; gates allocate a predicate-string map, lazily create each criterion's set and charge criterion bytes independently. Streaming aggregation calls both for every row, and the provenance merger separately preserves their respective shapes. Reusing the entire source function would erase predicate identity or need synthetic projection indices and alter budget/ownership accounting. Sharing the few add-and-charge lines via another wrapper would leave both distinct containers and accounting paths intact. Keep the containers separate and retain the shared add owner. Aggregate promotion, immutable input, snapshot-dominates-latest and memory-budget rejection controls passed in the cypher package. |

The remaining CI entries verified calls to existing owners and extractions; the
parent confirmed that no alternate native commit, publication, lock admission,
expression parser or repair-batch implementation was introduced.

## Requested Radeon review

After the focused/package gate and cleanup, the maintainer requested an independent
Radeon Qwen review of #2502, followed by a file-by-file review of release PR #2222.
The live endpoint identifies itself as `qwen4-35b-a3b`. The configured worker broker
still advertises an older disabled profile and rejected dispatch. An explicitly
scoped read-only queue uses the verified live endpoint, records pinned head/base
SHAs and posts through gh. It offers committed-source reads/search and networkless
bounded existing-test runs. The review is in progress; model output is not treated
as an independently reproduced defect or as release verification.
