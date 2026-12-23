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

CI duplicate analysis is pending PR creation. The local duplicate service is not
claimed clean; local execution is omitted per the user's instruction to use CI.
