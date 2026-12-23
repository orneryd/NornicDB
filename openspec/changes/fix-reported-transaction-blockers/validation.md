# Transaction report qualification

Report: `NornicDB-release-v1.5.6-436ce7c84-three-issues.md`, 23 December 2026.
Base: `436ce7c84d9a81512dccbfa30a2ffe1424a89f9e`.

**In progress: focused checks pass; affected packages, final performance and
race qualification remain pending. This is not release certification.**

## Proven defects and corrections

| Report case | Fail-first evidence | Correction and focused outcome |
| --- | --- | --- |
| N152-425: unrelated peer churn | The public 10k Thing / 40k Other / 8k Load workload took 59.7–67.0 seconds for 300 reads, and 66.8–77.5 seconds for MATCH SET, after 40k Other updates. Reads allocated 38.4–38.8 GiB cumulatively. | Compare the complete pinned label population against the changed population with a cost margin; reuse complete membership within the existing 16 MiB projected repair budget. Batch both repair routes in their shared owner. |
| N152-425: BEGIN overlaps publication | Negative reservation proofs were repeated. | Cache negative proofs with exact scope generations, reserved sequences and visibility rules; preserve the broader family cache between node-only consumers. Late lower-timestamp scope issuance invalidates the proof. Focused tests pass. |
| N152-1062: no-op implicit increment | Deterministic node alias race returned nil instead of ErrConflict. Independent Bolt and HTTP reproductions failed all 48 node/relationship × alias × durable/write-behind combinations by returning success with counter 1. | Include recorded sources in the existing native RequiresCommitValidation decision. All 12 Cypher forms, 48 transport cases and the eight-client acknowledgement check pass. Current no-op validation invents no entity publication. |
| N152-1062: stale holder DELETE | Exact report query silently removed the now-used node. | Record predicates that admit mutation rows; the stale source rejects the deletion and preserves holders=2. Focused regression passes. |
| N152-1039: seven missing forms | All seven exact CREATE/self-loop CREATE/self-loop MERGE/FOREACH/WHERE SET/WHERE DELETE forms silently committed on the release source. | Extend the canonical lineage and native conflict owner to pattern values and controlling predicates, including aliases, projections, aggregation and nested mutation clauses. All seven now pass. |

Independent integration checks found and corrected two prototype defects:

- Rebinding a target to the predicate source's old variable name discarded its
  dependency. Predicate provenance now identifies the original criterion;
  only the canonical retained write guard can prove it current. Shadowed
  bindings and UNWIND rebinding regressions pass, as do existing valid guarded
  and lock-wait counter controls.
- A physical label posting could omit the logically visible predecessor of a
  BEGIN-overlapping relabel. The cheaper label population now includes those
  historical identities through the canonical projected MVCC reader. The
  relabel regression and publication/late-scope controls pass.

## Shared ownership and bounded retention

Pattern source syntax reuses the existing compiled pattern cache. Constant
literal maps do not create a second cache retaining payload-bearing query text.
Predicate aggregate builders use the existing row-owned metadata lifetime;
read-only aggregate groups gain no extra field. Mutation tracking and native
owner-specific deduplication share one context layer. Independent native owners
cannot inherit another transaction's deduplication verdict.

No storage format, WAL format, migration or encryption default changes.

## Verification ledger

Passed integrated focused command:

`go test -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server -run '^Test(IndexScope|KeyedReadChurn|TransactionNodeIndex|TransactionNodeEquality|CurrentNodeChangesSinceSnapshot|MutationSourcesRequireCommitValidation|Report|PredicateRefresh|MutationSource|StaleMutationSource|ImplicitNoop|ImplicitAliasedCounter|N1521062|GuardedRevision)' -count=1 -timeout=15m`

Final affected package run is in progress with bounded parallelism:

`GOMEMLIMIT=2GiB GOMAXPROCS=4 go test -p 2 -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server ./pkg/nornicdb -count=1 -timeout=30m -json`

Pending: final focused race checks, harness censuses, final benchmark controls,
reviewer acceptance, duplicate dispositions and cleanup. Full combined release
verification is reserved for integration and is not claimed here.

## Delegation and evidence limits

DeepSeek supplied isolated index and mutation-source proposals and independent
Bolt/HTTP regressions. The parent independently reproduced all report cases,
corrected the two integration defects above, consolidated ownership and owns
acceptance. A worker's pre-integration broad test run was superseded and is not
counted as qualification of the integrated source.

Plane identifier retrievals returned 404 and a search for 1062 returned no
items; the uploaded report remains the source of scope. This is not evidence
that Plane itself is unavailable. Worker Graph RAG was incomplete because its
code baseline was ef4097d0f rather than 436ce7c84. Current source and actual
tests determine acceptance. Release CI passed on 436ce7c84, which predates
these corrections and therefore does not qualify them.
