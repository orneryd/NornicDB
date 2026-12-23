# Transaction blocker qualification

Report: `NornicDB-release-v1.5.6-436ce7c84-three-issues.md`, 23 December 2026.
Release base: `436ce7c84d9a81512dccbfa30a2ffe1424a89f9e`. Qualified runtime source: `4bde8c6c3`.

**All three reported blockers pass their regression checks. The five affected
packages, both harness censuses, localization and focused race suites pass.
This is focused/package qualification; combined release verification is the
integration gate after merge.**

## Report outcomes

| Report case | Fail-first evidence | Integrated correction and outcome |
| --- | --- | --- |
| N152-425: keyed repair beside unrelated churn | On the release source, 300 reads after 40k Other updates took 59.7–67.0 seconds and allocated 38.4–38.8 GiB cumulatively; MATCH SET took 66.8–77.5 seconds. | The shared projected repair owner chooses the smaller complete pinned label population with a measured cost margin, within the original 16 MiB cache budget. Final read median is 537 ms; MATCH SET is 592 ms. All 300 keys survive in every sample. |
| N152-425: BEGIN overlaps publication | Negative reservation proofs repeated; interleaved family consumers could discard the broader cached scope. | Negative proofs include exact generations, physical cut, required reservations and visibility. Late lower-timestamp scopes invalidate them. A complete family superset remains reusable. Pinned relabel predecessors remain visible. Controls pass under race. |
| N152-1062: implicit no-op increment | All 48 Bolt/HTTP node/relationship × six alias × durable/write-behind schedules acknowledged a missing increment on the base. | Recorded sources trigger the existing native commit validator even without a physical update. All 48 public cases and 12 Cypher forms pass. Eight-client acknowledgement accounting matches stored increments. Fresh source-only validation creates no entity publication. |
| N152-1062: stale holder DELETE | The exact report removed a node whose holder count had become 2. The equivalent inline-property condition also failed before its correction. | Retained-lock admission and predicate dependencies reject the unsafe delete retryably, before or during the lock wait. The node remains with holders=2. Row-bound scalar/function/pattern guards and peer-created target controls pass. |
| N152-1039: seven missing mutation forms | All seven exact CREATE/self-loop CREATE/self-loop MERGE/FOREACH/WHERE SET/WHERE DELETE forms silently committed on the base. | Immutable expression and controlling-predicate lineage reaches the same native validation/publication owner. All seven pass, with shadowing, projection, aggregate, UNWIND, rollback and concurrent-source controls. |

## Integration review

Independent checks caught and corrected a shadowed-binding prototype bug, a
pinned relabel omission, a peer-created WHERE DELETE regression, and an
incorrect snapshot dependency on identity-only relationship topology. They also
preserve the original changed-ID API, the transaction's own pending indexed
matches, and probe bounds after an incomplete historical scope.

Empty/nested-empty FOREACH bodies remain no-ops; a non-empty controlling list
retains its source dependency. DELETE uses the canonical lock/guard owners.
Topology-only EXISTS/COUNT keeps the existing current-relationship/adjacency
contract. Existing native deferred-deletion metadata semantics are preserved,
and public indexed reads do not revive deleted/relabelled matches.

See [review dispositions](review.md). Pattern syntax, source-reference scanning,
index batch repair, candidate admission and native commit authority each retain
one shared owner. No storage/WAL format, migration, encryption or database
default changes were made.

## Fresh verification

The final five-package run exited 0:

```sh
GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -p 2 -tags noui,nolocalllm \
  ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server ./pkg/nornicdb \
  -count=1 -timeout=40m -json
```

| Package | Result | Runtime | Pass records | Skip records |
| --- | --- | ---: | ---: | ---: |
| storage | Pass | 937.878 s | 11875 | 11 |
| cypher | Pass | 1114.724 s | 188684 | 55 |
| bolt | Pass | 568.929 s | 26673 | 94 |
| server | Pass | 1210.191 s | 15934 | 10 |
| nornicdb | Pass | 515.060 s | 2606 | 8 |

Records include parent tests and subtests. [Actual skip groups and reasons](skips.md)
are retained separately. The `noui,nolocalllm` tags exclude UI/native-inference
build paths; those paths and the full release verifier are not claimed here.

Additional commands exited 0:

- `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -p 1 -tags noui,nolocalllm ./testing/storagecensus ./testing/capturecensus -count=1 -timeout=35m -json` — 275 storage-census and 59 capture-census pass records; no skips. Generated inventory is current; negative ownership/bypass fixtures still reject invalid consumers.
- `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -race -p 1 -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server -run '^Test(IndexScope|KeyedReadChurn|TransactionNodeIndex|TransactionNodeEquality|CurrentNodeChanges|IndexRepair|ReconcileSnapshot|MutationSourcesRequireCommitValidation|Report|DeleteInlineAdmission|EmptyForeach|PredicateRefresh|MutationSource|MutationPredicate|StaleMutationSource|ImplicitNoop|ImplicitAliasedCounter|N1521062|N152586PeerCreatedTargetMergeAndDelete|BoltRelationshipAbsenceGuardReproductions|MutationGuardResolvesAnEndpoint|TransactionIndexedOwnWrites)' -count=1 -timeout=20m`.
- `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -race -p 1 -tags noui,nolocalllm ./pkg/storage ./pkg/cypher -run '^Test(DeleteAdmissionChangedDuringLockWaitRetriesSafely|DeleteAdmissionResolvesRowScalarsAndFunctions|ReconcileSnapshotLabelReadDoesNotReviveRetiredPendingMatches|TransactionIndexedOwnWritesAtSmallLabelScope|EmptyForeach|Report|PredicateRefresh|MutationPredicateSourcesRespectTopologyOwner)' -count=1 -timeout=10m` — final review controls pass in both packages.
- `GOMEMLIMIT=4GiB GOMAXPROCS=3 go test -p 1 -tags noui,nolocalllm ./pkg/localization -count=1 -timeout=5m`.
- `make verify-list BASE=origin/release/v1.5.6` and `git diff --check`.

The final PR adds review tests, generated census inventory, corrected census
fixture method names and documentation to the qualified runtime commit. Its
production `pkg/` source remains byte-identical to `4bde8c6c3`; the added review
controls passed separately under race. The full census run included the
corrected fixture names. This source continuity is required when reusing the
package evidence; a later production edit requires renewed affected checks.

The earlier `c91d4ddf7` package run failed peer-created WHERE DELETE and the Bolt
unowned relationship-guard wait control. Both were corrected and pass in the
fresh final run. Its census failed stale inventory/ownership declarations; those
are corrected. The old capture-census portion was superseded, not passed: a
sampling profile showed GC dominating under its 2 GiB soft limit. The fresh
4 GiB run completed both censuses. An additional draft test incorrectly assumed
native RejectConnected metadata disappeared immediately; the established native
contract and its public read consumers were checked instead. These failures and
interruptions are not counted as successful qualification.

## Serial performance comparison

Apple M2 Max, darwin/arm64, Go 1.27.4, default 12 logical CPUs. GOMEMLIMIT and
GOMAXPROCS were unset for both benchmark arms. All benchmark commands ran one
at a time after the package/census/race processes exited. Each report-matrix
sample owns a fresh in-memory Badger store and native transaction.

Dataset: 10,000 keyed Thing nodes, 40,000 Other nodes, 8,000 post-BEGIN Load
creations, and 0/2k/10k/40k peer Other updates in 2k statements. The timed
statement addresses 300 keys and verifies their result count. Allocation is
**cumulative bytes per statement**, not peak RSS or retained heap.

Two independent samples per matrix cell; median values follow:

| Other updates | Statement | Base → final latency (ms) | Change | Base → final allocation (MiB) |
| ---: | --- | ---: | ---: | ---: |
| 0 | read | 309.18 → 276.74 | -10.5% | 260.84 → 223.60 |
| 0 | match_set | 351.14 → 313.62 | -10.7% | 266.00 → 229.73 |
| 0 | merge_set | 17.78 → 16.65 | -6.4% | 71.42 → 70.33 |
| 2000 | read | 433.32 → 401.05 | -7.4% | 221.13 → 176.29 |
| 2000 | match_set | 495.26 → 442.90 | -10.6% | 228.12 → 183.58 |
| 2000 | merge_set | 18.58 → 19.57 | +5.4% | 9.52 → 9.98 |
| 10000 | read | 882.33 → 802.62 | -9.0% | 433.03 → 350.35 |
| 10000 | match_set | 958.94 → 881.55 | -8.1% | 439.12 → 357.05 |
| 10000 | merge_set | 19.67 → 21.12 | +7.3% | 10.96 → 11.28 |
| 40000 | read | 63364.59 → 537.14 | -99.2% | 39547.89 → 91.22 |
| 40000 | match_set | 72120.01 → 592.41 | -99.2% | 38693.09 → 98.36 |
| 40000 | merge_set | 24.70 → 20.80 | -15.8% | 11.77 → 10.72 |

Reproduction command on both revisions (the benchmark harness is also applied to
the base checkout):

```sh
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' \
  -bench '^BenchmarkReportedKeyedTransactionBesidePeerChurn$' \
  -benchtime=1x -count=2 -timeout=20m
```

A separate final 40k-read CPU-profile run passed at 568 ms / 91.87 MiB.
The profiled repair stack accounted for 0.06 s of sampled CPU; the baseline
profiles confirmed the repeated repair/read/allocation path. Profile timings are
separate from the unprofiled matrix above.

### Existing-operation controls and added validation cost

Initial controls used 100 iterations × four samples, base then final. A reverse
order repeat used 500 iterations × six samples, final then base. Timing ranges
overlap for the small controls; read-only allocations remain unchanged. Repeated
medians follow:

| Control | Base → final time (µs) | Time change | Base → final bytes/op |
| --- | ---: | ---: | ---: |
| create_set | 88.74 → 90.80 | +2.3% | 30648 → 30665 |
| create_ref | 75.92 → 79.12 | +4.2% | 30916 → 30981 |
| create_async | 133.58 → 137.98 | +3.3% | 33095 → 33163 |
| create_async_rel | 176.67 → 183.51 | +3.9% | 54618 → 54684 |
| create_async_multi | 175.59 → 177.24 | +0.9% | 53092 → 53161 |
| match_set_multi | 80.91 → 80.00 | -1.1% | 47262 → 47310 |
| match_set_map | 87.31 → 84.53 | -3.2% | 48240 → 48256 |
| merge_set | 78.11 → 78.88 | +1.0% | 34889 → 34905 |
| match_create_set | 93.17 → 97.43 | +4.6% | 37048 → 38940 |
| ReadOnlyGroups | 3689.12 → 3632.37 | -1.5% | 6368812 → 6368808 |

The previously unguarded MATCH→CREATE→SET case now validates the stored source
used by CREATE. It adds 4.3 µs (4.6%) and 1,892 bytes (5.1%) in the repeat.
The allocation profile attributes about 12 MiB over 10,000 calls to native source
validation and 10 MiB to source recording. CPU sampling did not resolve those
small helper stacks; no helper-level CPU percentage is inferred from that absence.
This cost accompanies the corrected behavior and is reported, not waived or
hidden as a performance gain.

Large fresh-create/source-lineage controls (one iteration × four samples) show
linear allocation and small bounded differences:

| Nodes | Base → final time (ms) | Base → final allocation (MiB) |
| ---: | ---: | ---: |
| 4096 | 84.92 → 87.51 | 73.04 → 73.44 |
| 16384 | 370.86 → 375.47 | 292.48 → 294.04 |

Ordinary controls are reproducible with `-bench '^Benchmark(SetCreateRoutes|DeleteStatements|MutationSourceReadOnlyGroups)$' -benchtime=100x -count=4`; the repeat omits DeleteStatements and uses 500x/count=6. Fresh-create controls use `-bench '^BenchmarkMutationSourceFreshCreateLineage/(4096|16384)$' -benchtime=1x -count=4`. All use the same tags and `-run '^$'`.

## Delegation and remaining integration gates

DeepSeek supplied bounded index, transport, census and API-contract proposals,
and two read-only reviews. The parent independently reproduced the failures,
reviewed the actual diffs, corrected integration issues and owns acceptance.
Worker elapsed times: index proposal 2,506 s; transport regressions 643 s;
initial review 454 s; census ownership 393 s; API-contract correction 1,099 s;
final review 298 s. An earlier source proposal was superseded after 1,307 s;
its checks are not treated as integrated qualification. Graph retrieval was
incomplete/stale, so current source and actual tests determine acceptance.

Connected Plane identifier retrieval returned 404; active project listing and
search did not resolve the three report IDs. The supplied report remains the
acceptance source. This does not imply that the Plane service is down, and no
duplicate tickets were created.

Full `make verify ALL=1 BASE=<immutable-base>`, the complete allocation ratchet,
UI/native-inference, conformance, differential and documentation-portal checks
are reserved for combined release verification. Release CI passing on
`436ce7c84` predates these changes and does not qualify them. CI duplicate review
and task-workspace cleanup are recorded when the PR is opened.


## Completion cleanup and independent review checkpoint

PR #2502 is open against release/v1.5.6. The duplicate job for f74221942 passed
and its four advisory candidates were dispositioned from actual source and
consumers in review.md; the local duplicate check was omitted as requested.

Cleanup removed nine completed task worktrees, six integrated local helper
branches, two profiling binaries, one superseded Go temporary build directory,
and task-created ignored test WAL data. The shared Go build cache fell from
59,273,179,136 bytes to 446,464 bytes after verifying there were no active Go
consumers. Available Data-volume space rose from 165 to 222 GiB. No archives were
retained. The active PR checkout/head branch, primary unrelated work, qualification
logs, benchmarks and profiles remain. No task-created Docker resources existed.

The user subsequently requested Radeon Qwen review. That independent review is
running against pinned f74221942; its later release-wide pass will pin the current
release head when it starts. Its source reads and optional networkless existing-test
executions are not a full release gate, and any newly reported issue requires
independent disposition. No runtime source changed in this metadata checkpoint.
