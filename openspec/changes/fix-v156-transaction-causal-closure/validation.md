# Transaction correction qualification

Tested head: `247f4a6f788eace21e83dd7d81a0325992eaea70`. Immutable base: `193dbbac8d83adaa9c673f05a11441dbce71d4d6` (`release/v1.5.6`). All eight checks completed successfully on that frozen head, without cached test results. Subsequent qualification-document updates leave runtime source and verification inputs unchanged.

N152-425 and N152-1039 are corrected; N152-1062 remains a regression contract. This is the maintainer-requested focused/package PR gate, not full release verification.

## Completed checks

`GOMEMLIMIT=4GiB GOMAXPROCS=3`; Go 1.27.4, Apple M2 Max / 32 GiB, darwin/arm64. Package processes ran concurrently. Performance comparisons were separate and serial.

| Check | Result | Wall seconds | Passing test events including subtests |
| --- | --- | ---: | ---: |
| nornicdb | PASS | 649.932 | 2606 |
| bolt | PASS | 787.111 | 26678 |
| race | PASS | 288.771 | 529 |
| vet | PASS | 13.896 | 0 |
| storage | PASS | 1025.824 | 11934 |
| cypher | PASS | 1142.220 | 188887 |
| server | PASS | 1384.769 | 15934 |
| censuses | PASS | 769.012 | 487 |

Exact executed commands:

```sh
go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/nornicdb -count=1 -timeout 45m
go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/bolt -count=1 -timeout 45m
go test -json -race -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server -run 'BoltLockedNode|BoltRelationshipMergeBetweenLockedNodes|BoltRelationshipMergeBatches|CreateHelpers_ParsersAndValidators|PatternEnvelope|StatementMutationSources|MutationSource|StaleMutation|MissingMutationSource|NativeReadOrigin|N1521062|IndexRepair|KeyedReadChurn|CurrentNodeChanges|LockedNodeReads|LockedNodeBetween|N152586PeerCreatedTargetWhereWriteMatchesInlineWrite|NOR213WritersOfOneEntityWaitOnEveryWriteForm|DeleteAdmissionResolvesRowScalarsAndFunctions|TestBoltLockedNodeCountsMatchTheStoredGraphAcrossPeerRelabels|TestBoltRelabelAndRelationshipCountsMatchTheStoredGraphInEitherCommitOrder|TestBoltRelationshipAbsenceGuardReproductions|TestRelationshipMergeRechecksAfterWaitingForEndpointWriter' -count=1 -timeout 30m
go vet -p 1 -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server ./pkg/nornicdb
go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/storage -count=1 -timeout 45m
go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/cypher -count=1 -timeout 45m
go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./pkg/server -count=1 -timeout 45m
go test -json -p 1 -parallel 4 -tags noui,nolocalllm ./testing/storagecensus ./testing/capturecensus ./internal/cyphertext -count=1 -timeout 45m
```

## Acceptance boundaries

| Contract | Evidence | Result |
| --- | --- | --- |
| Large-label seeks avoid repeated whole-population repair | Public 200k-label/40k-peer-change benchmark, independent 300-counter readback, bounded work and live churn | PASS |
| Relevant changes invalidate reuse | Relabel/delete, namespace retirement, late lower timestamps, BEGIN overlap, pending filtering and cancellation | PASS |
| Repair memory is bounded without losing candidates | Shared 16 MiB budget, wide-property overflow, complete repair on lost proof, NaN controls | PASS |
| All 13 newly reported stale forms reject and roll back | Fail-first public patterns/labels, UNWIND, EXISTS/COUNT/CALL, paths, aliases, rollback and retry | PASS |
| Later locks do not certify frozen values | MERGE branch/action ordering, scalar/control retention, current-only versus own-write authority, unchanged real Bolt assertion and focused races | PASS |
| Snapshot reads, unused values and N152-1062 remain correct | Complete storage/Cypher/Bolt/HTTP/nornicdb packages and concurrent-counter/DELETE admission controls | PASS |
| Shared parser validation and ownership remain enforced | Original malformed-envelope assertion, public CREATE/MERGE no-writes, strict storage/capture/lexical suites | PASS |

Independent integrated source review, canonical reuse decisions, original failures, delegation outcomes and serial performance evidence are in [evidence.md](evidence.md). The largest measured small-write cost is +6.610 microseconds (+8.54%) and +4,680 B for required actual-value validation. It is disclosed correctness overhead. Large-workload cumulative allocations are not RSS or a production guarantee.

## Practical limits and unexecuted checks

The bounded key delta declines acceleration when publication completeness or retention is unavailable and uses the existing complete repair owner. It does not promise constant-time seeks beyond retained proof. No disk/WAL format, dependency pin, configuration default or prior WAL/vector/BM25/Badger tuning changes are included.

UI/native inference are excluded by `noui,nolocalllm`. Full combined release verification, conformance/differential, documentation portal and complete allocation-ratchet gates were not run, per the focused/package gate. They follow integration. `make test` was not separately run. Local duplicate execution is omitted as requested; actual CI findings are tracked on PR #2506. A queued advisory establishes no duplicate verdict. Administrator-gated CI is not counted as passed.

The actual Plane items were retrieved from Intake and their full descriptions cross-checked. No duplicate issues were created. Intake acceptance writes return 404; no workflow transition is claimed. Item links are on PR #2506.
