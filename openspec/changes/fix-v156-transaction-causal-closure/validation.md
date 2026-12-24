# Transaction correction qualification

Base: `193dbbac8d83adaa9c673f05a11441dbce71d4d6` (`release/v1.5.6`).

The report identifies N152-425 and N152-1039 as unresolved and N152-1062 as
fixed. This correction addresses the two unresolved causal owners while
retaining the existing lost-update and deletion-admission regressions.

## Acceptance boundaries

| Contract | Proof | Status |
| --- | --- | --- |
| Large-label seeks avoid repeated full changed-node scans | Public 200k-label/40k-peer-change benchmark; deterministic bounded-work and live-churn tests | Measurements passed; final package checks pending |
| Relevant changes invalidate reused deltas | Same-label writes, relabel/delete, BEGIN overlap, namespace and late lower-timestamp tests | Focused checks passed; final complete package checks pending |
| Repair memory is bounded without dropping candidates | 16 MiB shared delta/image budget, wide-property overflow and namespace retirement controls | Focused checks passed; final package checks pending |
| All 13 newly reported stale admission/value forms reject and roll back | Fail-first public Execute regressions for patterns, labels, UNWIND, EXISTS/COUNT/CALL and paths | Focused checks passed; final package checks pending |
| Shared factories retain actual consumed dependencies | Alias/path/list selection, CASE construction decisions, aggregate and scalar control sources | Focused checks passed; final complete package checks pending |
| Unused values and read-only SI retain their contract | Unconsumed member, discarded CALL result and read-only pinned controls | Focused checks passed; final package checks pending |
| Existing N152-1062 behavior remains correct | Existing native and real Bolt/HTTP concurrent-counter and DELETE admission checks | Focused race checks passed; complete package checks pending |
| Ordered storage and capture ownership remain enforced | Current generated census, exact field owners/readers, negative enforcement fixtures | Generator and ordered-write check passed; full strict suites pending |

## Commands

Final affected packages (each uncached, asynchronous runner with sufficient Go
timeouts; `GOMEMLIMIT=4GiB GOMAXPROCS=3`):

```sh
go test -p 1 -parallel 4 -v -tags noui,nolocalllm ./pkg/storage -count=1 -timeout=45m
go test -p 1 -parallel 4 -v -tags noui,nolocalllm ./pkg/cypher -count=1 -timeout=45m
go test -p 1 -parallel 4 -v -tags noui,nolocalllm ./pkg/bolt ./pkg/server ./pkg/nornicdb -count=1 -timeout=45m
go test -p 1 -parallel 4 -race -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server -run 'MutationSource|StaleMutation|MissingMutationSource|N1521062|IndexRepair|KeyedReadChurn|CurrentNodeChanges' -count=1 -v -timeout=30m
go test -p 1 -parallel 4 -tags noui,nolocalllm ./testing/storagecensus ./testing/capturecensus ./internal/cyphertext -count=1 -v -timeout=45m
go vet -p 1 -tags noui,nolocalllm ./pkg/storage ./pkg/cypher ./pkg/bolt ./pkg/server ./pkg/nornicdb
```

`go vet` passed. All four focused race packages passed: storage (12.609s), Cypher (12.027s), Bolt (2.912s), HTTP/server (12.381s). Storage census regeneration and `TestStoredEntityWritesAreOrdered`
passed (37.116s). Full strict checks are still running and are not counted as
passes by these narrower results. See evidence.md for original failures,
independent correction review, delegated jobs and serial performance results.

## Practical limits and skips

The key delta is a bounded acceleration, not an unbounded historical index.
If its byte budget is exceeded or publication completeness is forgotten, it
declines the shortcut and uses the existing complete repair owner. This preserves
all candidates and errors but does not promise constant-time seeks after loss
of the proof. Unrelated ordinary writes no longer cause body-cache coarsening
to invalidate an otherwise retained semantic label proof.

These package checks use `noui,nolocalllm`; UI and native inference are not
qualified. Full combined release verification, conformance/differential suites,
docs portal and complete allocation-ratchet gates follow integration, per the
maintainer's requested PR gate. Local duplicate execution is omitted as requested;
actual CI findings must be reviewed when posted. No disk/WAL format, configuration
default or dependency pin changes are included.

Plane connectivity works, but connected N152 project listing (all 340 items in
four pages) and identifier/search endpoints did not resolve these report IDs.
The archive endpoint returns 404. No duplicate issues have been created and no
tracker status update is claimed. References use the maintainer's report IDs.
