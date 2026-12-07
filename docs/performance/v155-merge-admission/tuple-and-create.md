# Tuple keys and create/rollback: expanded phase-four baseline

All40 current cells passed three serial1-second repetitions in210.873s. Source5e121bbcbdcd4ed3a131d628d02284577231f654 on release06ff26bc7e6417839baa604df4c0682ae7f953e5. This includes a fresh repeat of the original16 scalar autocommit cells,16 two-component UNIQUE cells, and8 scalar/tuple create-then-rollback cells. See [all40 medians/ranges and allocations](expanded-matrix.md) and [raw runs](expanded-three-repeats.txt).

| Selected100-key request | Median time | Median allocated bytes |
| --- | ---: | ---: |
| Scalar16-byte hot match |1.027ms|646,795|
| Tuple16-byte hot match |1.785ms|903,811|
| Scalar256-byte contended update |3.921ms|3,247,637|
| Tuple256-byte contended update |6.524ms|4,234,400|
| Scalar256-byte create/rollback |2.496ms|1,437,085|
| Tuple256-byte create/rollback |4.697ms|2,418,191|

These are different workload/constraint shapes, not baseline/candidate optimization gains. A tuple adds tenant:7 and an index on(tenant,key); its string component remains16/256bytes. The1,000 seeded nodes are identical within each configuration. Existing result-cache-off public executor/engine owners and session isolation are reused through one shared benchmark implementation. Timing includes result-key checks; final population/counter validation remains outside timing. Four-session time is aggregate elapsed/request, not individual request latency.

Create cells use one session and include BEGIN, MERGE and ROLLBACK. Every request must report exactly1/100 newly created nodes, return all exact requested keys, and restore the original seed population. The same missing keys are reused deliberately: stale index entries or failed rollback would turn a later create into a match and fail the assertion. Create/rollback is not durable-commit latency. The original scalar entry point retains its original query shape; the shared helper does not introduce tuple properties into it.

## Verification

- New24 controls at40operations/cell:pass7.647s.
- Integrated40 controls at40operations/cell:pass8.768s.
- All8 create/rollback cells under race at40operations/cell:pass16.867s.
- All4 tuple contended-update cells under race at40operations/cell:pass15.554s.
- All40 repeated non-race cells:pass210.873s,120 measured rows.

The first race selector executed only the8 create cells; the4 tuple-update cells were then run separately and their count was checked. No skipped cell is counted as a pass. Existing scalar update race evidence is retained in the earlier report. No full package, portal or release verification is claimed. Mac background FSEvents activity remained, so timings are exploratory rather than quiet-host orP99 acceptance. No runtime optimization was accepted. The [copy-owner investigation](copy-owner-review.md) found no demonstrated ownership-safe copy removal and records worker limits and parent consumer checks.

Commands (all serial):
```
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155Merge(Fixed|Tuple|CreateRollback)Matrix$' -benchmem -benchtime=40x -count=1 -timeout=15m
go test -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155Merge(Fixed|Tuple|CreateRollback)Matrix$' -benchmem -benchtime=1s -count=3 -timeout=30m
go test -race -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155MergeCreateRollbackMatrix$' -benchtime=40x -count=1 -timeout=20m
go test -race -tags noui,nolocalllm ./pkg/cypher -run '^$' -bench '^BenchmarkV155MergeTupleMatrix$/arity2/bytes(16|256)/batch(1|100)/contended_update$' -benchtime=40x -count=1 -timeout=15m
```
The create-only command above is the clean reproducer; its saved run used the wider ineffective tuple alternative described above. Local duplicate checking omitted as requested; no clean CI/graph verdict claimed. Persistent-engine IO, transport overhead, trueZipf skew and production commit-memory qualification remain separate. Next planned stage: sparse/dense count/full-path/LIMIT/top-k/indexed-endpoint workloads.
