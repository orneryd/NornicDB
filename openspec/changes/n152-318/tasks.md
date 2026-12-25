# N152-318 — Reuse WHERE analysis for a pinned relationship

- [x] Reproduce the 2,000-row UNWIND on in-memory Badger with query caching off.
- [x] Split conjuncts once per invocation, reuse predicate placement for the
  same binding names, and look up each row's first eligible relationship pin.
- [x] Reject non-equalities before relationship index eligibility checks.
- [x] Verify both parsers, endpoint pins before and after the relationship
  pin, null IDs, incompatible endpoints, OR, and the unpinned control.

The report fixture is `pkg/cypher/zz_closeout_l2_e38_8_test.go` on
`origin/scratch/v152-closeout-L2-report-entries`. Run it via a Go overlay
on base `6bdcb63ee` and the fix with `GOMAXPROCS=3 GOMEMLIMIT=4GiB`.
Use `go test -p=1 -tags noui,nolocalllm,closeout_l2_e38_8 -overlay=overlay.json -count=1 -run '^TestL2_e38_8' -cpuprofile=seed.cpu -memprofile=seed.mem -v ./pkg/cypher`.
Repeat Repro and Control with `NORNICDB_PARSER=antlr`.

Median milliseconds and decimal MB per statement, default parser, five
runs after warmup on a machine running other checks.

| Predicate | Base ms | After ms | Base MB | After MB |
| --- | ---: | ---: | ---: | ---: |
| Pin alone | 30.7 | 27.8 | 17.7 | 17.4 |
| Two endpoint IDs | 44.9 | 36.2 | 22.0 | 18.5 |
| 31 endpoint IDs | 170.2 | 31.6 | 63.3 | 18.0 |
| 31 property comparisons | 257.0 | 87.7 | 43.7 | 27.3 |

The 31-ID ratio fell from 5.54 to 1.14 on the default parser and 3.87
to 1.17 on ANTLR, both within the fixture's 3.0 limit. The property
comparison control still cost 3.16 and 3.21 times the pin alone. It
evaluates each comparison and has no fixture threshold. In the 200-row
control the pinned query took 3.2 ms versus 891.8 ms unpinned by default,
and 5.3 ms versus 977.7 ms on ANTLR.

The combined CPU profile attributed 0.63 → 0.17 s to the ID seed,
0.58 → 0.06 s to conjunct splitting and 0.57 → 0.08 s to relationship
equality extraction. These cumulative samples overlap. All 36 focused
Cypher checks passed, including visibility, transaction-local writes
and the new `TestPinnedRelationshipConjunctsPerOuterRow` regression.
Package verification is tracked separately.
