# N152-321 — Bound cancellation during WHERE validation

- [x] Reproduce the reported 722-comparison query under a 20 ms deadline.
- [x] Mask nested subqueries once and observe cancellation at logical operands.
- [x] Verify both parsers, the literal and reduce controls, a healthy retry,
  and a reference outside the masked subquery.

On base `6bdcb63ee` the default parser's worst overrun was 151 ms in
six executions, exceeding the 100 ms budget. After this change the six
overruns were 0–4 ms. ANTLR used the same validation and saw 1–2 ms
overruns. Uncanceled execution took 466 → 299 ms on the default parser
and 414 → 276 ms on ANTLR. The machine was also running other checks.

The shared fixture is `TestL8_H2_013_LongChainsCancellation` from
`origin/scratch/v152-closeout-L8-other-leads`, run with the literal
control via Go overlay. CPU profiles of the combined fixture attributed
0.98 s to subquery masking before the change. It dropped below the
displayed samples afterward. This fixture also tests the independent
N152-325 parameter compiler case. That separate assertion still failed
on this branch.

Reproduce the permanent checks with
`go test -tags noui,nolocalllm ./pkg/cypher -count=1 -run '^Test(WhereOperandCancellation|MaskedWhereOperandsHonorCancellation|PublicExpressionChainStopsOnCancellation|PublicReduceStopsOnCancellation)$'`.
These checks passed from the compiled test binary. Package verification
is tracked separately.
