# N152-325 — Stop compiling canceled row values

- [x] Reproduce and profile the reported 723-parameter addition.
- [x] Check the caller's context at each compiler entry and prevent a
  canceled reduce step from publishing an incomplete append plan.
- [x] Verify successful concatenation, public deadlines and healthy retry.

The scratch fixture `TestL8_H2_013_LongChainsCancellation` from
`origin/scratch/v152-closeout-L8-other-leads` ran via a Go overlay.
On base `6bdcb63ee`, the default parser's six 20 ms deadline executions
ran 1–346 ms past the deadline. The same six overruns were 1–2 ms with
the correction. The uncanceled execution took 201 → 142 ms. Cumulative
CPU attributed to the row value compiler in the combined fixture fell
from 0.80 s to 0.22 s. Other processes were active on the Mac.

The original overlay still fails its ANTLR assertion because it demands
a deadline error even when the operation returns 15–20 ms before the
deadline. No ANTLR behavior changed. The permanent public test checks
the exact value whenever execution completes and requires the caller's
deadline on cancellation. The literal and reduce controls passed.

Run `go test -tags noui,nolocalllm ./pkg/cypher -count=1 -run '^Test(ParameterizedAdditionCancellation|CanceledCompilerDoesNotCacheMissingAppendPlan|PublicExpressionChainStopsOnCancellation|UsePreparationRowProgramDoesNotCacheCanceledCompilation|PublicReduceStopsOnCancellation)$'`.
These five checks passed from the compiled binary. Package verification
is tracked separately.
