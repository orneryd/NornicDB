# Which recommendations must pause?

Run from the repository root.

```sh
go test -v -count=1 ./experiments/evidence/impact
```

A dispatch requires both a notification and an approved visit. Both depend on the same alarm. Discovering that two reports of the alarm were copies can drop its support below the required count. The example traces the blocked recommendations back to the original claim. An unrelated payroll task stays available. Restoring the support allows dispatch again.

Provide `Evaluate` with a complete, authorized snapshot of claim eligibility and the required IDs for each recommendation. Every prerequisite must be satisfied. The result has one entry per recommendation. An empty list means no blockers. The example rejects missing inputs, cycles, empty dependency lists and ambiguous identifiers. Treat any error as a failed evaluation and discard the result.

[The Correlated Promotion Benchmark, Appendix S](https://arxiv.org/pdf/2609.30813#page=34) identifies correction after admission as an untested step. This reference implementation recalculates on demand. It cannot revoke an action already taken, refresh external caches or supply a transaction boundary. The experiment changes no runtime behavior.
