# When two reports come from one sensor

Run from the repository root.

```sh
go test -v -count=1 ./experiments/evidence/support
```

A dispatch policy needs two original reports. A sensor alert, a ticket copied from it and a forwarded ticket all carry the same origin. The example counts them once. A second sensor can satisfy the rule. A dispute blocks dispatch even if its source is unknown.

Pass the active reports for **one authorized claim** to `Summarize`. The caller supplies the report IDs and trusted origin labels. Inspect the supporting, disputing and unresolved IDs alongside the decision. Exact retries have no additional weight. A conflicting retry returns an error. A missing origin never supplies support. With insufficient support, missing lineage sends the decision to review. Without unknowns or objections, insufficient support simply leaves it ineligible.

This addresses the [source independence question in issue 100](https://github.com/orneryd/NornicDB/issues/100#issuecomment-4296916032). Session counts are useful for measuring reuse. Two different origin labels can still refer to the same underlying report. This exercise cannot detect a bad label, infer source independence, authorize an operation or verify truth.

This is an opt-in reference calculation. It leaves the inference evidence buffer and built-in policy thresholds unchanged.
