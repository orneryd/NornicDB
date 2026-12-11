# Compact vector grouping — rejected experiment

- [x] Establish baseline public-pipeline controls across unique, duplicate8, duplicateAll, bounded/pruned and hidden-member populations at 32/4096 indexed vectors.
- [x] Compare compact grouping seeds in the existing owner; no alternate grouping implementation or score arithmetic change.
- [x] Baseline and candidate public contracts passed, including identity/order/scores, detached repeated results and pre-cancellation.
- [x] Both benchmark matrices passed; candidate saved 24.1% bytes on large unique input but grew bytes 22.0% on pruned and 13.9% on small hidden-member input.
- [x] Reject and remove candidate runtime code; retain report, raw samples, harness and reproduction patch as evidence.
- [x] Parent independently reviewed current source and DeepSeek's conditional preservation review; graph retrieval was incomplete.
- [ ] Alternative allocation designs and SIMD remain unqualified; this experiment does not exhaust them.

No full package/race/release or peak-memory qualification was run for the rejected candidate. B/op is allocated bytes, not live memory. Do not treat candidate results as a shipped optimization.
