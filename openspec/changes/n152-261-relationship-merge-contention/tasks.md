# N152-261 — concurrent relationship MERGE creation

- [x] Reproduce an uncommitted creator returning before its peer commits on release base `1a670275a`.
- [x] Reproduce a sorted eight-client relationship MERGE batch refusal on the base: `DeadlockDetected` in direct Cypher and `Outdated` over Bolt auto-commit.
- [x] Lock the deterministic relationship identity through commit and recheck the directed or undirected pair after a wait in the shared create owner.
- [x] Verify directed waiting, creator rollback, and reversed undirected bindings on in-memory and persistent Badger stores.
- [x] Verify 120 batches of 100 rows across 400 keys with eight direct Cypher clients, without retries; assert every batch and the final count.
- [x] Verify bounded Bolt auto-commit batches without a driver retry on persistent Badger.
- [x] Confirm the same Bolt failure and fix with persistent Badger: base refused a batch with `Outdated`; the candidate completed bounded and 120×100 Bolt batches without retry. Directed, rollback, and reversed undirected controls passed on persistent Badger.
- [x] Update the three older sequential same-identity tests to assert a deterministic wait and successful commit; the first broader focused run timed out because those tests waited for the second statement before committing the first.
- [x] Update the older Bolt managed-transaction test to assert a lock wait, the same returned relationship identity, one stored edge, and no driver retry. Its old both-staged barrier failed after the fix; the corrected focused and race runs passed.
- [x] Run the focused Cypher and Bolt tests under `-race` with a 3 GiB Go runtime limit.
- [x] Run every build-selected top-level test in bounded fresh-process groups: Cypher 7,255 selected, 7,211 passed, 44 skips; Bolt 643 selected, 634 passed, 9 skips. Zero failed or missing. Two `integration`-tagged Cypher tests were excluded by `noui,nolocalllm`. Broad single-process short runs were interrupted by cumulative suite memory growth and a Bolt cluster parity stall; the isolated NOR79 and fresh-process cluster parity tests passed. Combined single-process release verification remains a post-merge gate.
- [x] Review CI duplicate detection on `d2deffe4b`: no findings. The owner/call pairs are current-source calls to selection, match, and merge routing, not copied implementations; the local checker was not run.
- [ ] Confirm the latest release head, post the exact verification result, and mark PR #2478 ready.
