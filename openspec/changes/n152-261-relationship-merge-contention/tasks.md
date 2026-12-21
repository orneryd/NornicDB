# N152-261 — concurrent relationship MERGE creation

- [x] Reproduce an uncommitted creator returning before its peer commits on release base `1a670275a`.
- [x] Reproduce a sorted eight-client relationship MERGE batch refusal on the base: `DeadlockDetected` in direct Cypher and `Outdated` over Bolt auto-commit.
- [x] Lock the deterministic relationship identity through commit and recheck the directed or undirected pair after a wait in the shared create owner.
- [x] Verify directed waiting, creator rollback, and reversed undirected bindings on in-memory and persistent Badger stores.
- [x] Verify 120 batches of 100 rows across 400 keys with eight direct Cypher clients, without retries; assert every batch and the final count.
- [x] Verify bounded Bolt auto-commit batches without a driver retry on persistent Badger.
- [x] Confirm the same Bolt failure and fix with persistent Badger: base refused a batch with `Outdated`; the candidate completed bounded and 120×100 Bolt batches without retry. Directed, rollback, and reversed undirected controls passed on persistent Badger.
- [x] Update the three older sequential same-identity tests to assert a deterministic wait and successful commit; the first broader focused run timed out because those tests waited for the second statement before committing the first.
- [x] Run the focused Cypher and Bolt tests under `-race` with a 3 GiB Go runtime limit.
- [ ] Run complete affected Cypher and Bolt package checks on the final PR head. Broad short runs were interrupted by cumulative suite memory growth and an unrelated Bolt cluster parity stall; isolated NOR79 passed. Qualify every top-level test in bounded fresh-process chunks, then rerun combined release verification after merge.
- [ ] Review the PR duplicate-check result and document any candidate's disposition.
- [ ] Rebase on the latest release head, rerun affected checks, and mark PR #2478 ready.
