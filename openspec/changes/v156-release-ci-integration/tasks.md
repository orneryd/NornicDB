# v1.5.6 release CI integration repair

- [x] Reconcile run 51063860561 with release head c5a835ed6 and classify the five failing job groups.
- [x] Reconcile completed failures of release verification run 51150667916 on merged head e6fa86e5c. The new util-small failure is the URL sink inventory after the server startup split; remaining shards were still running at the local check cut.
- [x] Preserve the vector-build gate: update the warmup public test to expect refusal during rebuild and visibility after completion.
- [x] Route the two new Badger test constructors through the fixture lifetime owner.
- [x] Reconcile the generated typed fixture allocation paths after the same server startup split; preserve the actual constructor call edges.
- [x] Reconcile the U-1636 process-lifetime cross-unit owner after the same startup split; preserve the existing ruling and owner count.
- [x] Review e6fa86e5c coverage/util-small's URL-sink inventory after `runServe` was split. Move the eighteen unchanged egress expressions and two audit-logger non-egress expressions to `runServeWithMemoryResolver`; classify both new cgroup-error expressions by source and fail-closed startup test.
- [x] Classify the three bounded WAL proof fields individually and test that lookalike fields stay unclassified.
- [x] Review the rollback closure on both exact c5a835ed6 and e6fa86e5c: all 318 entries and the 2e871c7b fingerprint are byte-identical. Relative to the earlier approved record, 32 new helpers, one removed helper and one changed WAL append owner are outside the nil-journal compensation path; all thirteen pinned source bodies and two callers are unchanged.
- [x] Run lexical discovery and review fifteen added or changed path/mechanism rows and three removed or changed rows before updating the manifest; 4,739 reviewed rows become 4,751.
- [x] Regenerate stored-entity census artifacts from the type-checked e6fa86e5c release source; the diff has three classified WAL proof fields and position shifts, with zero violations.
- [ ] Run focused and affected package checks on the final head, including warmup, ownership, lexical, storagecensus and capturecensus. The first capturecensus package run exposed the stale cross-unit symbol; a corrected rerun is in progress.
- [x] Run the focused URL sink structure test and affected observability package; public startup test remains queued.
- [ ] Inspect the PR duplicate-checker comment and review threads, then post exact-head verification before readiness.

Completed verification as of 2026-12-22: focused lexical, URL sink, warmup and Cypher fixture tests passed; full `internal/cyphertext`, `pkg/observability`, `internal/testfixture` and `testing/storagecensus` passed. The installed rollback record and all five mutation controls passed. Full `testing/capturecensus` and remaining focused/package checks are running or queued. Combined release verification remains a post-merge gate.
