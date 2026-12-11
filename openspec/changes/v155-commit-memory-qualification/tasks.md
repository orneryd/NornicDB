# Production memory qualification

Frozen baseline: `5707d7aa06291514f5fdb720c81368d738179062`.

- [x] Recover original S28/S63 source from Plane comments and preserve it unchanged.
- [x] Confirm original assertion, encryption default, workload sizes and latest retest evidence.
- [x] Restart runaway host service; record residual CPU activity as a timing limitation.
- [x] Run serial encrypted S28 inline/worker matrices at 86, 172 and 258 sources, with CPU/allocation profiles. Both 258-source cases fail the original allocation bound.
- [x] Compare original S63 1/32 concurrent workload with explicit memory limits and preserve exact vectors across four collection commits; full production/hard-container envelope remains unqualified.
- [x] Fix reproduced causal owners with failing regressions and matched measurements; final-head macro repetition is in progress.
- [x] Run focused, race and affected-package checks for product changes. Complete storage/search/server packages passed on ef28f24; the later allocation-probe completion marker passed focused race checks.
- [x] Publish the final-runtime 36-case S28 matrix, original S63 pair and separate correctness/control results in the pertinent comparison and experiment plan. The PR remains draft because the original whole-commit acceptance cap is unresolved.
- [x] Reproduce redundant spanned WAL frame joins in an isolated allocation probe and route validated parts through the existing encrypted/plain atomic writer.
- [x] Measure WAL and BM25 posting-retirement changes against the previous draft head on both encrypted S28 layouts. Check replay, conflict handling, replacement and checkpoint behavior.
- [x] Profile ASCII tokenization, verify compatibility and allocation bounds, and compare both encrypted layouts with additional sidecar RSS controls.
- [x] Compare cold and warm semantic buffer sizing on both encrypted layouts. Confirm which path the 1,691-operation commit takes and discard the broad reservation, and qualify the cold-only reservation with four parallel encoders.
- [x] Repeat encrypted WAL batch scratch trials and compare borrowed spanned appends on both encrypted layouts.
- [x] Combine the bounded encrypted batch scratch and borrowed spanned append changes and measure them against the prior draft head.
- [x] Attribute sampled inline process RSS to workload phases and measure a reusable Badger point reader on both encrypted layouts.
- [x] Verify the reusable reader across the Badger runtime and the NornicDB storage package, then pin the reviewed fork candidate.
- [x] Benchmark SST point-read scratch reuse and run both runtime package gates.
- [x] Retain SST scratch reuse with maintainer approval after the inline tradeoff and package results were reviewed.
- [x] Measure bounded managed-vector anchor serialization scratch, including additional sidecar pairs and a single-anchor control.
- [ ] Decide whether to retain anchor scratch after reviewing the sidecar RSS and allocation results.
- [x] Profile bounded ciphertext reuse across the physical parts of an encrypted WAL record and repeat the encrypted workload pairs.
- [x] Compare and verify the local WAL encoder lease against the SST-pinned baseline, then retain it after the race and package checks.
- [x] Measure replay-admission scratch reuse and a staged-body capacity estimate for warm semantic encoders on both encrypted layouts.
- [x] Disposition replay admission and warm encoder experiments after reviewing the measured tradeoffs. Both remain outside the draft.
- [x] Measure reusable Badger point reads in prepared body conflict validation and repeat both encrypted layouts.
- [x] Disposition conflict-check reuse after reviewing the process RSS results. It remains outside the draft.
- [x] Compare field-term sorting scratch on short and large fields and verify restricted search and encrypted commit readback.
- [x] Disposition field sorting scratch after reviewing the integrated tradeoff. It remains outside the draft.
- [x] Compare a borrowed WAL recovery envelope with the canonical frame bytes and measure four encrypted S28 pairs per layout.
- [x] Complete the uncached storage package check for the borrowed envelope.
- [ ] Decide whether to retain the borrowed envelope after reviewing the allocation and RSS tradeoff.
- [x] Profile the remaining commit allocations with full caller stacks and identify the synchronous search refresh and predecessor capture as distinct vector-copy callers.
- [x] Measure bounded reuse of prepared BM25 term counts across live search refresh and both encrypted commit layouts.
- [x] Run the same-build control for prepared term counts. It reproduced the allocation savings, with mixed RSS results between the original and follow-up comparisons.
- [ ] Decide whether to retain prepared term-count reuse after reviewing both comparisons.
- [x] Measure single-buffer MVCC undo serialization and verify the wire format, independent record ownership, and historical reads.
- [ ] Decide whether to retain the MVCC serialization change after reviewing the integrated RSS results.
- [ ] Check whether synchronous search refresh can reuse a current vector identity proof, and whether count-only admission can avoid full predecessor materialization while preserving byte-quota transitions and detached public images.
- [ ] Resolve the original whole-commit S28 allocation acceptance budget with the operator; retain its failing assertion until then.

Keep the experiment turn open through serial measurements, verification, and authorized follow-up. Ask the maintainer before retaining or discarding a candidate with a measured tradeoff. Include baseline and candidate numbers, absolute and percentage changes, and the affected workload. Continue independent checks while awaiting a decision.

No relaxed allocation assertion, encryption bypass, reduced durability or projected full-scale result counts as acceptance.

- [x] Attribute replay frame construction to both WAL admission sites and vector cloning to the staged after-image.
- [x] Compare measured replay byte lengths with canonical stored frame lengths and exercise detached vector ownership.
- [x] Compare each change independently and both together on the encrypted 258-source workload.
- [x] Compare commit-only activation after identical setup, check all carried vectors, and run focused ownership and sizing tests with the race detector.
- [x] Verify the integrated storage package, including the 128-document allocation regression.
- [x] Retain replay sizing and vector transfer on the draft PR after reviewing commit-phase and whole-process RSS.
- [x] Measure actual semantic output growth, reproduce the registered-encoder regression in two-pass sizing, and test a single-pass alternative on both encrypted layouts.
- [x] Keep the single-pass serializer reservation in the lab after reviewing allocation, latency and peak RSS.
- [x] Measure BM25 map reservations on the committed storage revision and replay the observed per-document cardinalities with an exact-size control.
- [x] Profile MVCC undo property copies, qualify snapshot ownership and measure four S28 pairs per encrypted layout with RSS and physical footprint on the repeat pairs.
- [ ] Resolve the MVCC undo tradeoff before promoting the lab candidate.
- [x] Recheck anchor payload copies after replay sizing and vector transfer. Compare delayed buffer reuse across four serial pairs per layout and verify readback and physical footprint.
- [x] Reproduce a disabled WAL flush certifying an unwritten anchor and require a durable sequence before publishing its proof.
- [x] Keep delayed anchor-buffer reuse in the lab after maintainer review of the matched tradeoff.
- [x] Measure pre-commit search index construction with 5,000 and 250 node batches on the same S28 fixture and separate build peaks from commit allocations.
- [x] Qualify an estimated byte budget for search build inputs on ordinary documents, vector-heavy nodes and oversized records, with matched rebuild timings, physical footprint, ranking and ownership checks.
- [x] Measure sorting service-owned BM25 tokens after field validation against public and custom analyzer ownership controls, with four matched commit pairs per layout.
- [x] Measure constructing searchable text and field boundaries together against changed and unchanged inputs, with independent S28 measurements for both layouts.
- [x] Measure bounded BM25 token-buffer reuse on both encrypted layouts and resolve allocation stacks from dependency goroutines using full profiles.
- [x] Trace encrypted Badger log entry allocation and compare writing ciphertext into the existing record buffer, with byte equivalence, replay checks and four S28 pairs per layout.
- [x] Measure repeated semantic property values separately for a preceding image within the same record and an external predecessor on both S28 layouts.
- [ ] Qualify an intra-transaction property encoding in the full commit path. Preserve every operation, bound reconstructed bytes, detach independently mutable decoded operations, and verify crash replay, replication compatibility, restart and both encrypted layouts before any format change ships.
- [x] Test an opt-in local WAL writer separately from the portable transaction encoder, replay encrypted files from v1.5.4 and the PR baseline without migration, verify mixed-file recovery, and measure four serial pairs in both layouts.
- [x] Keep serializer reservation in the lab. Qualify reusing synced WAL anchor buffers on the PR serializer with eight alternating pairs per encrypted layout, record capacity bounds and verify replay and failure paths.
- [x] Check the modeled field representation against the full S28 workload. Leave BM25 field columns in the lab after comparing both layouts.
- [x] Reproduce the no-copy checkpoint's unprotected posting read and hold read ownership through encoding.
- [x] Compare the operator-configurable WAL writer off and on with the current PR storage changes and verify mixed encrypted journal recovery from v1.5.4. Retain the opt-in after package and race qualification.
- [x] Attribute vector copies during commit to the synchronous Cypher refresh, deferred refresh and stored before-image capture with a full-depth allocation profile.
- [x] Check read ownership after sidecar replacement, custom-decorator visibility and raw-coordinate equality, including signed zero. Verify the notification payload bounds in Lean.
- [x] Measure the integrated typed notifications, projected worker reads and chunk observations against the prior PR head with package tests idle.
- [x] Compare count-only predecessor capture with full observer capture on both layouts. Exercise signed counts, a switch to byte accounting, detached public snapshots and preparation failures.
- [x] Measure private-token document frequency counting on both layouts; preserve admission-first behavior for budgeted writes and record the accepted latency and sidecar RSS tradeoff.
- [x] Model saturated field-frequency comparison and WAL prefix non-overlap in Lean. Runtime ownership, allocation and RSS require separate checks.
- [x] Check immutable field-frequency sharing against fresh and replacement documents, current-field visibility and per-layout S28 allocation and RSS.
- [x] Compare consumed WAL prefix reuse separately against the approved document-count revision and check the byte-prefix invariants in Lean.

- [x] Compare staged and commit allocations for repeated updates with 2,048- and 8,192-dimensional vectors. Verify unchanged, replaced, deleted and invalid staged chunks, plus detached prior images. [Experiment](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7559590919)
- [x] Compare transaction-private WAL encryption frame reuse across successive anchor syncs on both S28 layouts. Verify that recovery returns the exact coordinates from each sync. [Experiment](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7559720755)
- [ ] Meet the 94.66 MiB S28 allocation bound on both layouts.
- [x] Qualify detached reuse for complete oversized vector ranges read at the pinned snapshot. Check mixed widths, staged writes, metadata and observer ownership against the current WAL revision. [Qualification](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7560717211)
- [x] Retain record-local frame reuse for spanned WAL writes after verifying recovery and measuring allocation and resident memory in both layouts. [Qualification](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7561696466)
- [x] Verify and retain sequential point-reader reuse for prepared body conflict checks. [Allocation, latency, RSS, and storage checks](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7563002806)
- [x] Retain the encoder loan for the anchor that triggers a WAL flush. Verify ownership through sync, failure, and rollback. [Qualification](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7564594922)
- [x] Keep sparse ASCII case folding in the lab after measuring tokenizer latency and commit RSS. [Comparison](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7565495463)
- [x] Attribute the current S28 allocation budget to disjoint allocation stacks. Compare the historical report against the current WAL, search, preparation, MVCC, and capture paths. [Profile breakdown](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7570530027)
- [x] Qualify transaction-owned predecessors under repeated writes, diagnostic and callback mutation, abort, and an older snapshot reader.
- [x] Reproduce the registered-encoder replay difference in the streaming compact WAL trial and leave it in the lab.
- [x] Qualify in-place compact WAL output with private parked replay and an independent mutable codec input. [Qualification](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7572185862)
- [x] Qualify BM25 field-count merging against full-document analysis, hidden-field rankings and saturated term frequencies. [Qualification](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7572185862)
- [x] Refresh BM25 field provenance when equal document text changes ownership. Rebuild older keyword checkpoints and verify property-scoped search after live updates.
- [x] Qualify transfer of memoized vectors from a complete pinned range into a detached commit after-image. Check snapshot identity, staged record changes, memo misses and mismatches, and float bit patterns. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7573989311)
- [x] Qualify SST index sizing during flush and compaction. Verify v1.5.4 store upgrades and reverse reopen across standard, experimental, projected and encrypted layouts. [Fork PR](https://github.com/orneryd/nornic-badger/pull/7) · [Compatibility and workload results](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7573989311)

- [x] Compare reuse of verified ASCII BM25 field prefixes with fresh analysis, including changed field ownership, caller-supplied terms, saturation and checkpoint-loaded metadata. The standalone trial saved 10.5 MiB inline and 15 MiB sidecar on the 258-node encrypted workload. The combined anchor and BM25 experiment measured 193 MiB in each layout against a 94.65625 MiB allocation bound.
- [x] Reuse verified trailing BM25 fields across inserted, removed and modified middle fields. Check source boundaries, saturation, field visibility and fresh-index equivalence. Median commit allocation fell 8.5 MiB inline and 7.5 MiB sidecar. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7603503478)
- [x] Reuse cached immutable strings only after verifying the field and exact encoded bytes in the written node image. Exercise concurrent cache eviction and compare both encrypted layouts. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7603503478)
- [x] Use spare WAL encoder capacity for compact records when the journal envelope also fits. Verify wire equality, independent replay bytes and the exact-capacity boundary. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7603503478)
- [x] Preallocate an owned buffer for oversized first WAL vector-anchor records. Verify decoded images, ownership, frame boundaries and replay. Median commit allocation fell from 183.5 to 171 MiB inline and from 184 to 172 MiB sidecar. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7607440691)
- [x] Reuse an admitted private envelope for large encrypted single-frame WAL writes. Verify exact-fit and short buffers, failed writes, independent replay bytes and encrypted recovery. In matched runs with 40 or 160 list entries, commit allocation fell by 14–16 MiB. The 80-entry control used multiple frames and measured 150 MiB in both layouts before and after. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7608761687)
- [x] Reproduce the registered writer-position difference during early compaction. Measure encrypted multi-frame writes after encoding, check both vector layouts and recover each writer’s encrypted journal with the other binary. [Streaming and recovery report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7623097216)
- [x] Compare sharing the pinned predecessor between count-only capture and the prepared transaction. Verify independently mutable diagnostics and promoted full observers. Median commit allocation fell from 150 to 146 MiB inline and 146.5 MiB sidecar. [Qualification report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7624114071)
- [x] Measure the two WAL admission checks independently and preserve a registered encoder's late refusal and retry. Keep history property selection in the lab. Compare actual stored sizes with replay admission across the four projected and experimental layout combinations, then verify large relationship and projected-node commits through encrypted recovery. [WAL admission report](https://github.com/orneryd/NornicDB/pull/2102#issuecomment-7630734301)
