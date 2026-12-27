# v1.5.7 merged-fault corrections

The supplied report identifies repeatable data-integrity, query-result, memory
lifetime and verification failures in merged release changes. Reproduce against
`50d0e0cecf5f762bb29454ae9f73f1eaabe2808c`, retain failing evidence and correct the
canonical owners. Withdrawn tracker patches are evidence rather than accepted
solutions.

Unify constraint equality with the existing temporal/duration identity, prepare
pending uniqueness before publication and distinguish retired index postings from
complete empty results. Keep numeric-ID allocation above both retained IDs and
free keys, and make free-list progress safe across rollback and restore. Retire
cache generations under existing publication locks at close.

Keep cascade deletion's open state compact while maintaining index predecessor,
full history and recovery contracts. Certify mutation populations through complete
logical read observations, including reads before lock advancement, bounded
consumption, nested scopes and own-write overlays. Count live list allocations
once through expression and row handoffs, preserving borrowed input ownership.

The user selected the memory-aware list ceiling in report item 6c. Materialization
above the existing fast-path threshold uses the existing runtime headroom owner;
large impossible inputs still fail before allocation. Embedded-only faults 7c and
10 remain outside this fix pack. Keep shared-cache sizing behavior and document
`NORNICDB_BADGER_READ_CACHE_BYTES` for operators with several busy stores.

Each correction needs an explicit red/green reproduction, public-path controls and
appropriate concurrency checks. Performance claims identify the compared source,
hardware, workload, allocations and CPU profile. Run the repository verifier for
the actual release base, report incomplete or skipped checks and open a release
PR with a reviewable acceptance matrix. Do not call draft checkpoints merge-ready.
