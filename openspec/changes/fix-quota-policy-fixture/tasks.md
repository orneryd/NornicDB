# Quota fixture policy-publication overlap

- [x] Preserve the c68 Linux full-verifier first failure and automatic retry separately.
- [x] Compare source owners against common3ee and release76; preserve20 exact-leaf passes without erasing the failure.
- [x] Prepare test-only shared atomic retry and unchanged storage-accounting checks.
- [x] Prepare deterministic real policy rewrite during managed direct staging; preserve native conflict-before-quota ordering.
- [x] Independently review source and failure/cleanup semantics.
- [x] Run deterministic old-path reproduction and focused candidate normal/race under an approved host slot: four intended old-path failures; eight controlled cases pass normally and with the race detector.
- [x] Verify all 576 replacement-route quota cases normally and with the race detector alongside the eight controls (584 passed per run, zero skipped).
- [ ] Apply duplicate review/check; report actual result.
- [ ] Run canonical verification on integrated current release head and report all skips/failures.

Focused checkpoint at release base `76a0065c0f13b66f6cc83affdc58121aaf51f8e0`: no production changes. Linux Go1.27.4, CGO1, GOMAXPROCS2, GOMEMLIMIT3GiB; normal passed in26.718s and race in95.349s. Separate original-single-probe adapter produced four quota-versus-conflict failures in0.918s before the candidate runs. Full applicable verification remains pending. Native validation and error precedence remain unchanged. The retry-budget control cancels after one actual atomic conflict; it proves bounded cancellation preserves the error, not wall-clock timing precision. Original first failure remains unresolved until the deterministic correction is executed and reviewed.
