# N152-223 — repeated vector commit allocation

- [x] Reproduce the second-commit regression on the current release head.
- [x] Profile the allocation delta and identify its Badger compaction/checksum owner.
- [x] Qualify bounded checksum buffers, a pinned encrypted index, and target-sized builders in the fork.
- [x] Run serial matched server workload and verify every vector.
- [x] Pass the fork table race suite and focused compaction, corruption, and encrypted recovery checks.
- [x] Pass the NornicDB storage package on the pinned fork at base 4413554d8 (804.025 s).
- [x] Recheck the rebased pin against release head 891297275 with two serial pairs; all 6,058 vectors survived each run.
- [x] Pass the NornicDB storage package on the rebased pin at 891297275 (788.117 s).
- [x] Review the CI duplicate comment (no findings on dependency-only PR head 095163b0b).
- [ ] Merge the fork and pin PRs, then run integrated release verification.

## Matched result

Apple M2 Max, release head `4413554d8`, Go 1.27.4, default WAL,
sidecar vectors, full text and vector search enabled. Each fresh server held
258 nodes and updated 6,058 vectors (47.3 MiB raw) in two HTTP transactions.

| Measure | Release base | Fork candidate |
| --- | ---: | ---: |
| First commit allocated | 194.8 / 195.1 MiB | 194.7 / 194.6 MiB |
| Second commit allocated | 852.6 / 752.0 MiB | 479.6 / 500.1 MiB |
| Second commit duration | 562 / 554 ms | 560 / 560 ms |
| Peak resident set | 2,296 / 2,103 MB | 2,297 / 2,269 MB |
| Vector readback | 6,058 each | 6,058 each |

Peak resident memory varied with setup and did not demonstrate a consistent
improvement. The existing lab assertion that total commit allocation stay below
twice the raw vector bytes fails on both heads; this PR corrects the **second
commit regression** and reports that remaining absolute cost without weakening
the assertion. The tested fork does not change SST bytes or migration rules.

## Rebased release-head result

On release head `891297275`, with the same 258-node sidecar workload,
`NORNICDB_EMBEDDING_PROPERTIES_INCLUDE=view_text,search_text`, and two
property-update commits per fresh server, the first commit allocated
192.3–192.8 MiB in both arms. The second commit allocated 866.9 and
934.8 MiB on the release base versus 463.4 and 419.1 MiB with the fork pin.
Second-commit time was 488/501 ms base versus 485/488 ms candidate. Every
run read back all 6,058 vectors. These are fresh-process observations, not a
claim of lower peak RSS. The lab's older two-times-raw-vector assertion fails
on both arms; the accepted first-commit cost is outside this compaction fix.
