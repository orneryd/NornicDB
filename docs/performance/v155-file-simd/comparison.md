# Shared SIMD scoring for mapped and ReadAt vector files

Status: experimental candidate; numeric/retrieval qualification pending. No full release-verifier pass is claimed.

Measured baseline: `6deff3c4150924dc3d13e598888c784a825d38b2` (release `c3b3e0fb1` plus #2096 lexical-inventory prerequisite). Subsequently #2095, #2096 and #2097 merged into release `06ff26bc7e6417839baa604df4c0682ae7f953e5`. The candidate was rebased onto that head, dropping the merged prerequisite. The changed file-scoring source and both new test files are byte-identical to the measured candidate; combined-head package/race revalidation is pending and the old package pass is not an integrated-head pass. Apple M2 Max, darwin/arm64. All benchmark arms ran serially. Both arms used the same timed harness.

## Change and contract

Replace the per-coordinate scalar accumulation in `VectorFileStore.scoreCandidatesDot` with the existing `vector.DotProductSIMD` owner. Mapped rows are borrowed while holding the existing read lease. ReadAt rows retain batched I/O and little-endian decoding, with one additional pooled float32 row for the shared kernel and no per-vector allocations. The previous scalar ReadAt loop also avoided per-vector allocation; the row is a deliberate retained-memory cost for faster arithmetic. Its retained capacity costs up to `4 × dimensions` bytes per scratch item. Storage format, defaults, normalization, bounds, cancellation and error ownership stay unchanged.

Accumulation order changes deliberately: low score bits and near-tie order can change across versions. Exact mapped/ReadAt parity is required. Float64 oracle tolerance does not by itself establish retrieval-quality parity.

## Paired matrix

CBBC order, one second per cell. Values below are medians of two samples per arm. Reported B/op is allocation traffic, not retained memory or peak RSS.

| Pool | Dimensions | Access | Path | Baseline µs | Candidate µs | Time change | B/op change |
|---:|---:|---|---|---:|---:|---:|---:|
| 32 | 128 | mapped | scorer | 4.69 | 2.51 | -46.6% | +0.07% |
| 32 | 128 | mapped | pipeline | 11.78 | 9.32 | -20.9% | +0.47% |
| 32 | 128 | ReadAt | scorer | 5.74 | 4.64 | -19.2% | +0.27% |
| 32 | 128 | ReadAt | pipeline | 13.39 | 10.94 | -18.4% | -1.05% |
| 32 | 1024 | mapped | scorer | 37.99 | 5.44 | -85.7% | +0.47% |
| 32 | 1024 | mapped | pipeline | 44.14 | 12.44 | -71.8% | +1.89% |
| 32 | 1024 | ReadAt | scorer | 44.46 | 21.49 | -51.7% | +0.01% |
| 32 | 1024 | ReadAt | pipeline | 54.35 | 27.48 | -49.4% | +1.92% |
| 4096 | 128 | mapped | scorer | 817.92 | 527.20 | -35.5% | -0.00% |
| 4096 | 128 | mapped | pipeline | 2103.95 | 1709.34 | -18.8% | +0.05% |
| 4096 | 128 | ReadAt | scorer | 862.31 | 729.43 | -15.4% | -0.00% |
| 4096 | 128 | ReadAt | pipeline | 2031.63 | 1841.70 | -9.3% | -2.67% |
| 4096 | 1024 | mapped | scorer | 5006.39 | 802.16 | -84.0% | -0.00% |
| 4096 | 1024 | mapped | pipeline | 6260.81 | 1993.22 | -68.2% | +0.27% |
| 4096 | 1024 | ReadAt | scorer | 5831.31 | 3006.32 | -48.4% | -0.00% |
| 4096 | 1024 | ReadAt | pipeline | 7288.64 | 4410.66 | -39.5% | -1.36% |

All measured full-matrix medians improved. Initial short samples and isolated repeats are retained: the 32 × 128 ReadAt pipeline initially regressed, one longer pair regressed ~38%, while profiled and balanced isolated repeats did not reproduce a stable regression. FSEvents and Spotlight activity contributed host variability. These data support this candidate for further qualification; they do not prove universal latency improvement or stable tails.

## Verification

- Uncached search package: 1,183 top-level tests passed, 11 environment/fixture-dependent skips, 271.367 seconds.
- Focused race: seven top-level tests passed, zero skips, 4.859 seconds. Covers mapped/ReadAt parity, rewrite concurrency, failed mappings, failed reads, missing rows and independent numeric references.
- Mapped/ReadAt tests cover dimensions 3/128/130/1023/1024, clamped and empty queries, zero/self vectors, thresholds, detached output and pre-cancellation.
- Canonical lexical population test passed with the #2096 prerequisite before the latest release rebase.
- `make verify-list BASE=origin/release/v1.5.5` previewed; focused/package policy applies, not a full verifier claim.
- Reuse review: both paths call the existing shared vector kernel; no new arithmetic implementation or unsafe byte casts. Graph retrieval was unavailable, so it establishes no clean duplicate verdict. Local duplicate execution was omitted per maintainer instruction; CI duplicate status is pending.

## Retrieval gate in progress

Official SciFact data was downloaded into a task-owned temporary fixture; its archive was hashed and deleted after extraction. The preexisting healthy Buttocks BGE-M3 F16 llama.cpp server returned 1,024 finite normalized coordinates. No restart, model download or service changes were needed. This provider differs from the historical Ollama protocol: paired current-baseline/current-candidate quality is the intended comparison; historical absolute metrics require that limitation. Corpus embedding runs with one worker.

The benchmark-only Go build overlay explicitly selects plaintext for this public corpus and enables persisted vector indexes; this changes no production default or committed CLI source. An initial overlay used the `/tmp` alias rather than canonical `/private/tmp`, so it did not apply and store creation correctly refused missing encryption credentials. The corrected overlay uses both canonical paths. No incomplete ingest is a quality pass.

Required before numeric acceptance: complete embeddings; confirm file scoring reachability in the public consumer; use identical corpus/query embeddings for both arms; compare all 300 qrel-backed queries and retain metrics. Then remove generated corpus, stores and executables without archives.

## Reproduction

The committed `pkg/search/file_simd_experiment_test.go` is the timed harness. Run `BenchmarkFileSIMDScorerExperiment` with `-run ^$ -benchmem -count=1 -benchtime=1s`, under `noui,nolocalllm`; baseline replaces only `vector_file_store.go` from the pinned head. `paired-metadata.json` records the hashes/order. Raw initial, paired, isolated and profiled samples are included beside this report. CPU/heap profiles remain in the task evidence directory.

## Independent review

DeepSeek reviewed the committed production hunks and consumers without executing tests. No new product defect was established. Its documentation finding was corrected: the previous scalar ReadAt loop already allocated no per vector; this candidate adds one retained row. The parent independently confirmed `vector.DotProduct` and `DotProductSIMD` both delegate to `simd.DotProduct`, so the worker’s suggested generator/scorer kernel distinction is not supported by current source. Native ARM64 full-width loads are guarded by `i+16 <= len` and `i+4 <= len`, followed by a scalar tail. Shared wrappers reject empty/mismatched lengths; the candidate clamps both operands identically. The fixture’s tighter `1e-5` independent-oracle check passed here and is retained; other-architecture runtime qualification is not claimed. Near-tie best-member IDs and ranking-cut membership may change and remain subject to the matched quality gate. Graph retrieval was incomplete and supplies no clean duplicate verdict.

The parent also inspected `vector_file_read_lease.go`: a successful mapped lookup returns exactly the store dimension after whole-row bounds validation; failed map acquisition is wrapped as the existing unmapped sentinel. Both conditions support the clamped-slice/read-fallback preconditions identified by the reviewer.
