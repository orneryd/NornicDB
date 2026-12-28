# Split the storage coverage remainder

## Scope and evidence

The applicable Linux verifier on `b2666e93627e0869009aa06fea1b12c6d242ddb1`
(release base `76a0065c0f13b66f6cc83affdc58121aaf51f8e0`) exhausted the
unchanged 30-minute `storage-rest` package budget. Its last reported stress
test had run for only two seconds. The original timeout and automatic retry
startup output are preserved; neither a deadlock nor individual test-duration
attribution is established by that output.

The default Linux source census has 4,487 ordinary tests and two fuzz seed
functions. The existing remainder contains 3,494 ordinary tests; the release
added 68 and removed four names in that bucket. A deterministic A–M split
moves 1,613 names into a new group and leaves 1,881 plus both fuzz seed
functions in the remainder. These are selection counts, not timing results.

Only the canonical coverage grouping and its existing plan regression change.
Named buckets, assertions, timeouts, parallelism and retry behavior stay intact.
CI and the local verifier discover the same group list. The separate full
`make test` storage shard remains required and unchanged.

## Tasks

- [x] Preserve the first package-timeout evidence and audit source/ownership.
- [x] Prepare a source census with no selection gaps or overlaps.
- [x] Add the A–M/remainder split in the canonical coverage group owner.
- [x] Extend the plan fixture to inspect forwarded selectors and cover named
  bucket precedence, boundary letters, unknown/Unicode/underscore names,
  examples and fuzz seeds.
- [x] Independently review the candidate source and exact selection census.
- [x] Run the coverage-plan and affected policy regressions: one coverage-plan
  test and ten Actions-policy tests passed on Linux.
- [x] Compare the compiled default Linux test-name inventory with the census:
  all 4,487 tests and two fuzz seed functions matched exactly.
- [x] Run both real remainder groups once under the original 30-minute package
  timeout: A–M passed in 617.640 seconds and the remainder in 1,319.353 seconds.
  JSON events prove their 3,496 top-level entries are disjoint and exactly cover
  the old remainder. There were 3,491 passes, five existing skips and no retries.
- [ ] Run applicable verification on the committed common-base fix, propagate
  it to affected PRs, and reverify their integrated heads before readiness.
- [ ] Complete the separate full `make test` storage gate; focused coverage
  does not replace it.

## Focused validation limits

The two runs retained default Linux CGO, Go 1.27.4, `-p 1`, `-parallel 4`,
coverage and the original timeout. Diagnostic `-json` recorded every event and
`-count=1` forced fresh execution. The first setup attempt stopped before any
Python or Go checks because its clone lacked the base ref; the separately
authorized second attempt verified the exact base commit/tree and ran the
checks once. All source/native hashes and external ownership checks passed.

The five unchanged skips require external inputs: an offline installed-database
snapshot, cross-version native backups, an instrumented Badger iterator,
old-reader fixture files, and the `neo-ref` service. They are not claimed passed.
The original failed full run on [PR #2553](https://github.com/orneryd/NornicDB/pull/2553#issuecomment-8149120284)
remains failed/incomplete; these focused checks do not qualify the whole release.
