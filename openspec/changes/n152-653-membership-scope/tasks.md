# N152-653 and N152-826 list membership

- [x] Reproduce relationship, node-scan, WITH, numeric and negated list slowdowns against the v1.5.6 release head.
- [x] Profile the release path and identify repeated `getValidated` and numeric equality scans.
- [x] Reuse the existing membership index in statement-scoped predicate frames for each affected query path.
- [x] Verify public query results for changed parameters, row-owned lists, mixed numeric types, null and large-integer boundaries.
- [x] Repeat the final small-row and large-row comparisons serially and record costs. At 4,096 relationships, string IN fell 139.0 to 7.2 ms and float IN fell 583.1 to 6.8 ms. The one-row relationship control moved 500.7 to 522.3 µs.
- [x] Pass focused regression and race checks on the final source. The broad package run was stopped after 11 minutes at about 16 GiB RSS while in `TestParserComparison`; it is incomplete and needs separate investigation.
- [ ] Review the CI duplicate comment after push, then open the PR against `release/v1.5.6`.
