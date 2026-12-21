# N152-697: reject ignored legacy encryption intent

Contract: an unsupported top-level `encryption:` block must never become a
successful plaintext-store startup. The supported selector remains
`database.encryption`; an absent selector intentionally defaults to plaintext.

- [x] Show the current release accepts the legacy block and fails the new regression.
  Both package and native-serve controls failed before the correction.
- [x] Reject the unsupported block with actionable guidance and no secret values.
  Mapping, scalar, empty, null, quoted, case, spacing and YAML-merge forms pass.
- [x] Preserve harmless unknown-key warnings and recognized type failures.
  Existing unknown-field and encryption-selector controls pass.
- [x] Verify `LoadFromFile` and native serve's configuration-loading path.
  Both focused entry-point tests pass on the corrected source.
- [x] Run focused and affected-package checks. On the final Go source,
  `pkg/config` passed in 0.780 s and `cmd/nornicdb` in 613.406 s.
- [x] Run the scoped documentation verifier: `make verify ONLY=docs
  BASE=origin/release/v1.5.6 FETCH=0` passed in 125 s on the final guide,
  with all 40 docs checks passing and other verify steps explicitly skipped.
- [x] Review the exact-head duplicate-checker output: no findings on PR #2456.
- [x] Update the existing private N152-695 advisory for this additional path,
  preserving its draft state and planned fixed version 1.5.6.
- [ ] Run combined release verification after merge.

N152-695's separate autodiscovered-file fallback was fixed earlier by #2324.
