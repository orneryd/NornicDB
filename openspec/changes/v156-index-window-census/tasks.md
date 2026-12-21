# v1.5.6 index-window revision census

Release CI on `15bf871b7` reports three newly introduced, unclassified
publication revisions in the storage state census. The revision fields fence
windowed reads or in-flight index builds after membership changes. The same
run's capture census has two stale source proofs after the recent index changes:
the accepted relationship index publication context moved from function line
+14 to +28, and `trackPendingValues` now copies pair revisions into a private
candidate before publishing it.

- [x] Confirm the CI failure with the focused census test on the release head.
- [x] Classify only the three exact fields and their real writers/readers.
- [x] Keep lookalike and unknown fields unclassified in a regression test.
- [ ] Run the affected census package and mutation controls.
- [x] Re-pin the existing accepted context occurrence and the reviewed source
  digest without broadening either policy.
- [ ] Run the affected capture census package.
- [ ] Post exact-head verification and watch the new release CI run.
