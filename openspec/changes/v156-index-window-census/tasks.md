# v1.5.6 index-window revision census

Release CI on `15bf871b7` reports three newly introduced, unclassified
publication revisions in the storage state census. The revision fields fence
windowed reads or in-flight index builds after membership changes. The same
run's capture census has two stale source proofs after the recent index changes:
the accepted relationship index publication context moved from function line
+14 to +28, and `trackPendingValues` now copies pair revisions into a private
candidate before publishing it.

The fresh capture package also found a real request-context violation: a cold
relationship UNIQUE build folded pending edges into its private cache with
`context.Background()` while the request context was in scope. The pending
fold now uses the request context. Cancellation discards the private build,
and a later caller can rebuild from committed storage.

- [x] Confirm the CI failure with the focused census test on the release head.
- [x] Classify only the three exact fields and their real writers/readers.
- [x] Keep lookalike and unknown fields unclassified in a regression test.
- [x] Run the affected census package and all four mutation controls.
- [x] Re-pin the existing accepted context occurrence and the reviewed source
  digest without broadening either policy.
- [ ] Run the affected capture census package.
- [x] Preserve the request context while folding pending relationship images;
  the existing public cancellation and concurrent cold-build controls pass.
- [ ] Run the affected storage package after the context correction.
- [ ] Post exact-head verification and watch the new release CI run.
