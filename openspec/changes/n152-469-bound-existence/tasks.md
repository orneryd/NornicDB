# N152-469: bound bare relationship existence

- [x] Reproduce far-node reads through the public PROFILE query on the release base.
- [x] Read adjacency headers and stop at the first visible far endpoint for a bare directed hop.
- [x] Preserve the traversal for temporal, decay-filtered, FGAC, typed-far-node, and bound-relationship views.
- [x] Cover incoming and outgoing directions, relationship types, hidden endpoints, and transaction-local staged writes.
- [x] Compare the public 1,000-node, 2,000-relationship query serially against the release base.
- [x] Complete focused race checks.
- [x] Complete the full affected-package check, then mark the PR ready for review.
- [ ] Address N152-904's separate anonymous-endpoint read path; this change does not resolve that case.
