## Ranked graph predicates
- [x] Reproduce repeated evaluations in the indexed and unique-key continuation probes.
- [x] Limit reuse to deterministic local graph predicates with a verified unchanged read scope.
- [x] Verify changed graph, cancellation, volatility, authorization, limits and ordinary search.
- [x] Compare both 78-page probes and verify ordered results.

### Cursor consistency

Each expansion still reads the caller's current committed graph. During a
ranked Cypher traversal, the cursor can remember node decisions from its
starting graph and search index revisions. A new revision means the next
predicate evaluation uses a fresh read. It does not restart the cursor or
rewrite delivered pages. There is no snapshot across pages.

Only deterministic, uncorrelated subquery predicates on local namespaced
Memory or Badger stores qualify. Caller-supplied search callbacks, signed-in
and permission-scoped requests, explicit transactions, as-of reads and unknown scopes
continue evaluating on demand. A different executor's storage, changed
service, procedure registry, function override or index, or an unknown revision
prevents reuse.
The existing stream owner, database checks and serialized expansion govern
pulls. Discard or expiry releases the decisions with the cursor.

The cursor stores only successful yes/no decisions for up to 4,096 distinct
identities of at most 256 bytes each, with at most 128 KiB of copied key
bytes in total. Over budget, candidates are evaluated normally. This does
not retain node bodies, snapshots or history for reuse.
