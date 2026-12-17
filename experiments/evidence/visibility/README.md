# Can a keyword match after a detail fades?

Run from the repository root.

```sh
go test -v -count=1 ./experiments/evidence/visibility
```

Read the three counts separately. **Stored** measures the synthetic records available through an explicit reveal. **Visible** measures ordinary Cypher rows. **Hits** measures keyword results. None measures physical deletion.

The test opens a temporary database with decay enabled. It sets creation times directly for seven ages between zero and 365 days. It compares knowledge facts, directives, default memory episodes and an episode profile without permanent fields. At these sample ages all seven default episodes remain visible. Only five of the seven unanchored notes remain visible. At day four the default episode hides the temporary detail. Its original keyword can still match the record while the result omits that field.

The experiment documents existing behavior in a fresh namespace using synthetic text. Treat it as a diagnostic for [decay configuration](../../../docs/user-guides/ebbinghaus-roynard-bootstrap.md). Check retention, deletion and access control separately. No scoring rules, indexes or query behavior change.
