# N152-425: indexed reads beside peer writers

- [x] Inspect the report and reproduce cache-scope coarsening.
- [x] Reject per-commit retention: 128 repeated updates retained 128 records.
- [x] Retain latest timestamps per distinct changed identity.
- [x] Sample reader cuts and prune while excluding concurrent scope publication.
- [x] Verify pinned reads and overlapping physical/logical publication controls.
- [x] Reproduce full vector hydration during keyed-write admission.
- [x] Reuse the projected reader for key admission and preserve managed vectors.
- [x] Reproduce a late lower-timestamp scope missing from the complete cached ID set.
- [x] Invalidate cached scopes by per-family change generations.
- [x] Retain unfinished physical scopes for a prospective BEGIN at the published cut.
- [x] Reuse the oracle's read-retention boundary for index scope and Badger discard.
- [x] Use an explicit empty projection for the second existence-only admission read.
- [x] Complete matched cold query measurements and focused race checks.
- [x] Complete frozen-head storage (905.407 s), Cypher (923.803 s), and final ownership census (271.034 s) checks.
- [x] Verify six concurrent old transactions each creating 200 relationships after peer churn; preserve all 1,200 relationships.
- [x] Repeat that public batch with race detection (24.325 s).
- [ ] Review duplicate findings and open the release fix PR.
