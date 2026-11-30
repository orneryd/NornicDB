# Search warmup with unreadable node bodies

- [x] Reproduce failure of the initial index build on the historical damaged-store fixture.
- [x] Complete indexing on the same snapshot while reporting structurally unreadable nodes.
- [x] Keep ordinary scans strict and withhold restart certification for the partially indexed source.
- [x] Pass the public server search and direct build regressions.
- [ ] Complete affected package checks.
