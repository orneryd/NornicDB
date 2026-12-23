# N152-872: reuse locked relationship read images

- [x] Reproduce repeated storage reads after a peer commit and held write locks.
- [x] Cache each locked latest image for the transaction and index its endpoints.
- [x] Preserve snapshot reads for unlocked entities and staged write/delete precedence.
- [x] Pass the affected storage package, focused Cypher consumers, and overlay race checks.
- [ ] Review the CI duplicate checker and release integration after merge.
