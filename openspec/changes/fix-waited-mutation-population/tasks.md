# N152-1039

- [x] Reproduce a persisted count that omits a peer publication after a unique-key MERGE wait.
- [x] Compare affected candidate populations through the retained transaction cut.
- [x] Exercise scan, indexed, adjacency and authorization paths in public Cypher regressions.
- [ ] Verify the affected packages and check performance on ordinary writes.

## Follow-up after #2539

- [x] Reproduce both counted-write forms when the peer commits before MERGE takes its key.
- [x] Apply the mixed-cut check whenever MERGE adopts the newer holder beside the pinned view.
- [ ] Verify waited and uncontended admission, both key lifecycles, retry and rollback, and visibility controls.
- [ ] Check the affected packages, storage order census, and ordinary MERGE cost.
