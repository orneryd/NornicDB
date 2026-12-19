# N152-378

- [x] Reproduce on release/v1.5.6 at 457c2a0ce. The replication test read callback counts before an existing notification drainer reached the committed changes. Queue a marker in a separate namespace before sampling each outcome.
- [x] Run TestPrototypeTransactionWireAtomicAndReceipt with the race detector, including a held notification drainer.
- [ ] Confirm package and review results before integration.
