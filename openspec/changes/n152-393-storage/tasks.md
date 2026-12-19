# N152-393

- [x] Reproduce on release/v1.5.6 at 6085a82b8. A signaling NaN in an array was accepted as byte-stable even though the general encoder quiets it. The two encoders produced different bytes.
- [x] Run FuzzSnapshotValueIdentity seeds, TestSnapshotFloat32ArrayIdentity and snapshot transcoder comparisons.
- [ ] Verify the combined release after integration.
