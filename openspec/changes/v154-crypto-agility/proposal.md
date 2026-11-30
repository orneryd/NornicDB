# Opt in to alternative cryptography

NornicDB v1.5.4 adds explicit modes for hybrid TLS, RSA certificate denial, ML-DSA TLS authentication on controlled peers, and an alternative cipher at rest. With settings omitted, deployments continue to use their existing TLS behavior, backup and recovery formats, and live store encryption.

TLS policy applies to the native HTTPS, Bolt TLS, gRPC TLS, and both replication directions. External TLS termination and identity providers are managed separately. Activate policy through local startup configuration so certificate or token recovery does not depend on the policy being replaced. Restart or drain affected instances to end sessions created under the prior policy.

Recovery snapshots and native backups can select XChaCha20-Poly1305. Readers identify the format from the artifact. Existing stores keep the live cipher they were created with. Fresh live stores must record the selected cipher before their first write and reject a mismatching reopen. Badger's tables, value log, memtables, and key registry require an engine implementation and format verification before the live suite can be enabled.

## Fresh live stores

The pinned `orneryd/nornic-badger` exposes `WithEncryptionKey` and fixes AES
in `key_registry.go`, `table/builder.go`, `table/table.go`, and the
memtable/value-log framing that uses `y/encrypt.go`. An authenticated
alternative adds tags and changes block lengths, footer offsets and recovery
boundaries. Implement the new format in the maintained engine, then pin that
revision in NornicDB. Keep the AES readers/writers byte compatible and
authenticate the new suite and key registry before opening tables or logs.
A store created with the alternative must reject a mismatched or older
reader before any modification. Wire the selection through root-store
creation, dedicated stores, staged restore, and recovery in NornicDB. Test
reopen, crash replay, compaction, GC, rotation, backup and restore, and
compare current AES and alternative throughput and p99 before adoption.
