# Set up encryption on a fresh installation

Use a NornicDB build that includes the encryption suite options. This guide
starts with a new data directory and enables XChaCha20-Poly1305 for automatic
recovery snapshots and native backups.

| Artifact | Protection with the example configuration |
| --- | --- |
| Live Badger store | Existing AES encryption. A different live-store cipher is not available in this build. |
| Write-ahead log (WAL) | Existing authenticated XChaCha20-Poly1305 format. |
| New automatic recovery snapshots | XChaCha20-Poly1305, using a subkey derived from the installation key. |
| New native backups | XChaCha20-Poly1305, using a separate backup key. |

## 1. Prepare the keys

Provision a strong database password through your service's secret manager as
`NORNICDB_ENCRYPTION_PASSWORD`. The example uses the password provider. For a
managed installation key, see the [CMEK setup guide](../encryption/cmek-setup.md).

Provision 32 random bytes, encoded as standard base64, as
`NORNICDB_BACKUP_ENCRYPTION_KEY`. For example, generate the key in a private shell
with `openssl rand -base64 32` and save it directly in your secret manager.
Generate it once for this backup key lifecycle and keep a recoverable copy with
the backups it protects. Use separate values for the database password and the
backup key. Inject both into the server environment before startup.

## 2. Configure the installation

Save the following as `/etc/nornicdb/nornicdb.yaml`. The service account must
have access to the config file and the new data directory.

```yaml
database:
  encryption_enabled: true
  encryption_provider: password
  wal_auto_compaction_enabled: true
  recovery_snapshot_encryption_suite: xchacha20-poly1305
  backup_encryption_suite: xchacha20-poly1305
```

Before starting the service, provision the initial administrator with
`NORNICDB_AUTH` using the `username/password` format. Set
`NORNICDB_CORS_ORIGINS` to the exact browser origin, such as
`https://db.example.com:7473`, for the HTTPS deployment. See
[Authentication and roles](../compliance/rbac.md#authentication) and
[Enable TLS](deployment.md#enable-tls) for the rest of the server setup.

For an HTTPS-only installation, configure the HTTPS listener and disable
Bolt. Replace the certificate paths with your signed server certificate and
private key. If clients also need Bolt, configure and require Bolt TLS.

```bash
export NORNICDB_HTTPS_ENABLED=true
export NORNICDB_HTTP_TLS_CERT=/etc/nornicdb/server.crt
export NORNICDB_HTTP_TLS_KEY=/etc/nornicdb/server.key
export NORNICDB_BOLT_ENABLED=false
```

Start the service with the new data directory:

```bash
nornicdb serve --config /etc/nornicdb/nornicdb.yaml \
  --data-dir /var/lib/nornicdb/data
```

For an environment configured deployment, the equivalent settings are
`NORNICDB_ENCRYPTION_ENABLED=true`,
`NORNICDB_ENCRYPTION_PROVIDER=password`, `NORNICDB_WAL_AUTO_COMPACTION_ENABLED=true`,
`NORNICDB_RECOVERY_SNAPSHOT_ENCRYPTION_SUITE=xchacha20-poly1305`, and
`NORNICDB_BACKUP_ENCRYPTION_SUITE=xchacha20-poly1305`. The suite settings affect
new artifacts. They do not rewrite existing snapshots or backups.

## 3. Verify the installation

Write a test record and wait for an automatic recovery snapshot according to the
[WAL lifecycle settings](wal-compaction.md). The new encrypted snapshot starts
with the `NDSE` marker followed by version byte `02`. Create a native backup and
restore it into a separate directory, then query the restored record. Follow
[Encrypt and restore native backups](encrypted-native-backups.md) for the
commands.

For deployment over an untrusted network, configure
[native TLS](deployment.md#optional-native-tls-policy) separately. Requiring
hybrid ML-KEM changes TLS key exchange. It does not change the algorithms used
for files on disk.
