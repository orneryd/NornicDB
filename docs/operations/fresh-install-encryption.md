# Set up encryption on a fresh installation

New persistent data directories require an externally supplied database password,
local 32-byte master key, or configured KMS key. Without one, startup fails before
creating the store.
The live Badger store defaults to AES-256 and can explicitly select
XChaCha20-Poly1305 for new physical stores. This guide also enables XChaCha
for automatic recovery snapshots and native backups. XChaCha20-Poly1305 is a
supported alternative; [NSA's CNSA 2.0 FAQ](https://www.nsa.gov/Portals/75/documents/CNSA%20Suite%20documents%2009-2026/CSI_CNSA_2.0_FAQ_.pdf)
specifies AES with a 256-bit key for symmetric data protection. XChaCha is not
listed in that suite. The [December 2026 NSA transition notice](https://www.nsa.gov/Press-Room/Press-Releases-Statements/Press-Release-View/Article/4662430/nsa-advises-immediate-transition-to-post-quantum-cryptography-to-protect-nation/)
also covers quantum-vulnerable key establishment and signatures; selecting an
at-rest cipher does not configure those network or signing protocols.

| Artifact | Protection with the example configuration |
| --- | --- |
| Live Badger store | AES-256-CTR by default in the pinned Badger fork. It protects confidentiality but does not authenticate modified bytes. Set `encryption_suite: xchacha20-poly1305` on a new store for authenticated live-file encryption. |
| Write-ahead log (WAL) | Existing authenticated XChaCha20-Poly1305 format. |
| New automatic recovery snapshots | XChaCha20-Poly1305, using a subkey derived from the installation key. |
| New native backups | XChaCha20-Poly1305, using a separate backup key. |

## 1. Prepare the keys

Provision a strong database password through your service's secret manager as
`NORNICDB_ENCRYPTION_PASSWORD`. The example uses the password provider. For a
managed installation key, see the [CMEK setup guide](../encryption/cmek-setup.md).
New password-protected stores require at least 16 bytes of input, but length
alone does not establish 256-bit entropy. Use a randomly generated, high-entropy
secret or an externally managed 32-byte master/KMS key. PBKDF2 derives the
32-byte AES key from the supplied password.
A password of the accepted minimum length does not establish 256 bits of
entropy. For a CNSA 2.0 deployment, provision a randomly generated 32-byte
master key through the external local-key provider or a managed KMS key.
For the local master-key provider, supply 32 random bytes as standard base64
or 64 hexadecimal characters. A literal 32-byte key must use the `raw:` prefix.
New stores reject unprefixed literals so a 24-byte key encoded as 32 base64
characters cannot be mistaken for a 32-byte literal. Existing stores retain
their historical unprefixed literal-key compatibility after authenticating the
wrapped data key.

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
  encryption_mode: encrypted
  encryption_suite: aes-256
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
`NORNICDB_ENCRYPTION_MODE=encrypted`,
`NORNICDB_ENCRYPTION_SUITE=aes-256`,
`NORNICDB_ENCRYPTION_PROVIDER=password`, `NORNICDB_WAL_AUTO_COMPACTION_ENABLED=true`,
`NORNICDB_RECOVERY_SNAPSHOT_ENCRYPTION_SUITE=xchacha20-poly1305`, and
`NORNICDB_BACKUP_ENCRYPTION_SUITE=xchacha20-poly1305`. The suite settings affect
new artifacts. They do not rewrite existing snapshots or backups.

The default `encryption_mode: auto` encrypts a new persistent store and requires
the external key. It reopens an existing plaintext store as plaintext without
an implicit migration. Set `encryption_mode: plaintext` (or the legacy
`encryption_enabled: false`) only when deliberately creating a plaintext store.
Memory-only stores need no encryption credential. The legacy
`encryption_enabled: true` setting still requires a credential. It does not
convert an existing plaintext Badger store; use a backed-up export into a new
encrypted data directory for that change. An explicit plaintext setting
cannot open an already encrypted store.

Shared databases are namespaces in the same physical root store. They share
its selected live cipher and key, WAL, and recovery snapshot settings; a per-database creation
option cannot give one shared namespace a separate physical key. New isolated
databases get their own key metadata and select their live-store mode with the
nonsecret `encryption` creation option (`aes-256`, `xchacha20-poly1305`, or
`plaintext`). They may
select `encryptionProvider`, `encryptionKeyURI`, `encryptionCredentialRef`, and
`recoverySnapshotEncryptionSuite` (`aes-256-gcm` or `xchacha20-poly1305`). The
actual password or KMS credentials must be supplied through the server's
external configuration; they are never stored in the database catalog. A
missing key or unsupported option makes creation fail. Existing isolated stores
without these options retain their previous installation-key behavior.
`encryptionKeyURI` selects an independent external key for an isolated store:
an AWS KMS key ID or ARN, an unversioned Azure Key Vault URL such as
`https://vault.vault.azure.net/keys/key`, or a GCP resource such as
`projects/p/locations/l/keyRings/r/cryptoKeys/k`. The local provider also
accepts a nonsecret key reference while using its externally supplied 32-byte
master key. A key reference with credentials, a query string, or an unsupported
version segment is rejected. Shared databases cannot override the root key.

For separate passwords or local 32-byte master keys per isolated database,
configure an operator-controlled allowlist outside the catalog:

```bash
export NORNICDB_ENCRYPTION_CREDENTIAL_REFS_JSON='{"tenant_a":"a-long-random-external-password","tenant_b":"raw:example-test-key-do-not-use-0002"}'
```

Replace both illustrative values with independently generated secret material.

Then use `encryptionCredentialRef: 'tenant_a'` with provider `password`, or
`encryptionCredentialRef: 'tenant_b'` with provider `local` in an isolated
`CREATE DATABASE ... OPTIONS` request. Only the reference name is persisted.
Unknown references fail before catalog publication and a missing reference
fails closed on reopen. Without a reference, isolated password/local stores
use the configured root credential with distinct per-store salts or wrapped
keys. Shared databases cannot select a separate credential reference. Keep
the allowlist in an external secret manager or protected process environment;
never put it in the NornicDB YAML catalog. Environment values can be exposed by
process inspection or diagnostic dumps, so use KMS or a protected service secret
source for production where available. NornicDB persists and reports only the
reference name, never the allowlist value.

The selected live cipher is recorded in a keyed `db.cipher` marker for each
new encrypted physical store. On reopen, a different configured cipher or an
altered marker stops startup. Older encrypted stores without this marker remain
AES-256. A missing marker on an existing XChaCha store is rejected using its
Badger key registry; switching a live store's cipher requires export into a
new store, not a config edit. Existing encrypted recovery snapshots and backups
retain their own formats. Keep the root `encryption_suite` setting with the
store: omitting it after choosing XChaCha selects the AES default and causes an
actionable mismatch on restart. Isolated database choices are retained as
nonsecret creation options in the catalog.

Native backup encryption remains a separate installation-level setting with an
independent 32-byte backup key. `backupEncryptionSuite` is not a per-database
creation option because the backup writer does not select it per database.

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
