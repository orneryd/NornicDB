# Encrypt and restore native backups

NornicDB can encrypt native backups as it writes them. Restore decrypts and
authenticates the backup into a new data directory. Use a server and admin CLI
build that both support the encrypted native backup format.

## Create an encrypted backup

Set `NORNICDB_BACKUP_ENCRYPTION_SUITE=xchacha20-poly1305` and provide
`NORNICDB_BACKUP_ENCRYPTION_KEY` in the **server** environment. The key must
decode from standard base64 to exactly 32 bytes. Restart the server after setting
the suite. See [Set up encryption on a fresh installation](fresh-install-encryption.md)
for key setup and the equivalent YAML.

Create a private backup directory on the server inside its permitted file roots.
From a client with an administrator bearer token in `TOKEN`, use your server's
HTTPS origin and trusted CA. See [Login (Get Token)](../compliance/rbac.md#login-get-token)
if you need to obtain a token. The path in the JSON body is on the server.

```bash
curl --fail-with-body --cacert /etc/nornicdb/ca.pem \
  -X POST https://db.example.com:7473/admin/backup \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  --data '{"path":"/var/lib/nornicdb/backups/nornicdb.native"}'
```

After the request succeeds, copy the completed backup to your backup destination
and retain the key separately. The option protects native single-store and
multi-store backup payloads. Physical store identifiers remain visible in
multi-store archives. Legacy JSON exports and individual Qdrant collection
snapshots are outside this setting.

## Decrypt and restore into a new directory

On the restore host, inject the **original backup key** as
`NORNICDB_BACKUP_ENCRYPTION_KEY`. The CLI detects the backup format, so the
restore host does not need the backup write suite set. Configure encryption for
the destination independently. For example, provision
`NORNICDB_ENCRYPTION_PASSWORD` for a destination configured with the password
provider. An archive from an encrypted store requires encryption settings for
the destination.

Use a destination directory that does not exist. The parent directory and the
backup file must be accessible to the admin CLI.

```bash
nornicdb-admin database restore /var/lib/nornicdb/backups/nornicdb.native \
  --config /etc/nornicdb/nornicdb.yaml \
  --data-dir /var/lib/nornicdb/restore-check
```

This command decrypts during restore. It publishes the destination after the
restore succeeds and does not produce a separate plaintext backup file. A
missing or wrong key, a modified encrypted stream, or an incomplete stream
fails the restore. The online `/admin/restore` endpoint sends encrypted native backups to
this offline workflow.

Use **v1.5.5 or later** to restore new encrypted multi-store backups. These
archives include a 32-byte authentication tag that covers the entire ZIP,
including its headers. Restore reads the archive once to verify that tag before
opening any store. Allow time for this additional sequential read.

The same CLI still reads older encrypted archives with the original backup
key. Those archives authenticate each store's contents but leave some ZIP
metadata, such as modification dates, unauthenticated. Take a new backup after
upgrading if you need that protection. Single-store and plaintext formats are
unchanged.

Start an isolated server using the restored directory and destination encryption
settings. Check representative queries and, for a multi-store backup, verify that
each expected database is accessible before sending traffic to the restored
instance.

## Retain the right key

Changing the backup key affects future backups. Keep the previous key for as
long as a backup written with it must remain restorable. Losing that key makes
those backups unreadable even if you still have the database password. For
legacy formats, scheduling, and retention, see [Backup and restore](backup-restore.md).
