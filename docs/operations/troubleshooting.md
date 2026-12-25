# Troubleshooting

**Common issues and solutions.**

## Quick Diagnostics

```bash
# Check if server is running
curl http://localhost:7474/health

# Check logs
docker logs nornicdb
# or
journalctl -u nornicdb -n 100

# Check resources
docker stats nornicdb
# or
htop
```

## Connection Issues

### Cannot Connect to Server

**Symptoms:**
- Connection refused
- Timeout

**Solutions:**

1. **Check if server is running:**
   ```bash
   curl http://localhost:7474/health
   ```

2. **Check bind address:**
   ```bash
   # Docker requires 0.0.0.0
   NORNICDB_ADDRESS=0.0.0.0
   ```

3. **Check ports:**
   ```bash
   netstat -tlnp | grep 7474
   ```

4. **Check firewall:**
   ```bash
   sudo ufw status
   sudo firewall-cmd --list-ports
   ```

### Connection Reset

**Symptoms:**
- Intermittent disconnects
- "Connection reset by peer"

**Solutions:**

1. **Check rate limiting:**
   ```bash
   # View rate limit hits
   curl http://localhost:7474/metrics | grep rate_limit
   ```

2. **Identify the component enforcing the limit.** Check upstream gateway and proxy logs before changing that component's request limits. The server configuration has no `rate_limiting` section.

## Authentication Issues

### 401 Unauthorized

**Symptoms:**
- All requests return 401

**Solutions:**

1. **Check token:**
   ```bash
   # Get new token
   curl -X POST http://localhost:7474/auth/token \
     -d "grant_type=password&username=admin&password=admin"
   ```

2. **Check auth is disabled (dev only):**
   ```bash
   NORNICDB_AUTH=none
   ```

3. **Check JWT secret:**
   ```bash
   # Must be at least 32 characters
   NORNICDB_AUTH_JWT_SECRET="your-32-character-secret-key-here"
   ```

### 403 Forbidden

**Symptoms:**
- Authenticated but access denied

**Solutions:**

1. **Check user role:**
   ```bash
   # User needs appropriate permissions (admin token required)
   curl -X PUT http://localhost:7474/auth/users/alice \
     -H "Authorization: Bearer $ADMIN_TOKEN" \
     -H "Content-Type: application/json" \
     -d '{"roles": ["editor"]}'
   ```

2. **Check endpoint permissions:**
   - With FGAC off, `/status` and `/metrics` require `read`; admin endpoints require `admin`.
   - With FGAC on, `/status` requires `dbms.service.status.read` and `/metrics` requires `dbms.service.metrics.read`. Other routes have [specific FGAC actions](../security/fine-grained-access-control.md#http-route-grants).

## Performance Issues

### Slow Queries

**Symptoms:**
- High latency
- Timeouts

**Solutions:**

1. **Enable query caching:**
   ```bash
   nornicdb serve --query-cache-size=5000
   ```

2. **Check query complexity:**
   ```cypher
   // Bad: Unbounded traversal
   MATCH (n)-[*]->(m) RETURN n, m
   
   // Good: Limited depth
   MATCH (n)-[*1..3]->(m) RETURN n, m LIMIT 100
   ```

3. **Add indexes:**
   ```cypher
   CREATE INDEX FOR (n:Person) ON (n.email)
   ```

4. **Enable parallel execution:**
   ```bash
   nornicdb serve --parallel=true
   ```

### Maximum query/content size (MCP + embeddings)

If you are using the MCP tools (`store`, `discover`, etc.):

- **HTTP request size**: MCP limits request bodies via `MaxRequestSize` (default **10MB**).
  - Applies to `/mcp`, `/mcp/tools/call`, and `/mcp/initialize`.
- **Embedding input limits**: the effective max “query size” for vector search is bounded by the embedding model context.
  - For **local GGUF embeddings**, long queries are **chunked** into embedding-safe pieces and searched across all chunks (results are fused), so vector search can still work with paragraph-sized queries.
- **Stored content**: large content is chunked for embeddings (default **8192 tokens per chunk** with 50-token overlap), but very large payloads will increase background embedding work.

### High Memory Usage

Inspect container `OOMKilled`, exit signal, cgroup usage/events, Go heap/RSS, native model use, and query concurrency. Exit 137 alone does not prove OOM; exit 143 means SIGTERM. Follow [memory accounting and limits](memory-management.md#diagnose-before-raising-caps) before changing budgets.

Use the [low-memory profile](low-memory-mode.md) to reduce configured storage caches and [transaction caps](transaction-memory-limits.md) to reject tracked growth. Neither is a hard RSS cap. Preserve WAL and snapshots: deleting recovery files is not a memory-management operation.

## Data Integrity / Recovery

### Server won't start until data is deleted (corruption after crash)

**Typical trigger:**
- Hard kills (OOM / `docker kill -9`), GPU/CGO segfaults, host power loss, or storage hiccups.

**What to do:**

1. **Do not delete your data directory.** Instead, back it up first.

2. **Use snapshot + WAL recovery (Neo4j-style “tx log recovery”)**

NornicDB maintains:
- **Snapshots** in `<dataDir>/snapshots/` (e.g., `snapshot-YYYYMMDD-HHMMSS.<nanoseconds>.json`)
- **WAL** in the complete `<dataDir>/wal/` directory, including sealed segments and metadata

**Corruption reconstruction**

The default uses corruption heuristics. Ordinary replay and reconstruction are distinct; see [durability and recovery](durability.md#startup-and-recovery). You can:
- **Disable**: `NORNICDB_AUTO_RECOVER_ON_CORRUPTION=false`
- **Force an attempt** (even if the open error message doesn’t match the corruption heuristics): `NORNICDB_AUTO_RECOVER_ON_CORRUPTION=true`

```bash
NORNICDB_AUTO_RECOVER_ON_CORRUPTION=true
```

The setting applies to the main store and each isolated database. A forced attempt still requires exclusive access and valid recovery artifacts. For an isolated database, keep its own snapshot, WAL and encryption credentials together. A missing or unusable snapshot leaves that database offline.

During reconstruction NornicDB checks the schema-capable recovery snapshot and journal boundary before moving the damaged store. It preserves the original files under a timestamped `.corrupted-` name, then restores the snapshot and replays later writes. Keep the entire preserved directory until you have verified the recovered data and schema.

**If snapshots stop after a read error**

A missing property-key mapping or an unreadable record can prevent compaction. The server retains the journal because omitting a record from the snapshot would lose data at the next rebuild. Limit writes, monitor free disk space and stop the server promptly. Preserve the entire directory, including the snapshots, complete journal and encryption metadata.

When a stored body fails to decode during a snapshot, the server leaves a `.snapshot-input-unreadable` hint in the snapshots directory. On restart it checks the source again. A healthy source clears the hint. Confirmed damage follows the same recovery settings as an open failure. Verify that the next snapshot succeeds and the journal resumes compaction.

If the first snapshot cannot be written or an earlier snapshot was lost, restore the missing verified snapshot and its matching journal, or restore a complete verified backup to a separate directory. Keep a pending upgrade marker in place and follow the [upgrade recovery procedure](recovery-format-compatibility.md). Never start an empty store with just a copied journal as a replacement for the original. Earlier writes, indexes and constraints may be missing even if replay succeeds.

### High CPU Usage

**Symptoms:**
- CPU at 100%
- Slow responses

**Solutions:**

1. **Limit parallel workers:**
   ```bash
   nornicdb serve --parallel-workers=2
   ```

2. **Check for expensive queries:**
   ```bash
   # Enable query logging
   nornicdb serve --log-queries
   ```

3. **Check embedding queue:**
   ```bash
   curl http://localhost:7474/status | jq .embeddings
   ```

## Data Issues

### Data Not Persisting

**Symptoms:**
- Data lost on restart

**Solutions:**

1. **Check volume mount:**
   ```bash
   docker inspect nornicdb | grep Mounts
   ```

2. **Check data directory:**
   ```bash
   ls -la /data
   ```

3. **Check disk space:**
   ```bash
   df -h
   ```

### Corrupted Data

**Symptoms:**
- Read errors
- Inconsistent results

**Solutions:**

1. **Restart with auto-recovery:**
   Ordinary startup replays accepted WAL commits. A qualifying corruption/open failure can trigger snapshot/WAL reconstruction and preserve the original directory as `<dataDir>.corrupted-<timestamp>`; this does not happen on every unclean shutdown. See [Feature Flags](../features/feature-flags.md#auto-recover-on-corruption) for details.

2. **Restore from backup:**
   Stop the server, replace the data directory with a backup, and start the server. Or, for embedded deployments, call `db.Restore(ctx, path)` from your application code.

3. **Rebuild search indexes:**
   ```bash
   curl -X POST http://localhost:7474/nornicdb/search/rebuild \
     -H "Authorization: Bearer $TOKEN"
   ```

## Embedding Issues

### Embeddings Not Generating

**Symptoms:**
- Nodes without embeddings
- Search not working

**Solutions:**

1. **Check embedding service:**
   ```bash
   curl http://localhost:11434/api/embed \
     -d '{"model":"mxbai-embed-large","input":"test"}'
   ```

2. **Check configuration:**
   ```bash
   NORNICDB_EMBEDDING_API_URL=http://ollama:11434
   NORNICDB_EMBEDDING_MODEL=mxbai-embed-large
   NORNICDB_EMBEDDING_PROVIDER=ollama
   ```

3. **Check pending queue:**
   ```bash
   curl http://localhost:7474/status | jq .embeddings.pending
   ```

4. **Trigger regeneration:**
   ```bash
   curl -X POST http://localhost:7474/nornicdb/embed/trigger?regenerate=true
   ```

## Docker Issues

### Container Won't Start

**Solutions:**

1. **Check logs:**
   ```bash
   docker logs nornicdb
   ```

2. **Check image:**
   ```bash
   docker pull timothyswt/nornicdb-arm64-metal:latest
   ```

3. **Check resources:**
   ```bash
   docker system df
   ```

### Permission Denied

**Solutions:**

1. **Fix volume permissions:**
   ```bash
   docker run --rm -v nornicdb-data:/data busybox chown -R 1000:1000 /data
   ```

2. **Run as root (not recommended):**
   ```yaml
   security_opt:
     - no-new-privileges:false
   ```

## Getting Help

### Collect Diagnostics

```bash
# System info
uname -a
docker version
go version

# NornicDB info
curl http://localhost:7474/status

# Logs
docker logs nornicdb > nornicdb.log 2>&1
```

### Log Locations

| Deployment | Location |
|------------|----------|
| Docker | `docker logs nornicdb` |
| Systemd | `journalctl -u nornicdb` |
| Binary | `./nornicdb.log` |

## See Also

- **[Monitoring](monitoring.md)** - Health monitoring
- **[Deployment](deployment.md)** - Deployment guide
- **[Scaling](scaling.md)** - Performance tuning
