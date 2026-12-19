# Docker platform examples

For the shortest path from installation to a query, use the [quick start](../start.md). This page contains platform-specific Docker commands and optional embedding setup.

These examples run on your computer. Set a password before starting a container:

```bash
export NORNICDB_PASSWORD='replace-with-a-long-random-password'
export NORNICDB_JWT_SECRET='replace-with-at-least-32-random-characters'
export NORNICDB_ENCRYPTION_PASSWORD='replace-with-an-external-high-entropy-password'
```

The commands enable authentication explicitly with `NORNICDB_NO_AUTH=false`; Docker test images otherwise start in their intentional no-auth mode.
Setting `NORNICDB_ENCRYPTION_PASSWORD` opts these examples into encryption at rest.
Leave it unset for the default plaintext volume. Authentication is independent.

Authenticated containers listen on every interface inside Docker, so these examples use native TLS. For local testing, create a short-lived certificate for `localhost` before starting a container (use a trusted certificate in deployment):

```bash
mkdir -p nornicdb-tls
openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-384 -nodes \
  -keyout nornicdb-tls/server.key -out nornicdb-tls/server.crt -days 7 \
  -subj '/CN=localhost' -addext 'subjectAltName=DNS:localhost,IP:127.0.0.1'
chmod 600 nornicdb-tls/server.key
```

Keep the private key outside the data volume and do not commit it.

## Option 1: Docker (Recommended)

### Apple Silicon (Mac)

```bash
docker run -d \
  --name nornicdb \
  -p 127.0.0.1:7474:7474 \
  -p 127.0.0.1:7687:7687 \
  -v nornicdb-data:/data \
  -v "$PWD/nornicdb-tls:/tls:ro" \
  -e NORNICDB_ENCRYPTION_PASSWORD="${NORNICDB_ENCRYPTION_PASSWORD}" \
  -e NORNICDB_NO_AUTH=false \
  -e NORNICDB_AUTH="admin:${NORNICDB_PASSWORD}" \
  -e NORNICDB_AUTH_JWT_SECRET="${NORNICDB_JWT_SECRET}" \
  -e NORNICDB_CORS_ENABLED=false \
  -e NORNICDB_HTTPS_ENABLED=true \
  -e NORNICDB_HTTPS_PORT=7474 \
  -e NORNICDB_HTTP_TLS_CERT=/tls/server.crt \
  -e NORNICDB_HTTP_TLS_KEY=/tls/server.key \
  -e NORNICDB_BOLT_TLS_ENABLED=true \
  -e NORNICDB_BOLT_TLS_REQUIRE=true \
  -e NORNICDB_BOLT_TLS_CERT=/tls/server.crt \
  -e NORNICDB_BOLT_TLS_KEY=/tls/server.key \
  timothyswt/nornicdb-arm64-metal-bge:latest
```

### NVIDIA GPU (Linux)

```bash
docker run -d \
  --name nornicdb \
  --gpus all \
  -p 127.0.0.1:7474:7474 \
  -p 127.0.0.1:7687:7687 \
  -v nornicdb-data:/data \
  -v "$PWD/nornicdb-tls:/tls:ro" \
  -e NORNICDB_ENCRYPTION_PASSWORD="${NORNICDB_ENCRYPTION_PASSWORD}" \
  -e NORNICDB_NO_AUTH=false \
  -e NORNICDB_AUTH="admin:${NORNICDB_PASSWORD}" \
  -e NORNICDB_AUTH_JWT_SECRET="${NORNICDB_JWT_SECRET}" \
  -e NORNICDB_CORS_ENABLED=false \
  -e NORNICDB_HTTPS_ENABLED=true \
  -e NORNICDB_HTTPS_PORT=7474 \
  -e NORNICDB_HTTP_TLS_CERT=/tls/server.crt \
  -e NORNICDB_HTTP_TLS_KEY=/tls/server.key \
  -e NORNICDB_BOLT_TLS_ENABLED=true \
  -e NORNICDB_BOLT_TLS_REQUIRE=true \
  -e NORNICDB_BOLT_TLS_CERT=/tls/server.crt \
  -e NORNICDB_BOLT_TLS_KEY=/tls/server.key \
  timothyswt/nornicdb-amd64-cuda-bge:latest
```

### CPU Only (Windows/Linux)

```bash
docker run -d \
  --name nornicdb \
  -p 127.0.0.1:7474:7474 \
  -p 127.0.0.1:7687:7687 \
  -v nornicdb-data:/data \
  -v "$PWD/nornicdb-tls:/tls:ro" \
  -e NORNICDB_ENCRYPTION_PASSWORD="${NORNICDB_ENCRYPTION_PASSWORD}" \
  -e NORNICDB_NO_AUTH=false \
  -e NORNICDB_AUTH="admin:${NORNICDB_PASSWORD}" \
  -e NORNICDB_AUTH_JWT_SECRET="${NORNICDB_JWT_SECRET}" \
  -e NORNICDB_CORS_ENABLED=false \
  -e NORNICDB_HTTPS_ENABLED=true \
  -e NORNICDB_HTTPS_PORT=7474 \
  -e NORNICDB_HTTP_TLS_CERT=/tls/server.crt \
  -e NORNICDB_HTTP_TLS_KEY=/tls/server.key \
  -e NORNICDB_BOLT_TLS_ENABLED=true \
  -e NORNICDB_BOLT_TLS_REQUIRE=true \
  -e NORNICDB_BOLT_TLS_CERT=/tls/server.crt \
  -e NORNICDB_BOLT_TLS_KEY=/tls/server.key \
  timothyswt/nornicdb-amd64-cpu:latest
```

## Verify Installation

```bash
# Check container is running
docker ps

# Test HTTP API
curl --cacert nornicdb-tls/server.crt https://localhost:7474/health

# Test with a Neo4j-compatible Cypher HTTP request
curl --cacert nornicdb-tls/server.crt -u "admin:${NORNICDB_PASSWORD}" -X POST https://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"CREATE (n:Person {name: \"Alice\"}) RETURN n"}]}'
```

## Access NornicDB

- **HTTP API:** https://localhost:7474
- **Bolt Protocol:** bolt+s://localhost:7687
- **Health Check:** https://localhost:7474/health

## Try Your First Query

NornicDB's Cypher-over-HTTP flow follows the Neo4j transaction endpoint shape.

```bash
# Create a node
curl --cacert nornicdb-tls/server.crt -u "admin:${NORNICDB_PASSWORD}" -X POST https://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"CREATE (n:Person {name: \"Alice\", age: 30}) RETURN n"}]}'

# Query nodes
curl --cacert nornicdb-tls/server.crt -u "admin:${NORNICDB_PASSWORD}" -X POST https://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"MATCH (n:Person) RETURN n.name, n.age"}]}'

# Create a relationship in one request
curl --cacert nornicdb-tls/server.crt -u "admin:${NORNICDB_PASSWORD}" -X POST https://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"MERGE (a:Person {name: \"Alice\"}) MERGE (b:Person {name: \"Bob\"}) MERGE (a)-[:KNOWS]->(b) RETURN a, b"}]}'
```

## Enable Semantic Search (Optional)

For embedding-powered search:

```bash
# Stop current container
docker stop nornicdb
docker rm nornicdb

# Start with Ollama for embeddings
docker run -d \
  --name nornicdb \
  -p 127.0.0.1:7474:7474 \
  -p 127.0.0.1:7687:7687 \
  -v nornicdb-data:/data \
  -v "$PWD/nornicdb-tls:/tls:ro" \
  -e NORNICDB_ENCRYPTION_PASSWORD="${NORNICDB_ENCRYPTION_PASSWORD}" \
  -e NORNICDB_NO_AUTH=false \
  -e NORNICDB_AUTH="admin:${NORNICDB_PASSWORD}" \
  -e NORNICDB_AUTH_JWT_SECRET="${NORNICDB_JWT_SECRET}" \
  -e NORNICDB_CORS_ENABLED=false \
  -e NORNICDB_HTTPS_ENABLED=true \
  -e NORNICDB_HTTPS_PORT=7474 \
  -e NORNICDB_HTTP_TLS_CERT=/tls/server.crt \
  -e NORNICDB_HTTP_TLS_KEY=/tls/server.key \
  -e NORNICDB_BOLT_TLS_ENABLED=true \
  -e NORNICDB_BOLT_TLS_REQUIRE=true \
  -e NORNICDB_BOLT_TLS_CERT=/tls/server.crt \
  -e NORNICDB_BOLT_TLS_KEY=/tls/server.key \
  -e NORNICDB_EMBEDDING_ENABLED=true \
  -e NORNICDB_EMBEDDING_PROVIDER=ollama \
  -e NORNICDB_EMBEDDING_MODEL=mxbai-embed-large \
  timothyswt/nornicdb-arm64-metal-bge:latest

# Or use docker-compose with Ollama
cat > docker-compose.yml << EOF
version: '3.8'
services:
  ollama:
    image: ollama/ollama:latest
    ports:
      - "11434:11434"
    volumes:
      - ollama-data:/root/.ollama

  nornicdb:
    image: timothyswt/nornicdb-arm64-metal-bge:latest
    depends_on:
      - ollama
    ports:
      - "127.0.0.1:7474:7474"
      - "127.0.0.1:7687:7687"
    volumes:
      - nornicdb-data:/data
      - ./nornicdb-tls:/tls:ro
    environment:
      - NORNICDB_NO_AUTH=false
      - NORNICDB_AUTH=admin:${NORNICDB_PASSWORD}
      - NORNICDB_AUTH_JWT_SECRET=${NORNICDB_JWT_SECRET}
      - NORNICDB_CORS_ENABLED=false
      - NORNICDB_HTTPS_ENABLED=true
      - NORNICDB_HTTPS_PORT=7474
      - NORNICDB_HTTP_TLS_CERT=/tls/server.crt
      - NORNICDB_HTTP_TLS_KEY=/tls/server.key
      - NORNICDB_BOLT_TLS_ENABLED=true
      - NORNICDB_BOLT_TLS_REQUIRE=true
      - NORNICDB_BOLT_TLS_CERT=/tls/server.crt
      - NORNICDB_BOLT_TLS_KEY=/tls/server.key
      - NORNICDB_ENCRYPTION_PASSWORD=${NORNICDB_ENCRYPTION_PASSWORD}
      - NORNICDB_EMBEDDING_ENABLED=true
      - NORNICDB_EMBEDDING_PROVIDER=ollama
      - NORNICDB_EMBEDDING_API_URL=http://ollama:11434
      - NORNICDB_EMBEDDING_MODEL=mxbai-embed-large

volumes:
  ollama-data:
  nornicdb-data:
EOF

docker-compose up -d
```

## Common CLI Commands

```bash
# View logs
docker logs nornicdb

# Follow logs
docker logs -f nornicdb

# Access container shell
docker exec -it nornicdb sh

# Stop container
docker stop nornicdb

# Start container
docker start nornicdb

# Remove container
docker rm nornicdb

# Backup data
docker run --rm \
  -v nornicdb-data:/data \
  -v $(pwd):/backup \
  alpine tar czf /backup/nornicdb-backup-$(date +%Y%m%d).tar.gz -C /data .
```

## Testing

```bash
# Run basic functionality tests
curl --cacert nornicdb-tls/server.crt -u "admin:${NORNICDB_PASSWORD}" -X POST https://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"RETURN 1 as test"}]}'

# Test Bolt connection (requires nc command)
nc -z localhost 7687 && echo "Bolt port open" || echo "Bolt port closed"

# Performance test
time curl --cacert nornicdb-tls/server.crt -u "admin:${NORNICDB_PASSWORD}" -X POST https://localhost:7474/db/nornic/tx/commit \
  -H "Content-Type: application/json" \
  -d '{"statements":[{"statement":"MATCH (n) RETURN count(n)"}]}'
```

## Stopping NornicDB

```bash
# Graceful stop
docker stop nornicdb

# Remove container (keeps data)
docker rm nornicdb

# Remove data volume (deletes all data)
docker volume rm nornicdb-data
```

## Troubleshooting

### Container Won't Start

```bash
# Check logs
docker logs nornicdb

# Check if ports are available
lsof -i :7474
lsof -i :7687

# Check Docker resources
docker system df
```

### Connection Issues

```bash
# Verify container is running
docker ps

# Check network connectivity
docker network ls
docker network inspect bridge

# Test from inside container
docker exec -it nornicdb curl --cacert /tls/server.crt https://localhost:7474/health
```

### GPU Not Working

```bash
# Check GPU availability (NVIDIA)
docker run --rm --gpus all nvidia/cuda:11.8-base-ubuntu20.04 nvidia-smi

# Check Metal support (macOS)
docker run --rm timothyswt/nornicdb-arm64-metal-bge:latest \
  /bin/sh -c "system_profiler SPDisplaysDataType | grep Metal"
```

### Out of Memory

NornicDB uses ~1GB RAM by default. Enable low memory mode:

```bash
docker run -d \
  --name nornicdb \
  -p 127.0.0.1:7474:7474 \
  -p 127.0.0.1:7687:7687 \
  -v nornicdb-data:/data \
  -e NORNICDB_ENCRYPTION_PASSWORD="${NORNICDB_ENCRYPTION_PASSWORD}" \
  -e NORNICDB_LOW_MEMORY=true \
  timothyswt/nornicdb-arm64-metal-bge:latest
```

## Next Steps

- **[Docker Deployment Guide](./docker-deployment.md)** - Production deployment with Docker
- **[Operations Guide](../operations/README.md)** - Production operations and monitoring
- **[Cypher Query Language](../user-guides/cypher-queries.md)** - Learn the query language
- **[API Documentation](../api-reference/README.md)** - REST and compatibility reference
- **[Performance Tuning](../performance/README.md)** - Optimize your setup

> Search defaults: BM25 fulltext and vector ANN indexes are both **enabled** and built **at startup** for every database — today's behaviour. Multi-tenant or memory-constrained deployments can defer index builds with `--search-bm25-warming=lazy` / `--search-vector-warming=lazy` or disable indexes entirely per-database. See [Per-Database Search Index Flags](../operations/configuration.md#per-database-search-index-control).

---

**Need help?** → **[Troubleshooting Guide](../operations/troubleshooting.md)**
**Production ready?** → **[Docker Deployment Guide](./docker-deployment.md)**
