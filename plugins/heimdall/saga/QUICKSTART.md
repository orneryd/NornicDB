# Run the SAGA 0.1.0 Heimdall pilot

Run SAGA locally in the native Go Heimdall provider. This example starts
NornicDB on your machine, stores a sample reading, and asks SAGA to look it up.

You need Go 1.27.4 or later, Git, the [Hugging Face CLI](https://huggingface.co/docs/huggingface_hub/guides/cli),
`curl`, and `openssl`. The weights are about 1 GB and are public; no Hugging
Face login is needed. The CPU option needs no GPU setup. For a GPU, use Metal
on Apple Silicon with Xcode Command Line Tools, or Linux with a working
Vulkan loader and a compute-capable Vulkan driver.

## 1. Download the weights and build NornicDB

Run these commands in a terminal:

```bash
mkdir saga-pilot
cd saga-pilot
hf download OrneryD/SAGA \
  'mmfree/paper.json' 'mmfree/paper.t64' 'mmfree/paper.npz' 'mmfree/tokenizer.json' \
  'access/selector.npz' 'access/dialog.npz' 'access/user.npz' \
  'pilot/elr.bin' 'pilot/hybrid.bin' 'pilot/SHA256SUMS' 'pilot/source-revision.txt' \
  --local-dir weights
(cd weights && shasum -a 256 -c pilot/SHA256SUMS)

git init -q source
git -C source fetch --depth 1 https://github.com/orneryd/NornicDB.git \
  "$(cat weights/pilot/source-revision.txt)"
git -C source checkout --detach FETCH_HEAD

# Linux CPU or Vulkan (also works for CPU on macOS):
(cd source && CGO_ENABLED=0 go build -tags 'noui nolocalllm' -o ../nornicdb ./cmd/nornicdb)
```

On Linux, use `sha256sum -c pilot/SHA256SUMS` if `shasum` is unavailable.
Check that every entry reports `OK` before continuing. For Metal, replace the
build command with:

```bash
(cd source && CGO_ENABLED=1 go build -tags 'noui nolocalllm' -o ../nornicdb ./cmd/nornicdb)
```

## 2. Start the local server

Still in `saga-pilot`, run:

```bash
cat > saga.json <<'EOF'
{
  "Directory": "weights",
  "ELRWeights": "weights/pilot/elr.bin",
  "HybridWeights": "weights/pilot/hybrid.bin",
  "Loops": 2,
  "LoopCache": "per_loop",
  "Metal": false,
  "Vulkan": false,
  "ReadingDatabase": "nornic"
}
EOF
```

This selects CPU. For Metal or Vulkan, change the corresponding `false` to
`true`; select only one. Leave drafting off for this checkpoint.

To supply definitions for unfamiliar terms, see the optional
[glossary ingest and lookup contract](GLOSSARY.md).
See [verified destination lookup](APPROVAL.md) for the optional inline
approval route.
See [verified crate totals](QUANTITY.md) for the optional inline
two-record calculation through Lean.

```bash
# Keep these keys with this local database so you can restart it.
if [ ! -f local-keys.env ]; then
  (umask 077
   printf 'NORNICDB_ENCRYPTION_PASSWORD=%s\nNORNICDB_AUTH_JWT_SECRET=%s\n' \
     "$(openssl rand -hex 32)" "$(openssl rand -hex 32)" > local-keys.env)
fi

# Use a separate config so an existing NornicDB setup does not affect the pilot.
printf '{}\n' > pilot-nornicdb.yaml

(
  set -a
  . ./local-keys.env
  set +a
  export NORNICDB_AUTH='admin:SAGA-local-demo-123!'
  export NORNICDB_BOLT_ENABLED=false NORNICDB_EMBEDDING_ENABLED=false
  export NORNICDB_TELEMETRY_ENABLED=false NORNICDB_TELEMETRY_LISTEN=127.0.0.1:0
  export NORNICDB_HEIMDALL_ENABLED=true NORNICDB_HEIMDALL_PROVIDER=saga
  export NORNICDB_HEIMDALL_SAGA_CONFIG="$PWD/saga.json"
  export NORNICDB_HEIMDALL_MAX_TOKENS=32
  ./nornicdb --config "$PWD/pilot-nornicdb.yaml" serve \
    --headless --address 127.0.0.1 --http-port 27474 --data-dir "$PWD/data"
)
```

Keep the server terminal open. Wait for the log line `Heimdall using saga`
before sending a chat request. If port `27474` is in use, choose another
port in the start command and both requests. The example credentials are
for this loopback-only demo.

## 3. Ask Heimdall about a database record

In a second terminal:

```bash
curl --fail-with-body -sS -u 'admin:SAGA-local-demo-123!' \
  -H 'Content-Type: application/json' \
  --data '{"statements":[{"statement":"MERGE (n:Reading {name: \"Velmora\"}) SET n.value = \"violet\""}]}' \
  http://127.0.0.1:27474/db/nornic/tx/commit

curl --fail-with-body -sS -u 'admin:SAGA-local-demo-123!' \
  -H 'Content-Type: application/json' \
  --data '{"messages":[{"role":"user","content":"What state is Velmora in right now?"}],"stream":false}' \
  http://127.0.0.1:27474/api/bifrost/chat/completions
```

Look for `violet` under `choices[0].message.content`. To see that the answer
comes from NornicDB, run the first request again with `amber` in place of
`violet`, then repeat the chat request. The reply should now be `amber`.
Stop the server with `Ctrl+C`.

The pilot verifies this read pattern and supports native text generation;
it does not establish general reasoning quality or arbitrary database
retrieval. For the architecture and consultation options, see
[LOOPS.md](LOOPS.md).
