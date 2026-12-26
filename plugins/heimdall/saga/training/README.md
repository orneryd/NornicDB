# Continued pretraining on Louise

Start with the verified SAGA 2.7B T64 checkpoint. The trainer reads its
packed ternary matrices directly with MLX grouped quantized matmuls and
keeps those matrices and embeddings frozen. It updates ELR parameters,
latent-attention weights, sparse expert weights, their T64 scales, and
the router. Training uses mixed loop budgets, straight-through rounding
for ternary weights and FP4 replay, a frozen-model retention loss, sparse
indexer supervision, and a router load-balancing loss.

Use the original WikiText Parquet splits from the Wikipedia experiment.
Do not use that experiment's `train.bin` and `val.bin`: those are encoded
with its 8K tokenizer. The trainer retokenizes the raw `text` column
with SAGA's verified 32K tokenizer. Provide the test split for a separate
evaluation of the final export and the frozen baseline.

On Louise, the existing `saga-ternary/.venv` provides MLX, NumPy and
Tokenizers, and the Wikipedia environment has PyArrow in `wiki/deps`.
The seed directory contains compatible `elr.bin` and `hybrid.bin`, such
as the native reference checkpoint from the private SAGA development
branch. To reproduce a short run:

```bash
root="$HOME/src/saga-ternary"
export PYTHONPATH="$root/wiki/deps"
"$root/.venv/bin/python" plugins/heimdall/saga/training/continue_mlx.py \
  --model "$root/public-saga" --init /path/to/seed \
  --train "$root/wiki/wiki-train.parquet" \
  --validation "$root/wiki/wiki-val.parquet" \
  --test "$root/wiki/wiki-test.parquet" \
  --out /path/to/candidate --steps 64 --length 96 --eval-windows 16
```

`--resume /path/to/candidate` restores the floating-point master weights,
AdamW moments, step count and sampler RNG; use a new `--out` directory.
The output also contains native `elr.bin` and `hybrid.bin` files,
`training.json`, and a raw vocabulary-logit parity probe. The Go runtime
does not load MLX master weights or optimizer state.

Verify an export before using it in Heimdall:

```bash
SAGA_MODEL=/path/to/verified-base SAGA_MLX_CHECKPOINT=/path/to/candidate \
  SAGA_METAL=1 CGO_ENABLED=1 go test -tags nolocalllm -count=1 -v \
  -run '^TestMLXExportCheckpoint$' ./plugins/heimdall/saga
```

Set `SAGA_VULKAN=1` with the Vulkan loader instead to verify the same
files on Radeon. The probe compares the raw language-model head rather
than the separate pre-existing dialogue adapter. MLX and native Go use
different floating-point reduction orders, so this probe checks bounded
logit drift and the greedy choice, not bitwise identity.

Wikipedia is the continuation corpus, not the application's persistent
memory store. For tool-policy fitting use the native
[`saga-data fit-architecture` trace/action format](../LOOPS.md).
Keep updated and private facts in the request-authorized database.

## Louise pilot

The warm start ran 2, then 24, then 64 gradient updates, for 7,760
sampled target tokens. The final Apple Silicon run evaluated 16
96-token windows from the separate WikiText test split. Mean next-token
loss was 3.454 for the frozen original model, 2.914 with one loop, and
2.909 with two loops. Three and four loops scored 2.920 and 2.909.
This is evidence that the warm-start training and native export work;
this small text-only pilot does not establish a reasoning gain from
additional loops or validate autonomous tool use.
