# Recurrent passes and in-loop consultation

This package implements the pretrained SAGA 2.7B HGRNBit gated recurrence:
32 layers of width 2560, packed T64 ternary projections, 2,048 positions and
no attention KV cache. It is not a DeepSeek-style compressed-MoE attention
model. `Options.ProblemExperts` and `Options.ScienceExperts` swap a final-layer
ternary down projection per request; they are not sparse MoE routing.

## Recurrent depth

`Options.Loops` runs 1..4 passes through all 32 blocks for each token (0 selects
1). Passes after the first re-inject the token embedding before traversing the
same blocks. The released checkpoint was trained with one pass; values above 1
are an untrained recurrent-depth ablation. With no loop hook, the default
`Loops: 0` path is unchanged.

`GenerateWithLoopHook` and `GenerateWithHooks` attach a request-scoped
`LoopHook` for one generation. `GenerateWithHooks` combines the existing
before-token `Hook` with the in-loop `LoopHook`.

## In-loop hook contract

`LoopHook` is called under the generator admission gate before each pass for a
token classified as unknown or untrained:

- `Unknown`: token id 0 (`<unk>`) or an invalid/out-of-range id.
- `Untrained`: byte-fallback ids 3..258, or a token id for which
  `Options.UntrainedToken(id)` returns true.

BOS (1) and EOS (2) are never flagged. Normal text falls back to byte tokens
when no BPE piece matches, so rare or out-of-vocabulary text can trigger the
hook. All pretrained embedding rows are nonzero (byte-fallback rows have norms
around 0.35 versus a median near 4.9), so zero-norm detection is not used.

The event carries `Step` (0-based token position including prompt tokens),
`Loop` (0-based pass), `Loops`, `Token`, `Piece`, `Unknown` and `Untrained`.
The hook runs for prompt tokens as well as generated tokens, once per pass,
so `Loops: 2` produces two calls for a flagged token.

A `LoopDecision` injects authorized knowledge into the residual stream before
that pass:

- `Knowledge` is tokenized after BOS (at most 512 bytes and 64 tokens). Its
  mean token embedding is added with `Weight` (0 selects 1; finite,
  `|Weight| <= 8`).
- `Delta` is an optional width-2560 additive vector with finite values and L2
  norm at most 32.

Invalid decisions, non-finite values, hook errors and cancellation fail closed
and discard buffered output. The hook must not reenter the generator. Any
loop hook disables batched prompt prefill so every token position is visited;
a hook that performs remote database I/O therefore holds the generator gate
for the duration of that I/O. Authorize and bound the lookup in the host, keep
results small, and never execute generated text.

Minimal host wiring:

```go
hook := func(ctx context.Context, e saga.LoopEvent) (saga.LoopDecision, error) {
    // The host checks tenant/read privileges, runs a bounded query and
    // verifies the returned fact before exposing it to the model.
    text, err := authorizedLookup(ctx, e)
    if err != nil {
        return saga.LoopDecision{}, err
    }
    return saga.LoopDecision{Knowledge: text}, nil
}
reply, err := p.GenerateWithLoopHook(ctx, question, params, hook)
```

The hook is inference-time knowledge injection; it does not train the model
or establish that retrieved text answers the question.

## Verification

From a NornicDB checkout on `research/saga-development`:

```bash
CGO_ENABLED=0 go test -count=1 -run 'TestLoop' ./plugins/heimdall/saga -v
CGO_ENABLED=0 SAGA_MODEL=/path/to/SAGA-Heimdall go test -count=1 ./plugins/heimdall/saga
CGO_ENABLED=0 SAGA_MODEL=/path/to/SAGA-Heimdall go test -count=1 -run '^(TestLoopsCheckpoint|TestLoopHookCheckpoint|TestLoopsBackendParity)$' ./plugins/heimdall/saga -v
```

Set `SAGA_VULKAN=1` on Vulkan or `SAGA_METAL=1` on macOS (with
`CGO_ENABLED=1 -tags nolocalllm`) for the parity test. On the Radeon
workstation the test binary runs through the private loader and ICD, for
example:

```bash
driver=$HOME/radeon-embedding/native
sudo -n -u tj -g render env SAGA_MODEL="$PWD/SAGA-Heimdall" SAGA_VULKAN=1 \
  VK_DRIVER_FILES="$driver/radeon-local-icd.json" \
  "$driver/lib/ld-linux-x86-64.so.2" --library-path "$driver/lib" \
  /tmp/saga-loop-test -test.v \
  -test.run '^(TestLoopsCheckpoint|TestLoopHookCheckpoint|TestLoopsBackendParity)$'
```
