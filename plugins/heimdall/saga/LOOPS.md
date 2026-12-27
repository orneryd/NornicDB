# Recurrent passes and in-loop consultation

For a copy-and-paste setup with the public pilot weights, see
[Quickstart](QUICKSTART.md).

## Loadable Heimdall provider

Build the NornicDB host and SAGA shared object from the same source revision,
Go toolchain, architecture, and build tags. On Linux or macOS:

```bash
CGO_ENABLED=1 go build -tags 'noui nolocalllm' -o ./nornicdb ./cmd/nornicdb
CGO_ENABLED=1 go build -tags 'noui nolocalllm' -buildmode=plugin -o ./saga.so \
  ./plugins/heimdall/plugin-src/saga/saga_plugin.go
export NORNICDB_HEIMDALL_SAGA_PLUGIN="$PWD/saga.so"
```

Start the host with `NORNICDB_HEIMDALL_PROVIDER=saga` and the same model
configuration as the quickstart. The host opens the configured shared object
and passes its authorization-aware database router to the plugin. The
shared object belongs outside the generic plugins directory: its entry point
constructs the inference backend and plugin together. Leave the environment
variable unset to use the built-in provider.

The optional [Lean arithmetic subsystem](arithmetic/README.md) evaluates
integer formulas inside this same process and exports checked proof-step
examples for offline training.

The default checkpoint is the pretrained SAGA 2.7B HGRNBit gated recurrence:
32 layers of width 2560, packed T64 ternary projections, 2,048 positions and
no attention KV cache. It is not a transformer or a DeepSeek-style
compressed-MoE attention model. `Options.ProblemExperts` and
`Options.ScienceExperts` swap a final-layer ternary down projection per
request. The development sidecars below add token-level sparse MoE, latent
attention and learned loop conditioning to the frozen backbone.

## ELR and compressed MoE sidecars

Pass `ELRWeights` and `HybridWeights` to `saga.New` or `saga.Open`. Both
sidecars are optional and can be used independently:

```go
plugin, err := saga.New(ctx, saga.Options{
    Directory:     modelDir,
    ELRWeights:    filepath.Join(fitDir, "elr.bin"),
    HybridWeights: filepath.Join(fitDir, "hybrid.bin"),
    Loops:         2,
    Vulkan:        true, // use Metal: true on macOS
})
```

For the NornicDB server, set `NORNICDB_HEIMDALL_ENABLED=true`,
`NORNICDB_HEIMDALL_PROVIDER=saga`, and
`NORNICDB_HEIMDALL_SAGA_CONFIG=/path/to/saga.json`. The file uses the
Go option names; relative paths are resolved against the file's directory:

```json
{
  "Directory": "base-checkpoint",
  "ELRWeights": "candidate/elr.bin",
  "HybridWeights": "candidate/hybrid.bin",
  "Loops": 2,
  "LoopCache": "per_loop",
  "Vulkan": true
}
```

Use `"Metal": true` instead on macOS. The server uses its own database
router for `LoopQuery` and `LoopDatabaseName`; the JSON cannot supply a
router. Without database consultation configured, the model does not
issue loop lookups. For consultation, the same request authorization
applies to the action-classification, tool-result and generative paths.
See [recurrent evidence conditioning](EVIDENCE.md) for the first field-binding
experiment and its controls.

### Isolating retrieval experiments

For an isolated experiment, use a fresh host and data directory. Set both
`NORNICDB_PLUGINS_DIR` and `NORNICDB_HEIMDALL_PLUGINS_DIR` to separate empty
directories before starting the server. Set `NORNICDB_HEIMDALL_SAGA_PLUGIN`
to the absolute path of `saga.so` outside those directories. This prevents
discovery of the coding agent, whose `PrePrompt` hook invokes graph search.
The Python helper `experiment_isolation.isolate(env, run)` creates these
directories under a fresh `pathlib.Path` and sets the two environment keys.

For a model-only control omit `ReadingDatabase`, `LoopQuery`, `GlossaryDatabase`
and `ArithmeticLibrary`. Enable only the operation being measured for each
other arm. Keep the host's standard system prompt constant. For stateless
`/api/bifrost/chat/completions` tool rounds, include any experiment-supplied
evidence in the same user message as the question. Earlier assistant messages
are not forwarded by this route. Keep expected answers outside the request.

Audit the captured host log before accepting results. For example, for ten
authenticated non-tool chat requests:

```sh
python3 plugins/heimdall/saga/experiment_isolation.py server.log --requests 10
```

The check requires one SAGA host startup, one loaded plugin, and a distinct
zero-hook record for each request. It rejects logged tool calls and Watcher
activity. It does not count database reads inside SAGA (such as the glossary)
or queries executed by an external evaluation harness. Record those controls
separately. Do not use this check for experiments intentionally executing tools.

### Loop weights

* `ELRWeights` applies the adaptive-delta update starting from `s₀ = h_in`,
  with `2 h_in` entering the first recurrent pass. A sinusoidal MLP over
  progress and budget produces FiLM input scale/shift, gated low-rank
  adapters, and residual scales for both sublayers in each recurrent and
  output layer. It drives entry modulation after the first pass and scales
  the adaptive-delta exit. It is mutually exclusive with additive `LoopWeights`.
* `HybridWeights` adds compressed multi-head latent attention at layers
  6–7, 22–23 and 30–31 (zero-based). Each layer has its own 32-token local
  window. The first layer of each pair pools evicted latents four at a
  time, stores block-scaled E2M1 FP4 global latents, and selects up to 16
  compressed entries for both layers. The reader uses its own main queries
  and private window. At most 51 entries are expanded per attention call.
  Both loop cache modes retain their commit semantics. When a matching
  fixed public prefix exceeds 32 tokens, its in-memory prefix cache keeps
  compressed global latents and replays only the last 32 prefix tokens to
  reconstruct private windows. Early replay positions see a truncated
  window, so reconstruction is approximate. `PublicContext` lets an
  operator prepend a fixed public prefix long enough to use this path.
  Requests with database hooks never reuse a prefix.
  This is a CSA2-inspired branch without distributed CED or SSD caching.
* Each pair's second layer adds a top-2-of-4 SwiGLU ternary expert residual
  alongside the original shared MLP; `ExpertTop: 1` is the top-1 control.
  Hybrid projections use the selected backend's packed T64 path. Routing,
  attention reduction, and cache management run in Go on the host.
  On Metal, the ordinary layer spans run in one command buffer with
  device-side recurrence, FiLM and SwiGLU. At hybrid layers, the shared
  sublayers run on Metal while attention and routing retain their host
  boundaries. The dense ELR gate uses Accelerate on the host.
* `LoopDraft: 2` proposes two tokens with one loop of the same checkpoint
  and verifies a target block on a private sequence fork. A rejected
  suffix never becomes target state. With `per_loop`, verification visits
  layers in order across the block and batches the non-hybrid T64
  projections on Metal and Vulkan. The dependent hybrid pairs remain
  token-ordered. `last_loop` also batches vocabulary projection but
  advances recurrent state in token order. Decoding continues directly after
  the first disagreement. Hooked requests decode directly. Leave drafting
  disabled unless it improves throughput on your checkpoint and workload.
* Set `RouteConsultMargin` with the authorized loop database options to
  consult before a close top-two router decision. This event carries
  `Routing: true`; the retrieved residual is applied before rescoring.
  The unknown/untrained-token hook keeps the same authorization and
  fail-closed behavior.

### Fit the development sidecars

The CPU reference fitter freezes the verified backbone and searches
continuous ELR/router parameters and packed ternary codes through the
native forward pass. It samples loop budgets 1–4, retains the best tuning
candidate, and measures paired top-1, single-loop and no-hook controls.
It is a small-scale coordinate search; it does not perform distributed
mixed-depth backpropagation or full-backbone training.

Use reviewed JSONL traces with disjoint `train` and `tune` prompts:

```json
{"split":"train","prompt":"Use a tool to count Beacon nodes now.","kind":"tool","action":"count"}
{"split":"tune","prompt":"There are two notebooks. Find mine.","kind":"clarify","trace":"What color is your notebook?","observation":"Two records share the same name."}
```

`kind` is `query`, `tool`, `reason` or `clarify`. A `query` or `tool`
row can specify a bindable `action` instead of a `trace`. These rows score
the same pooled policy head used by live Heimdall tool selection. Trace
rows supervise generation instead. An optional synthetic
`observation` is injected during consultation and is never a target. Review
the traces for tool intent, intermediate reasoning or clarification; leave
direct scientific answers and verdicts out of supervised text. The loader
validates the entire input before fitting; `-skip-malformed` excludes
invalid rows and reports their line numbers. Existing labeled reasoning
data is not used by default. Fitting does not execute tools; live
authorization and argument binding stay with Heimdall.

```bash
CGO_ENABLED=0 go build -o ./saga-data ./plugins/heimdall/saga/cmd/saga-data
./saga-data fit-architecture -model "$SAGA_MODEL" -examples reviewed-traces.jsonl \
  -out candidate -steps 8 -report candidate-report.json
```

The run publishes `candidate/elr.bin` and `candidate/hybrid.bin` together.
Use `-init candidate` and a new `-out` path to keep fitting. To verify,
run `TestArchitectureCheckpoint` with `SAGA_MODEL` and the GPU environment
as below. `TestLatentCacheSharingAndBound` tests FP4 global history and the
attention bound. `TestArchitectureReplayCheckpoint` exercises GPU prefill
and replay of a prefix that extends beyond the sliding window.
`SAGA_ARCH_PROFILE=1` with `TestArchitectureThroughput` compares 32 steady
decode steps against the original one-pass path, excluding load and prefill.
Set `SAGA_MLX_CHECKPOINT` to the directory containing the trained sidecars
to measure the pilot rather than the seeded test weights:

```bash
# Apple Silicon
SAGA_ARCH_PROFILE=1 SAGA_METAL=1 SAGA_MODEL=/path/to/weights \
  SAGA_MLX_CHECKPOINT=/path/to/weights/pilot \
  CGO_ENABLED=1 go test -tags nolocalllm -count=1 -v ./plugins/heimdall/saga \
  -run '^TestArchitectureThroughput$'

# Linux with a Vulkan loader and compute driver
SAGA_ARCH_PROFILE=1 SAGA_VULKAN=1 SAGA_MODEL=/path/to/weights \
  SAGA_MLX_CHECKPOINT=/path/to/weights/pilot \
  CGO_ENABLED=0 go test -count=1 -v ./plugins/heimdall/saga \
  -run '^TestArchitectureThroughput$'
```

The Metal T64 and vocabulary projections reuse each packed activation tile
across two output rows per SIMD group, an approach also used in
[llama.cpp's quantized Metal matrix-vector kernels](https://github.com/ggml-org/llama.cpp/blob/9835ebd03ce75497e8c6ab04397d1ef4a5c47ebe/ggml/src/ggml-metal/kernels/mul_mv.metal).
Metal rearranges the loaded T64 weights into nonzero and negative bit masks
and computes the signed dot products exactly using population counts. The
checkpoint format is unchanged.
The three recurrent input projections share a dispatch. The hybrid query
and latent projections also dispatch together, as do pairs of selected
expert gate and down projections. On Metal, the backbone attention and the
hybrid query/KV pair record into one command buffer, eliminating eight
separate submissions per two-loop token. Vulkan reuses recorded projection
commands, packs directly into mapped input buffers, and uses integer
bit-plane kernels on devices with the required compute subgroup features.
On Vulkan devices with FP64 and the necessary float controls, the shared
MLP keeps its gate, SwiGLU, normalization and down projection on the GPU.
The recurrent attention block also keeps the forget, input, and gate
projections on the GPU through normalization, the recurrent update, and
the output projection. Both fused paths now accept the unquantized
activation and generate the projection bitplanes on the device. Input
rounding participates in the same fallback check as the recurrent state.
Each fused sublayer needs one submission instead
of two, and only the final projection and (for attention) the updated
state return to the host. If a rounding interval crosses a float32
boundary, the host-normalized reference runs from the original state.
Devices without the required features use that same reference path.
Vulkan can run the dense ELR gate on the GPU using the same ordered FMA
reduction as the x86 SIMD reference. It stores the matrix in FP16 only if
every weight round-trips exactly, and always accumulates in FP32. The host
path remains available when the device lacks the required float controls
or device-local storage. On AVX hosts, the Vulkan FiLM path also packs eight
output rows per vector, keeping each row's float32 accumulation order.
The grouped host projections share one RMS denominator and
quantize directly into their batch buffer. Host FiLM accumulates its
low-rank projections in the original order without allocating intermediate
vectors. A small exponential table accelerates the host sigmoid, falling
back to `math.Exp` if the error interval crosses a float32 rounding boundary.
Attention reduction, expert selection, and authorization checks run in Go
on both devices.

### Trained two-loop decode with fused Vulkan spans and buffer reuse

Vulkan records contiguous backbone layers up to each hybrid boundary. The
span reads FiLM weights and per-pass conditions from device memory, and
keeps the residual and recurrent updates in scratch until the final
rounding check. An ambiguous result leaves the host state untouched and
replays the span through the existing layer path. The FiLM down projection
packs weights by activation index to give neighboring lanes contiguous
reads without changing any row's accumulation order.
On the trained two-loop path, four successful spans cover 40 layers and
replace up to 80 staged sublayer submissions with four span submissions.

Both backends reuse the vocabulary input and read the mapped output
directly during greedy generation. The exact verifier still owns the
logit rows it retains. Reusing layer normalization and Metal's hybrid
projection staging further reduces Go allocations.

| Hardware | Decode before → after (tokens/s) | Go allocation before → after (MB/token) | Go allocations/token |
|---|---:|---:|---:|
| Radeon VII, Vulkan | 25.15 → 28.26 | 2.65 → 0.70 | 2,435 → 1,018 |
| Apple M2 Max, Metal | 49.48 → 49.59 | 1.00 → 0.49 | 115 → 69 |

These are medians of five interleaved 32-step runs per build against
`2732ec8d4`, using the same trained sidecars, one stream, and drafting off.
Select `-run '^TestArchitectureThroughput$/ELR_and_hybrid$'` in the commands
above to reproduce the workload. The updated test reports Go allocation
counters for the timed decode interval. These measure allocation volume,
not GC pause time. Model loading and prefill are excluded; aggregate
throughput was not measured. Metal's decode difference is within run-to-run
variation.

`TestVulkanOrdinarySpanParity` compares the residual and each recurrent
state against the staged path on trained weights. The Radeon run matched
128 spans bit for bit and left all four rejected spans untouched before
fallback. Both devices matched logits and residuals over a separate
256-step greedy trace against `2732ec8d4`. In that diagnostic run the
33-token prefill took 1.23 s on Vulkan and 0.475 s on Metal. On Metal the
instrumented commands accounted for 11.3 ms/token on GPU and 17.6 ms/token
in the encompassing submit-and-wait calls. These are diagnostic timings,
separate from the interleaved decode medians.

### Radeon VII FP16 beta experiment and shared hybrid staging

To opt into FP16 storage of the dense ELR beta weights, set
`"VulkanBetaFP16": true` in the native SAGA JSON alongside `"Vulkan": true`
and the ELR sidecar path. The backend unpacks two weights per lane and
accumulates in the original FP32 order. This halves the beta matrix from
25 MiB to 12.5 MiB. It does not change the ternary backbone. Initialization
rejects weights that become nonfinite in FP16, or a backend that cannot run
this mode. The default still only uses FP16 if the weights round-trip
exactly.

Set `SAGA_VULKAN_BETA_FP16=1` for the Vulkan throughput command above to
measure this mode. `TestSAGABetaParity` checks the kernel bit for bit against
the SIMD reference with the same rounded weights. On the trained pilot,
the first greedy token changed from `10983` to `11187`. With the FP32 token
fed back at every step, 255 of 256 top tokens matched and the mean absolute
logit difference was 0.0399 (maximum 0.544). This is a comparison on one
fixed prefix and continuation, not a quality benchmark.

Both backends now reuse the hybrid projection inputs, keep the bounded
latent replay list and loop snapshots on the stack, and normalize the
owned token activation in place. The default precision matched the prior
256-step traces bit for bit on both GPUs.

| Backend | Decode (tokens/s) | Go allocation (MB/token) | Go allocations/token |
|---|---:|---:|---:|
| Radeon VII, prior → shared changes, FP32 | 28.81 → 29.37 | 0.696 → 0.454 | 1,017 → 984 |
| Radeon VII, shared changes with FP16 beta | 29.03 | 0.450 | 977 |
| Apple M2 Max, prior → shared changes | 50.28 → 50.67 | 0.486 → 0.244 | 69 → 35 |

Five interleaved 32-step runs per configuration used the same trained
sidecars and the same single-stream workload, against `9ccf1be51`.
Individual decode timings varied more than the difference between
precision modes. The FP16 mode did not show an end-to-end speedup.

The Radeon VII also supports packed signed INT8 dot products. A prototype
unpacked the original two-bit ternary codes inside the shader and matched
the bit-plane projections exactly. For the `13824 × 2560` MLP gate, median
dispatch-and-wait time dropped from 106 to 77 μs on the isolated synthetic
matrix. In the real decoder, replacing the gate projections matched the
256-step trained trace, but five interleaved runs measured 29.58 tokens/s
with bit planes and 29.40 with packed dot products. This prototype also
needed a second gate weight layout to serve the existing projection paths,
so the published runtime retains bit planes.

### Parallel FiLM rows on Radeon VII

GPU timestamps put the two FiLM stages at roughly 5 ms of a 9 ms,
14-layer conditioned span in a diagnostic run. Giving each FiLM down
projection row its own workgroup lets neighboring lanes load the row
together. One lane still accumulates it in the original FP32 order. A
separate dispatch distributes the up projection over the output channels.
These dispatches stay in the same span command buffer, and the next
quantization checks nonfinite results before the span can commit.

On the trained two-loop pilot, five interleaved 32-step runs measured
**29.00 → 35.12 tokens/s** (21%) against `717b75619` on the physical Radeon VII.
The 256-step trace matched bit for bit, and all four ambiguous spans left
their original residuals and recurrent state untouched before fallback.
Decode excludes model loading and prefill.

A second Radeon pass stages both the activation and the FiLM weights in
two half-row tiles of workgroup memory. A single lane still accumulates
each dot in reference order. Five interleaved 32-step runs against
`3b5cf091e` raised median decode from **34.84 to 39.29 tokens/s**. The
trained 256-step trace remained bit-identical, including 128 separate
span comparisons and four unchanged states on fallback.

Grouping the three recurrent input projections into one Vulkan dispatch
also preserved the trained trace, but measured 40.41 versus 40.42 tokens/s
in a separate interleaved trial. That prototype is not enabled.

A four-row Metal projection tile also matched the trained trace on Louise.
The timing ran alongside other builds, tests, and high swap use. It
does not establish a speedup, so the published Metal tile remains unchanged.

### Routed expert projections on Apple Silicon

Metal runs the small routed expert matrices on CPUs that support signed
byte dot products, while the shared backbone projections remain on the GPU.
Only the routed expert matrices get a resident signed-byte copy (about
11.8 MB for the trained pilot). Their ternary values, integer sums, and
single final scale are unchanged. The signed-dot path is comparable to
[llama.cpp's ARM quantized dot products](https://github.com/ggml-org/llama.cpp/blob/master/ggml/src/ggml-cpu/arch/arm/quants.c).

With the trained sidecars selected, set `SAGA_METAL_EXPERT_PROFILE=1` and
run `TestMetalHybridAttentionParity` to alternate CPU and GPU expert
projections over the same resident model and prefix. The test also checks
that the two paths agree on logits and recurrent state.

In seven paired 96-token trials on Louise, median single-stream decode
rose from **47.62 to 49.56 tokens/s**, and median GPU submit-and-wait time
fell from 17.48 to 16.52 ms/token. The trained 256-step trace still matched
the previous Metal build bit for bit. These timings exclude model load and
prefill; the host was shared with other work during the trials.

### Earlier decode and memory-bandwidth measurements

A two-loop token applies 48 backbone layers and the vocabulary head. They
use about 972 MB of packed weight data per token if streamed once, or about
354 GB/s at 364 tokens/s. Including FP32 FiLM and dense loop gates brings
the unified-memory estimate to about 382 GB/s, before hybrid projections
and command overhead. These are traffic estimates.

| Hardware | Prior decode, same session | Updated decode | Separate streaming read |
|---|---:|---:|---:|
| Apple M2 Max, Metal | 46.28 tokens/s | 50.33 tokens/s (49.17–51.56) | about 365 GB/s |
| Radeon VII, Vulkan | 24.08 tokens/s | 24.92 tokens/s (23.76–25.25) | about 675 GB/s |

Each decode figure is the median of five interleaved 32-step runs per
revision with the same trained pilot, one stream, and drafting off. Metal
compares the two builds of its hybrid attention path against `a824324e1`;
Vulkan compares device activation quantization against `49e0ae883`.
Decode excludes model loading and prefill; host load was not isolated. The streaming
probes used 1 GiB on Metal and 512 MiB on Vulkan, with no inference. The
Vulkan read figure includes dispatch time. These measurements do not
establish a model throughput ceiling; 364 tokens/s remains a target.

Vulkan's separate path made 216 layer and expert projection round trips
per token, plus the vocabulary head. A successful fusion removes one
round trip per shared MLP and one per recurrent attention sublayer, up to
96 per two-loop token. Metal spent about
11 ms/token executing GPU commands and
17.5 ms/token in the encompassing submit-and-wait calls. These timings
include instrumentation and are separate from the decode medians.

`TestMetalHybridAttentionParity` compares fused and separate submissions with
the trained checkpoint and checks float32 logits and recurrent state bit for
bit across 32 decode steps. Enable it with the same model and sidecar paths
used for the throughput probe. `TestVulkanSharedMLPParity` compares the output
of every fused MLP against separate projections. `TestVulkanRecurrentAttentionParity`
also checks the recurrent state and verifies that an ambiguous GPU result
does not modify the input state. On the Radeon, each test compared 1,836
results bit for bit and took the reference path four times. The serial and
batched draft-verifier assertions are unchanged.

On the trained pilot, rounding just the dense beta weights to FP16 changed
6,552,839 of 6,553,600 values. In three interleaved 32-step trials with
ordered FiLM and GPU beta, FP16 storage with FP32 accumulation reached a
25.23 tokens/s median versus 23.47 in FP32, but changed the first greedy
token (10983 to 11187). The public pilot therefore uses FP32 beta weights.
The device-quantized 256-step trace was bit-identical to `49e0ae883`.
`TestSAGABetaParity` also verifies the lossless FP16 and FP32 GPU formats
against the ordered x86 SIMD result.

[llama.cpp's December 2026 Vulkan epilogue fusion](https://github.com/ggml-org/llama.cpp/pull/33412)
and [expert projection fusion](https://github.com/ggml-org/llama.cpp/pull/33745)
show why combining a projection and its elementwise consumers is worth
testing. Their NVIDIA measurements cannot be extrapolated to the Radeon VII.
For SAGA, compare intermediate quantized activations and recurrent state
before extending a fused span: a changed reduction order can change a
round-to-even result, as illustrated by
[batch-invariant inference research](https://thinkingmachines.ai/blog/defeating-nondeterminism-in-llm-inference/).
[BitNet's W2A8 GPU kernel](https://github.com/microsoft/BitNet/blob/main/gpu/README.md)
is a separate kernel comparison; its CUDA benchmarks do not measure the
cost of SAGA's repeated backbone passes.

For gradient-based Wikipedia continuation on Louise, use the
[MLX training and export recipe](training/README.md). The native Go
runtime loads the resulting sidecars; it does not run or import MLX.

With the verified backbone and seeded sidecars, the checkpoint and bounded
replay tests passed on Metal (M2 Max) and Vulkan (Radeon VII). The short
CPU/device parity probe selected the same token, with max logit differences
of `8.59e-6` on Metal and `5.73e-6` on Vulkan. The 32-step profile measured:

| Backend | Original one pass | Two-loop ELR and hybrid |
|---|---:|---:|
| Metal | 172.38 tokens/s | 6.91 tokens/s |
| Vulkan (concurrent CPU fitting) | 154.77 tokens/s | 3.50 tokens/s |

These are timings from the reference checkpoint with untrained sidecars
and drafting disabled. That Metal path does not meet the 364 tokens/s target.

A one-step CPU smoke fit with one synthetic training trace and one
synthetic tuning trace selected a candidate with tuning loss 6.698
(initial 6.802; top-1 6.669; one loop 6.681; no hook 6.734). This
exercises checkpoint output and the controls; it does not establish a
quality gain over the simpler controls.

## Additive-conditioning control

The opt-in recurrent path follows the block structure of Dory2.0 / Elastic
Latent Recurrence (arXiv:2610.12582) adapted to the fixed 32-layer SAGA
backbone:

* **Input block:** layers 0..7 run once per token and produce the anchor
  `h_in` (the residual immediately before layer 8).
* **Shared recurrent block:** layers 8..23 run `Loops` times (1..4; 0 selects
  1). On loops after the first, `h_in` is added to the residual before the
  block. This is the paper's re-injection of the input-block output.
* **Output block:** layers 24..31 run once on the final loop residual.
* **Conditioning:** before each loop pass, an optional additive
  width-2560 vector `c[budget-1][loop]` is added to the shared-block input.
  `Options.LoopWeights` loads these vectors from a native `SAGALOOP` version 1
  file (little-endian header: 8-byte magic `SAGALOOP`, uint32 version 1,
  uint32 budgets 4, uint32 width 2560, followed by 4×4×2560 float32 values;
  no external format, Python or conversion tool is used). The base checkpoint
  is never edited.

`Loops: 1` with no conditioning and no hook takes the exact original fused
device token path on Metal and Vulkan, and the same 32 layers in order on CPU.
Any other combination uses the shared per-layer projector interface.

### Differences from the ELR sidecar

This is a bounded native-Go adaptation, not a full replica of Dory2.0:

* The first loop keeps the released single-pass function: it starts at `h_in`
  without an extra `Init` block or `h_in` addition. Only loops after the first
  add `h_in` to the previous residual. This preserves compatibility with the
  published SAGA checkpoint for the first pass.
* Conditioning is a direct additive vector per `(budget, loop)`, not the
  paper's sinusoidal MLP `c_i = MLP([φ(i/k); φ(k/K)])` producing per-layer
  FiLM scale/shift/low-rank modulation and exit gates.
* The additive control does not use the adaptive-delta gate, conditional
  output block or loop draft.
* The checkpoint was trained with one pass. No Dory2.0 conditioning, FiLM,
  gate or draft weights exist in the public release. Extra loops and any
  conditioning file are opt-in research controls until trained and measured
  with single-pass, no-hook and single-expert controls; no quality gain is
  established.

### Cache modes

`Options.LoopCache` selects how the shared recurrent state is stored:

* `last_loop` (default): one recurrent state per layer (the same footprint as
  single-pass inference). Earlier loops execute against a scratch copy of the
  committed state; only the final loop retains its writes, analogous to the
  paper keeping only the last loop's KV cache. With `Loops: 1` this is exactly
  the original single state.
* `per_loop`: an independent recurrent state bank per loop
  (`maxLoops × layers × width`). Shared-header prefix caching is disabled in
  this mode so state banks are never shared across sequences. Sequence clones
  deep-copy the per-loop bank.

### In-loop hook contract

`GenerateWithLoopHook` and `GenerateWithHooks` attach a request-scoped
`LoopHook` for one generation. `GenerateWithHooks` combines the existing
before-token `Hook` with the in-loop `LoopHook`.

`LoopHook` is called under the generator admission gate before each recurrent
pass for a token classified as unknown or untrained:

* `Unknown`: token id 0 (`<unk>`) or an invalid/out-of-range id.
* `Untrained`: byte-fallback ids 3..258, or a token id for which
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

* `Knowledge` is tokenized after BOS (at most 512 bytes and 64 tokens). Its
  mean token embedding is added with `Weight` (0 selects 1; finite,
  `|Weight| <= 8`).
* `Delta` is an optional width-2560 additive vector with finite values and L2
  norm at most 32.

Invalid decisions, non-finite values, hook errors and cancellation fail closed
and discard buffered output. The hook must not reenter the generator. Any
loop hook disables batched prompt prefill so every token position is visited;
a hook that performs database I/O therefore holds the generator gate for the
duration of that I/O. Authorize and bound the lookup in the host, keep results
small, and never execute generated text.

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

### Built-in authorization-aware NornicDB adapter

`Options.LoopDatabase`, `Options.LoopDatabaseName` (defaults to the router's
default database) and `Options.LoopQuery` wire a read-only NornicDB lookup into
live `Plugin` generation (`Generate`, `GenerateStream`, and the generative
fallthrough of `GenerateWithTools`). It is disabled when all three are empty.
Configuration is validated at construction: the database router must be
present, the database name nonempty, and `LoopQuery` a single fixed
`MATCH ... RETURN ...` statement of at most 1024 bytes with no `;`/NUL and no
write/DDL/`CALL`/`LOAD`/`UNION` keywords.

The query is operator-supplied, never derived from model output or user text.
It receives two parameters:

* `$text`: the latest user message, UTF-8 validated and bounded to 512 bytes
  without splitting a rune.
* `$piece`: the flagged token piece, bounded to 64 bytes on a rune boundary.

It must return a string column named `value`. Up to four distinct, trimmed,
nonempty values (total at most 512 bytes including separators) are joined with
`"; "` and returned as `LoopDecision.Knowledge`; empty results continue with
no injection. Oversized results are an error and fail closed.

Authorization uses the request context already attached by Heimdall
(`DatabaseAccessMode` and `ResolvedAccess`). Both must be present; the
logical database is resolved through the router and read access is checked
with `auth.ResolveDatabaseReadAccess` before the query and again after it
returns. Any missing/denied/revoked permission, resolve error, query error,
invalid UTF-8 or oversized result fails closed and discards generation. The
adapter performs no writes and does not cache results across requests. The
existing deterministic lookup/consultation host policies (`lookup`,
`directory`, `state`) still answer without the loop hook.

The hook is inference-time knowledge injection; it does not train the model
or establish that retrieved text answers the question.

## Verification

From a NornicDB checkout on `research/saga-development`:

```bash
CGO_ENABLED=0 go test -count=1 -run 'TestLoop|TestDory|TestLatestUserText' ./plugins/heimdall/saga -v
CGO_ENABLED=0 SAGA_MODEL=/path/to/SAGA-Heimdall go test -count=1 ./plugins/heimdall/saga
CGO_ENABLED=0 SAGA_MODEL=/path/to/SAGA-Heimdall go test -count=1 \
  -run '^(TestLoopsCheckpoint|TestLoopWeightsCheckpoint|TestLoopHookCheckpoint|TestLoopsBackendParity)$' \
  ./plugins/heimdall/saga -v
```

Set `SAGA_VULKAN=1` on Vulkan or `SAGA_METAL=1` on macOS (with
`CGO_ENABLED=1 -tags nolocalllm`) for the parity and checkpoint tests. On the
Radeon workstation the test binary runs through the private loader and ICD,
for example:

```bash
driver=$HOME/radeon-embedding/native
sudo -n -u tj -g render env SAGA_MODEL="$PWD/SAGA-Heimdall" SAGA_VULKAN=1 \
  VK_DRIVER_FILES="$driver/radeon-local-icd.json" \
  "$driver/lib/ld-linux-x86-64.so.2" --library-path "$driver/lib" \
  /tmp/saga-loop-test -test.v \
  -test.run '^(TestLoopsCheckpoint|TestLoopWeightsCheckpoint|TestLoopHookCheckpoint|TestLoopsBackendParity)$'
```

On Vulkan the fused single-pass and blockwise kernels now read the same
16-byte-per-64 weight storage with one scale per matrix. SAGA no longer
uploads a duplicate 18-byte-per-64 blockwise copy, removing 681 MiB of
resident projection payload for the base checkpoint.

## Native dataset validation and fitting

`plugins/heimdall/saga/cmd/saga-data` is a native-Go research CLI with no
Python or shell inference dependency:

```bash
CGO_ENABLED=0 go build -o /tmp/saga-data ./plugins/heimdall/saga/cmd/saga-data
/tmp/saga-data validate -root /path/to/saga -out validation.json
/tmp/saga-data fit-router -root /path/to/saga -skip-malformed \
  -out router-clean.bin -report router-report.json
SAGA_VULKAN=1 /tmp/saga-data fit-loop -root /path/to/saga -skip-malformed \
  -model /path/to/SAGA-Heimdall -budget 2 -steps 8 -samples 1 \
  -eval-samples 2 -max-tokens 48 -eval-every 4 \
  -out loops-fit.bin -report loop-fit.json
```

`validate` checks JSONL/TSV/Parquet readability and structure, checksum
manifests, reason examples and token ids, formal/logic labels, CLARIFY
conflicts, and SciFact packet/role invariants. It exits non-zero when any
error is found and reports issue counts beyond the printed cap. The last full
run found 6 errors and 14 warnings in 217 files (1,635,981 rows, 25
manifests): a stale `scifact/V4-SHA256SUMS` hash for `scifact/run.sh`, two
raw `reason/logic-train.jsonl` rows with an empty `hypothesis`, one of those
malformed rows propagated into `reason/v2/examples.jsonl` and the v3/moe
examples links, plus duplicate IDs/records, CLARIFY label conflicts and seven
duplicate SciFact packet IDs. These datasets are not clean. `fit-router` and
`fit-loop` fail closed on empty labeled prompt fields by default;
`-skip-malformed` quarantines only that row and records the count.

`fit-router` trains the same 4096-modulo prompt feature, four-class signed-byte
router natively with full-batch SGD and binds expert SHA-256 digests. After
dropping the malformed example it reaches 1511/1511 train, 168/168 tune and
168/168 validation, differing from the earlier `reason/moe/router.bin` in
45/16384 feature bytes (the earlier file included the malformed example).

`fit-loop` freezes the backbone and optimizes only the selected budget's
additive `SAGALOOP` v1 conditioning vectors using derivative-free SPSA with
Adam and a bounded norm. In an 8-step Vulkan smoke run (2 tuning examples,
48 max tokens) evaluation loss moved from 5.324708 to 5.324435 while fixed
training-probe loss worsened from 4.030230 to 4.059865. The selected nonzero
conditioning differs only in a 0.00027-nat improvement on two examples and
does not demonstrate a reasoning or quality gain. This earlier fit measured
only additive conditioning.
