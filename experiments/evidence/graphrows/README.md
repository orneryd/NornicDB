# Offline Heimdall row selection

Experimental embedded API on the temporal research branch. Importing this package registers a provider with Heimdall. No server flags, listeners, query grammar changes or global model overrides. Existing local providers in pkg/heimdall/local delegate to pkg/localllm and load GGUF. This provider uses the same Manager, cancellation, prompt redaction and shutdown path. It implements one greedy reference token per call.

The caller supplies a frozen, fully authorized View, with Query and SearchEvents bound to the same principal, namespace and snapshot. Query runs one constant Cypher read on up to 128 EVENT relationships. All EVENT fields in that scope must be readable by this caller. SearchEvents returns ranked record keys. Unknown keys are discarded. Never pass an unrestricted engine for an untrusted caller. The demo owns a private in-memory graph with one caller. No multi-user authorization or concurrent mutation qualification.

```go
reader, err := graphrows.Open(checkpoint)
if err != nil { return nil, err }
defer reader.Close()
return reader.Ask(ctx, view, "Where did Mara repair the blue bike?",
    graphrows.Guidance{Retrieval: true})
```

Use a unique record key and a stable object key. Supply actor name, base action verb, optional past form, object name, day in YYYY-MM-DD, place, admission status and source. Supported questions start with “Where did”, “When did”, “Who” or “What happened to”. The remaining words must match stored phrases after whitespace and case normalization. A timeline is sorted by day with a record-key tie break for display. The order of same-day events remains unknown.

One of up to five rows or X is decoded. The reference may veto a deterministic match. It cannot override uncertainty or supply field values. Check Metadata.decision before displaying empty rows. Guidance.Attention accepts fitted coefficients from a scope-specific Hug-Mun import. Leave it empty for the default experiment. ReversePresentation is for order sensitivity checks.

## Arithmetic

Use the pinned [MMfreeLM-370M](https://huggingface.co/ridger/MMfreeLM-370M/tree/4c799d7e1fcc66093a27acf36ab2faffd8bb9626) checkpoint with the research packer. [Zhu et al.](https://doi.org/10.1038/s43588-026-01089-4) and the authors’ [quantizers](https://github.com/ridgerchu/matmulfreellm/blob/8222c153636c04bc322f1c99d927ff4499c40a06/mmfreelm/ops/bitnet.py#L10-L42) define the model family. Two masks per byte encode positive and negative subsets of four activations. The projection sums use integer additions and subtractions. Scaling, normalization, recurrence and gates still use floating point. No energy or throughput claim. The loader pins a single image checksum, including tokenizer and all weights.

Run the package with the model available. Without HGRN_IMAGE the two live checkpoint tests skip.

```sh
HGRN_IMAGE=/absolute/path/model.hm go test -race -count=1 -tags noui,nolocalllm ./experiments/evidence/graphrows
```

## Apple Metal

On Apple silicon with cgo, add the opt-in `graphmetal` build tag. This selects the in-process Metal implementation when this experimental package is imported. Missing device support or pipeline creation failure returns an error. The GPU version uses the system runtime shader compiler and needs no precompiled shader. The standard server does not import this package.

```sh
HGRN_IMAGE=/absolute/path/model.hm go test -v -count=1 -tags graphmetal,noui,nolocalllm ./experiments/evidence/graphrows
```

### Data flow

1. `Reader.Ask` checks question form, reads the bounded view and checks matching EVENT records. The embedding application supplies ordered event IDs from its search and guided traversal. At most five verified options enter the prompt. Raw untrusted text cannot choose a graph query.
2. Heimdall calls `GenerateStream` with one decision allowed. Go tokenizes the input and prepares letter scores. The CPU implementation advances the recurrent state one token at a time. Metal submits all positions of a prompt together. Runtime weights and pipelines are shared. Each call has separate buffers and zero initial history. A submitted command finishes before cancellation is returned.
3. In each of 24 blocks of width 1,024, RMS normalization precedes the input, forget and gate projections. Metal quantizes activations per token, expands two four-bit masks per byte and reduces signed sums in groups of 32 lanes. Each state channel advances in token order. A gated output projection adds a residual, followed by a normalized gated feed-forward block with 2,816 hidden channels and a second residual.
4. A normalized final vector predicts the next token. Metal computes 32,000 logits and Go reads only the allowed letters. The CPU computes only the requested rows. Search or attention guidance changes those letter scores temporarily. Metal reductions use float32 and can change close decisions relative to CPU arithmetic. The checkpoint is immutable.
5. The winning reference appears in `Metadata["reference"]` when inference ran. The deterministic check can still reject it. For an object timeline the reference confirms one anchor. The database supplies every matching verified row. An unsupported, ambiguous or unconfirmed question returns no rows before inference.

The GPU holds a separate copy of the packed payload. The host keeps the validated image. Each request adds scratch memory proportional to prompt length up to 512 tokens. Restrict concurrency in the embedding host. No persistence, power, multi-tenant isolation or throughput guarantee is established by the single-reader test.

[Research packer, fixture and timing scripts](https://github.com/orneryd/hug-mun/tree/main/scripts/offline-rows) · [Experiment and limitations](https://github.com/orneryd/hug-mun/tree/main/notes/ai-generated/offline-rows)
