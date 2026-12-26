# SAGA arithmetic subsystem

The optional arithmetic subsystem recognizes standalone integer formulas and
simple questions such as `What is 2 plus 2?`. Lean parses and evaluates the
formula in-process. The grammar supports decimal integers, parentheses,
unary minus, addition, subtraction, and multiplication. It rejects input
outside that grammar rather than sending it to the Lean command elaborator.
Database questions and other prompts continue through SAGA.

## Build and load on Linux

Use the Lean toolchain pinned in this directory. From this directory:

```bash
out=/absolute/path/to/build-directory
mkdir -p "$out"
lean -c "$out/Arithmetic.c" Arithmetic.lean
leanc -O2 -fPIC -shared -o "$out/saga-arithmetic.so" \
  "$out/Arithmetic.c" native/bridge.c \
  -lleanshared -Wl,-rpath,"$(lean --print-prefix)/lib/lean"
SAGA_ARITHMETIC_LIBRARY="$out/saga-arithmetic.so" go test -v .
```

Set `"ArithmeticLibrary": "/absolute/path/to/build-directory/saga-arithmetic.so"`
in the SAGA JSON used by the built-in or loadable Heimdall provider. The
operator supplies the trusted library; the host checks a calculation at
startup. No Lean process is launched when handling a request.

## Checked proof-step examples

Run `lean ProofRules.lean > proof-rules.jsonl` with the pinned toolchain.
Keep the output only if Lean exits successfully with warnings treated as
errors. The exporter checks each theorem and emits the supplied goal and
the tactic Lean accepted. The targets teach proof steps. Arithmetic answers
are produced by the separate evaluator.

The file is a small seed: five training rules and two held-out rule families.
It has not been used to fit model weights. Expand and validate each split
before fitting, and evaluate held-out goals by replaying the proposed tactics
in Lean. Compare against the frozen checkpoint, one loop, one expert, and
the no-hook control. Keep executable proof checking independent of model
acceptance or confidence.
