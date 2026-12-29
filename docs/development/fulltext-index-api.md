# Full-text index Go API

`search.FulltextIndexV2` provides the full-text index's single-document entry
point. Construct it with an analyzer, or pass `nil` for the default analyzer.
Go calls must supply the analysis mode explicitly:

```go
index := search.NewFulltextIndexV2WithAnalyzer(nil)
index.Index(id, text, nil, nil, false)
```

With `prepared` set to `false`, the index analyzes the text with its configured
analyzer and ignores the token argument. Code that already used
that same analyzer for admission or accounting can reuse its result:

```go
terms := analyzer.Analyze(text)
index.Index(id, text, terms, nil, true)
```

When `prepared` is `true`, the caller must supply the exact tokens of the text, one
for each occurrence, from the analyzer configured on the index. This avoids analyzing
the same document twice. The `frequency` argument is not read any more: the
index counts the tokens itself. It stays in the signature so that existing calls
compile, and `nil` is enough. `IndexBatch` remains the bulk-build API and
analyzes its entries itself. Single and batch writes ignore empty IDs.

The index keeps the words of a document with their counts, by named field where they
were given (`IndexFields`, `FieldProvenance`). It does not keep the text: read that
from the source it was indexed from.
