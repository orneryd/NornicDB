# Verified crate totals

Set `"QuantityDatabase": "nornic"` and
[`"ArithmeticLibrary"`](arithmetic/README.md) in the SAGA provider JSON.
This enables the inline Bifrost command:

```text
How many crates do "Alder Yard" and "Birch Yard" have in total?
```

Quote both site names. The parser recognizes this operation and resolves
exactly those two names. It rejects two spellings of the same normalized
site. It does not ask the model to guess the operation or fill in a missing
operand. Embeddings and Graph-RAG are not required.

## Record and publication contract

Use normalized site keys: lowercase ASCII letters and digits separated by
single spaces. The operator owns these labels:

| Label | Properties |
| --- | --- |
| `SagaQuantityCurrent` | Unique `subject` and a `revisionId` pointing to the current published revision. |
| `SagaQuantityRevision` | Unique `id`, matching `subject`, `status`, `unit`, and `count`. A usable revision has `status: "published"`, `unit: "crates"`, and an integer `count` between 0 and 1,000,000 inclusive. |

Create the uniqueness constraints before publishing:

```cypher
CREATE CONSTRAINT saga_qty_current IF NOT EXISTS
FOR (c:SagaQuantityCurrent) REQUIRE c.subject IS UNIQUE
```

```cypher
CREATE CONSTRAINT saga_qty_revision IF NOT EXISTS
FOR (r:SagaQuantityRevision) REQUIRE r.id IS UNIQUE
```

Publish a new immutable revision and advance its pointer in one transaction.
For a coordinated update, publish both sites' revisions and pointers in
the same transaction. Give write access to publishers and grant readers the
necessary access to the pointers and their revisions.

The provider resolves both pointers and revisions in **one parameterized
Cypher statement** under the request principal. It checks authorization
after the read and before returning the result. It validates the database
types and units before building a bounded `integer + integer` expression
for Lean. The user message and database text do not become executable
arithmetic. There is no generated answer or partial total if either
operand is absent, ambiguous, withdrawn, or invalid.

On an isolated live Radeon VII Bifrost host, the total changed from `43`
to `45` after a database-only update. Streaming returned the same value.
A pointer-only reader was denied; granting and then revoking access was
reflected on the next request each time. During 48 requests overlapping
publication of complete pairs, the host returned 24 totals of `30` and
24 of `300` and no mixed totals. This check describes the observed
snapshot behavior, not a guarantee that requests see future commits.
