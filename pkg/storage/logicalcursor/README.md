# Logical cursor prototype

This opt-in embedded Go reader verifies a sequence of admitted reports in one namespaced storage snapshot. It has no Cypher procedure, network endpoint, background index or change to default retrieval.

A bike can have two incompatible reports at the same recorded time. A complete read must include both. The application can return a contradiction with both IDs. It decides separately which reports describe the same bike and when each assertion applies.

## Data shape

Create START and END relationships with IDs from `Markers(scope)`. Store each original body as a REPORT relationship with a stable ID, `recorded` (int64) and `content` (string). Include the full source address and claim payload in content if they must be checked. A changed report needs a new immutable identity. The reader does not certify other properties.

    START --NEXT--> report A --NEXT--> report B --NEXT--> END

Each endpoint above is a relationship. Write the chain with `Link` in ascending recorded tick and then bytewise ID order. Exactly one reserved NEXT key per scope and predecessor belongs to the index. Arbitrary extra edges are outside it. IDs starting with lc/ are reserved. Database, stream, revision and authorized principal participate in the key. Changing any requires a matching published projection.

## Reading a page

Capture receipts with `Admit` from the original admission source, independently of index construction. Only an authority that can attest the full ordered scope should call `Seal`. A reader must supply its authenticated scope, effective authorization callback and an inclusive recorded cutoff. The writer must publish a consistent revision before readers open it. See [tests](cursor_test.go) for creation, gaps, a correction and cutoff ties.

```go
cursor, err := logicalcursor.Open(ctx, db, scope, ledger, cutoff, authorize)
if err != nil {
    return err
}
defer cursor.Close()
for i := 0; i < budget; i++ {
    record, state, err := cursor.Next(ctx)
    if err != nil {
        return err
    }
    if state == logicalcursor.Complete {
        return finish()
    }
    collect(record)
}
state, err := cursor.Check(ctx)
if err != nil {
    return err
}
if state == logicalcursor.More {
    return requestMoreEvidence()
}
return finish()
```

Keep the same cursor alive for further pages. A caller that stops or loses the snapshot has no certificate. Check reads a link and optionally the end marker without fetching a further report body. More never authorizes a final answer. Errors terminate the read. Authorization must be enforced for each read, with an appropriate policy for release of buffered records. The storage API does not authenticate users or decide visibility itself.

## Boundary of the guarantee

The trusted ledger is an in-memory copy of externally supplied receipts. Sealing costs linear time and memory. Every required report must be visited. There is no general proof that intake captured everything or that a selected stream covers a natural language question. A shared upstream omission remains invisible. This prototype provides no persistent admission authority, atomic index publisher or resumable token across requests.
