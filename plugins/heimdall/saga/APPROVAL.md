# Verified destination lookup

Set `"ApprovalDatabase": "nornic"` in the SAGA plugin JSON to answer
`What is the approved destination for Alder Yard?` inline in Bifrost.
Omit the option to disable the route. It does not install a pre-prompt hook.

The selected logical database needs an embedding provider and indexed
`SagaApprovalNote` nodes. The plugin uses top-ten hybrid RRF without fallback
to find the exact subject named by the user. The ranked note supplies only
the subject; its text or destination never supplies the answer. A single
authorized statement then reads the published revision.

## Record contract

Use normalized subjects: lowercase ASCII letters and digits separated by
single spaces. The operator owns the following labels:

| Label | Properties |
| --- | --- |
| `SagaApprovalNote` | `subject` and searchable text such as `title` and `content`. The note can lag publication. |
| `SagaApprovalCurrent` | Unique `subject` and `revisionId`, pointing at the current revision. |
| `SagaApprovalRevision` | Unique `id`, matching `subject`, and `status`. An `approved` revision has a `value` of 1–96 ASCII letters, digits, spaces or hyphens, with no leading or trailing space. Other statuses yield no destination. |

Create a uniqueness constraint on `SagaApprovalCurrent.subject` and on
`SagaApprovalRevision.id` before publishing. Create a new immutable revision
and update the pointer in the same transaction, using parameters supplied
by a trusted publisher:

```cypher
MERGE (current:SagaApprovalCurrent {subject: $subject})
CREATE (revision:SagaApprovalRevision {
  id: $revisionId, subject: $subject, status: $status, value: $value
})
SET current.revisionId = revision.id
```

Grant write permissions for the pointer and revisions only to publishers.
Showing a searchable note does not grant permission to read the revision.
Publish a fresh `revoked` revision to withdraw approval. An existing
subject's revision can change without waiting for the note to reindex.

The answer reflects the revision visible to the database read; a publisher
can commit a newer revision after that read. A revoked, missing, or ambiguous
revision yields no destination. Authorization and retrieval errors fail the
request without falling back to model generation.

The Radeon VII live Bifrost check used a loadable SAGA plugin and local
BGE-M3 embeddings. Both BM25 and vector search ranked the original note.
Changing only the exact revision changed the answer; revoking it withheld
the value even though the note still claimed the original approval. The
check also covered a missing revision, a denied reader, concurrent requests
during publication, streaming, and embedding-provider unavailability.
