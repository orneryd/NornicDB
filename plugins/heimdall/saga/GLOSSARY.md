# Ingesting a SAGA glossary

Set `"GlossaryDatabase": "operations"` in the native SAGA plugin JSON to
consult glossary records in that NornicDB database. With the setting omitted,
generation behaves as before. Use a database where every principal with read
access may see every ingested definition. Keep glossaries from different
access domains in separate databases; the plugin does not dereference `source`
or transfer the permissions of a linked document to a glossary record.

## Ingest contract, version 1

An ingest job can publish a UTF-8 JSON manifest after importing an
authoritative glossary, runbook, or schema. For example:

```json
{
  "version": 1,
  "entries": [
    {
      "id": "ops:maintenance-window",
      "name": "maintenance window",
      "aliases": ["maint window", "planned service window"],
      "definition": "A scheduled interval when a service may be unavailable for planned work.",
      "scope": "operations",
      "source": "runbooks/service-maintenance#terminology"
    }
  ]
}
```

| Field | Meaning and limits |
| --- | --- |
| `id` | Stable key, unique in the target database, up to 96 ASCII bytes. Starts with a lowercase letter or digit; remaining characters may also include `.`, `_`, `:`, and `-`. |
| `name` | Canonical display name, up to 96 UTF-8 bytes. Also used as a lookup term. |
| `aliases` | Up to 24 alternate names, each up to 96 UTF-8 bytes. Use `[]` if there are none. |
| `definition` | Short, authoritative definition, up to 256 UTF-8 bytes. |
| `scope` | Domain that gives the term its meaning, up to 96 UTF-8 bytes. |
| `source` | Stable source or section reference, up to 192 UTF-8 bytes. |

All strings are nonblank, single-line values. Names and aliases must normalize
to one to six words. Normalization folds ASCII case and treats characters
other than Unicode letters or decimal digits as word separators. Non-ASCII
letters retain their case. A manifest contains 1–1,000 entries and no duplicate
IDs. Publish reviewed definitions only; raw text ingest does not automatically
promote guessed definitions. Keep mutable data such as the date of the next
maintenance window in its authoritative record.

Run this as a glossary step in your ingest pipeline. The writer needs permission
to ensure the uniqueness constraint and merge glossary records in that database.
Set `NORNICDB_GLOSSARY_AUTHORIZATION` to the HTTP
authorization header value through the calling job's secret configuration.

```sh
python3 plugins/heimdall/saga/glossary_ingest.py glossary.json \
  --url https://nornic.example --database operations
```

The importer validates the entire manifest before writing. It upserts
`:SagaGlossaryEntry {id}` records in one transaction and replaces each
entry's aliases, normalized `terms` and derived `trigrams` (unique contiguous
three-character sequences from each normalized term, including spaces).
Re-ingest existing manifests to populate trigrams; older records still
support exact lookup. Retrying a manifest is idempotent.
Entries absent from a manifest remain as they were. To retire an entry, an
authorized ingest operator can run
`MATCH (g:SagaGlossaryEntry {id: $id}) DELETE g` in the same database.

## Lookup and generation

The plugin reads the current glossary on a request's behalf and checks the
configured database's read permission before and after lookup. It matches
whole phrases in the latest question, up to the first 1,024 UTF-8 bytes.
The longest exact match supplies one definition; equally specific matches
across entries are skipped. If the exact query returns no rows for a definition
question, the plugin searches for entries sharing a character trigram. This
is a bounded Cypher candidate search, without BM25 scoring or semantic search.
Both queries stop at 65 rows; the plugin declines to pick from a potentially
truncated set. Frequent trigrams can reach this limit on larger glossaries.

Spelling correction requires a target of 8 or more characters, at most 96
UTF-8 bytes and six words, with no digits. Only one word may change, and it
must have at least four letters in both spellings. A single insertion,
deletion, substitution or adjacent transposition qualifies. The response
names the proposed correction (“If you mean …”). Two qualifying records
trigger clarification. The explicit `Define …` command reports a miss when
the authorized glossary has no matching entry. Conversational questions
such as “What is …?” still fall through to generation on a miss.

For explicit definition requests such as “What is a maint window?”,
“What does maint window mean?”, or “Define maintenance window”, a match across
the entire requested term returns the stored definition verbatim. This is a
database-backed answer. A broader question, such as “What is the cost of a
maintenance window?”, still goes to the model and can receive the matched
definition as bounded context. Existing tool and current-state routes retain
their authorization and behavior.

The glossary does not change model weights or the existing recurrent
consultation policy. Model-generated answers may ignore a matching definition;
evaluate them separately from exact definition reads. In the initial Radeon VII
pilot, context alone produced zero correct answers on three unfamiliar
definition questions, both before and after ingest. With exact definition
lookup enabled, the live Bifrost endpoint returned all three stored
definitions verbatim, including an alias query. After an ingest-only update
from “A paper seal.” to “A glass seal.” the same alias query returned the new
definition without restarting the server. Re-importing the original manifest
did not create duplicates. These checks measure definition lookup, not
improved model reasoning.

In a separate live Radeon VII check, the exact-only build missed all three
synthetic typos (`Velmroa latch`, `Talvn paste`, `Merrow flig`). The trigram
build recovered all three and preserved all three exact reads. After adding
`Talvan paste` alongside `Talven paste`, `Define Talvn paste` requested
clarification. `Define Lorwick lamp` reported a miss. These are small
functional checks; they do not estimate false matches in a production corpus.
