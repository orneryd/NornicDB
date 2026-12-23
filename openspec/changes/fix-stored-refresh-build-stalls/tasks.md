# N152-838: committed refreshes during startup builds

- [x] Reproduce a committed refresh waiting behind the copied-payload budget.
- [x] Retain admitted identities and coalesce accepted updates in sequence order.
- [x] Reuse reservation, read, node install, relationship install and retry owners.
- [x] Preserve call-time temporal/dimension admission and payload ordering.
- [x] Check repeated updates, delete/recreate, failed-newer reads and deferred retry.
- [x] Complete final package, race, consumer and lexical checks.
- [x] Record benchmark comparison and prepare the release fix PR.

- [x] Keep admission open through final catch-up and persistence.
- [x] Correct the old pinned-image expectation for authoritative ID refreshes.
