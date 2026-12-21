# N152-664: indexed `coalesce` equality

- [x] Reproduce the wrapped-key label scan on the current release head through a public query.
- [x] Admit an index seek only when the fallback and sought value are stable and unequal; retain the original predicate as a residual filter.
- [x] Preserve rows for missing properties, equal fallback values, nulls, parameters, and nonconstant expressions.
- [x] Compare the affected query against the release baseline and run focused and affected-package checks. The serial benchmark, focused race checks, and full `pkg/cypher` package pass.
- [x] Review duplicate candidates and CI comments; the initial pushed head has no CI duplicate findings. Report remaining N152-448 cases separately.
