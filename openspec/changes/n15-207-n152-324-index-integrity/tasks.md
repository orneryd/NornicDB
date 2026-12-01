# Index read integrity on release/v1.5.4

- [x] Reverify N15-207 against merged PR #1866: paused public MATCH/count and MERGE on both parsers, legacy marker restart, cancellation/reopen, namespace isolation, and 60,000-node rebuild in LowMemory and default profiles.
- [x] Assert complete label reads at every held rebuild chunk and during interruption, instead of logging the result only.
- [x] Reproduce N152-324 on the current release head with a public indexed ID query that returned no error for a failed body read.
- [x] Distinguish stale missing candidates from body read errors in the shared candidate hydration owner; return no partial rows and name the failed node.
- [x] Verify empty, wrong-format, and truncated on-disk bodies over HTTP and Bolt using the report fixture; healthy point reads retain rows.
- [x] Verify Nornic and ANTLR point-query paths and every candidate hydration policy with focused tests.
- [x] Run fresh affected package checks on the PR branch source: Cypher passed in 1167.108s and storage passed in 1752.614s; full release verification remains deferred.
- [x] Open PR #2045 against release/v1.5.4 and report its checked code commit, base and deferred combined checks.
- [x] Record PR #2045 and acceptance evidence in Plane; keep the separate damaged-body error-code classification outside this ticket.
