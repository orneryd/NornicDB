# N15-109: Detached result pages

The embedded replayable result API now promises independently mutable pages.
The retained rows must not change when a caller edits a delivered row or nested
value, and a page's slice capacity must not expose later retained rows.

Use the existing storage caller-copy owner at the `Progressive` page boundary.
Preserve positions, ordering, totals, expiration, and cursor lifecycle.

On Apple M2 Max, the 16-row scalar buffered-pull benchmark measured 33.1–34.1
ns/op and 120 B/op before detached delivery, versus 271–298 ns/op and 760 B/op
after the scalar copy path. The Registry buffered-pull benchmark measured
870–877 ns/op and 728 B/op before, versus 1231–1286 ns/op and 1370 B/op after.
These are the cost of the newly approved ownership guarantee, not a throughput
claim for complete queries.
