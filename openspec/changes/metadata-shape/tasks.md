# N152-316

- [x] Reproduce C34 with the public executor and disabled result caching.
- [x] Preserve narrow reads through built-in functions and searched CASE.
- [x] Avoid materializing property values and vectors when enumerating a node's keys.
- [x] Verify whole-node, mixed consumer, plugin and access controls.

## Evidence

The historical E38.13 fixture from `debf58da8` compares allocations on two
single-node labels after three warmups and over 20 measured runs. The larger
node adds a 2,048-element list, 4,096 named vector values and two 2,048-value
chunks. The excess over `RETURN 1` fell from 116.2 KB on `a9ac4314e` to
about zero across all 14 metadata expressions on both parsers. The control
returning the entire node retained its 166.4 KB large-minus-small difference.
These are allocation differences, not process memory or query latency.

A label scan may omit property values only when every consumer of the node
needs at most its identity, labels and property names. Predicates, policy
checks, dynamic access and complete map or node results retain their values.
