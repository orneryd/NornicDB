# Explicit relationship endpoints

A relationship can connect two events whose ordinary endpoints are identical or disjoint. Use the existing adjacency index with distinct, database-scoped endpoint identities. Bind relationships explicitly with `EDGE(r)` and keep `(r)` exclusively for nodes. Each link remains binary and can be a later endpoint. There is no proxy node.

The [endpoint guide](../../../docs/user-guides/experimental-edge-links.md) covers authoring, traversal, deletion, and the distinction between event order and database history. Validate authorization and existence at the endpoint. Refuse deletions that would leave references dangling. Retain ordinary behavior for earlier start-node projections. The storage rollout targets local Badger and in-memory databases. Existing data using the reserved NUL-prefixed `rel/` namespace needs review before adoption.
