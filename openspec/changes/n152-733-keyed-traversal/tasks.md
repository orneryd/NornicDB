# N152-733 keyed one-hop traversal on release/v1.5.6

- [x] Reproduce the reported `UNWIND` outer-key `MATCH` shape on the release head: 20 keys across 1,000 documents take 60,000 observed database hits; the 512-document control takes 6,144 hits for four keys.
- [x] Seed the traversal through the existing property-index candidate planner for a mandatory start-node equality bound by the preceding row. Keep the original joined `WHERE` predicate and decline index shortcuts for historical or unsupported values.
- [x] Verify returned rows and bounded hits for normal, reversed, missing, null and unindexed keys; check explicit transactions and existing bound-end traversal behavior.
- [x] Compare serial four-key benchmarks: 9.30–9.38 ms and 9.53 MB/op on the base, 83.0–86.2 µs and 38.9 KB/op on the changed code.
- [x] Review duplicate ownership: CI found no duplicates on implementation commit `200398427`, and confirmed use of the existing operand parser and bound-node helper.
- [ ] Run the complete affected Cypher package and focused race checks on the final PR head; post their exact outcomes.
- [ ] Review combined release verification after merge. N152-646 and N152-656 remain separate investigations.
