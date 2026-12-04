# Hierarchy import findings

One real company imports cleanly and every traversal matches the current design's answer: no library bug was found. The friction is in what the traversal language cannot say (label sets, union, emit-first, until, negation, aggregation) and in cost: one-hop questions the current design answers with one request take 2 to 3 storage calls (a start-vertex read, plus a vertex read wherever a filter has to tell nodes from sensors), and walks take one edge query per vertex per round.

Setup: `emulator/export-hierarchy.sh gramr_dev eu-central-1` (one read-only Scan, 2,026 items after dropping search items), then `emulator/test.sh --test hierarchy` (`RUST_TEST_NOCAPTURE=1` in front prints the cost rows). Company `HN2#2` unless `HIERARCHY_COMPANY` says otherwise; all six companies in the snapshot pass (2, 1, 3, 4, 999, 10002), three of them with tests that stop early for lack of sensors, formulas or sub-meters.

## What was imported (company 2)

- 87 vertices: 21 nodes (labels company, site, building, heat_pump), 63 active sensors, 3 formulas, 0 users.
- 126 edges: 20 tree edges (`has_site`, `has_building`, `has_heat_pump`), 63 `has_sensor` (2 with a slot), 3 `has_formula`, 8 `references` (all to sensors), 32 `sub_meter_of`.
- 213 storage calls: one per vertex, one per edge; 0 edge transactions cancelled by a conflict at 16 writes in flight (emulator).
- Not imported, whole snapshot: 1,021 weight rows, 211 device locks, 100 device claims, 6 counters, 232 sensor rows (history or other companies), and the other companies' nodes, edges, formulas and users.
- Value indexes declared: `name` (equality), `level` (range).

## Bugs found in the library

- None. Checked beyond the tests: every node and sensor name of five companies (non-ASCII included) is found by its equality index start.

## Friction

- **`#` in ids:** every source id has one (`HN3#1`, `S#7`, `U#<email>`, the formula key `formula#<energy>#<purpose>`). The import escapes `%` as `%25` and `#` as `%23`, so ids no longer read like the source's.
- **No float:** formula coefficients are floats in the source domain and `scale` is a decimal. Company 2 had no non-integer number to import; the mapping would store one as text, which sorts and compares as text.
- **Nested attributes dropped:** the company's `schema` map (its type graph) and any `location`, `prices` or other map has no place in a property value. `metadata` is flattened as `metadata.<key>` (empty for every node of company 2).
- **No label set or label prefix:** "children" means any `has_<type>` edge except `has_sensor`, which the current design gets from one `begins_with(sk, "has_")`. The graph has to take `out(None)` and drop sensors and formulas by a vertex filter (`has_where(level, >= i64::MIN)`, "has a level"), which costs a vertex read per hop.
- **No union, no emit-first repeat:** sensors under a subtree take two traversals (the node's own sensors, then those below it); users who reach a sensor take three (one per grant label).
- **No `until`:** "up to the company" is a bound of 9 rounds plus a `has(level, 2)` filter afterwards.
- **No visited set across rounds:** walking the whole company (`repeat_emit(both().dedup(), 8)`) re-reads every vertex's edges each round: 871 edge queries for 213 vertices and edges.
- **Start existence read:** every `Traversal::v` start reads its start vertex, so a single hop is 1 edge query and 1 vertex batch; "users per access kind" is 8 calls where the current design needs 4 GSI queries.
- **Concurrent edge writes:** edges sharing a vertex update its degree in their transactions. The import retries `Conflict`; the emulator produced none, real DynamoDB is expected to (not measured).
- **Limits not hit:** the longest key is far below 1,024 bytes, and a vertex write is at most 3 transaction items, far below 100.
- **Tree cut at the company:** grants on the root or an HN1 node apply to the company in the current design (two users administrate the root), but they are not "into the company" and are not imported. Company 2 has no grant inside it, so its user tests compare empty sets; company 1 (one `writes` edge) exercises them.
- **Test plumbing:** `emulator/test.sh` appends `-- --include-ignored`, so `--nocapture` cannot be passed; use `RUST_TEST_NOCAPTURE=1`.

## Cost (company 2)

Storage calls of the library (edge queries + vertex batches + index starts) against the DynamoDB requests of the current design, per the baseline notes.

| Query | Library calls | Items | Current design |
|---|---|---|---|
| Import | 213 | 213 | (not comparable: the current design writes per command) |
| All vertices and edges (count check) | 874 (871 + 3 + 0) | 213 | one query per kind: level partitions, sensor, formula, reverse user edges |
| Children of a node | 3 (1 + 2 + 0) | 6 | 1 Query (`has_` prefix) |
| Children of one type | 2 (1 + 1 + 0) | 6 | 1 Query (`has_<type>#` prefix) |
| Subtree of the company | 26 (21 + 5 + 0) | 20 | 7 GSI Queries, one per level, concurrent |
| Subtree of an inner node | 10 (7 + 3 + 0) | 6 | 6 GSI Queries |
| Ancestors of the deepest node | 8 (4 + 4 + 0) | 3 | 1 GetItem (path on the row) |
| Active sensors under a subtree | 17 (12 + 5 + 0) | 24 | 1 GSI Query (company sensor partition) |
| Users per access kind | 8 (4 + 4 + 0) | 0 | 4 GSI Queries, one per kind |
| A node by name | 1 (index start) | 1 | no name index: search items or load the company |
| Nodes of levels 3 and 4 | 1 (range start) | 19 | 2 GSI Queries |
| Formulas referencing a sensor | 2 (1 + 1 + 0) | 1 | no index: load the company's formulas, scan terms |
| Nodes owning those formulas | 3 (2 + 1 + 0) | 1 | as above |
| Users who reach a sensor | 33 (21 + 12 + 0) | 0 | 1 Query + 3 GSI Queries per node on the path |
| Path from a sensor to the company | 10 (5 + 5 + 0) | 5 | 1 Query (path on the sensor row) |
| Sub-meters of a main meter | 12 (11 + 1 + 0) | 10 | no reverse index: load the company's sensors |
| First 3 sensors of a node by name | 3 (1 + 2 + 0) | 3 | 1 Query + 1 Query per sensor, sorted in memory |

- The library wins where the current design has no index (reverse references, sub-meters, name lookup) and loses on tree questions the materialized path answers in one request (ancestors, path, sensors under a subtree).
- Sub-meter chains exist (32 links) but none is longer than one link in any company.

## What could not be expressed

- Counting and grouping: "the n nodes with the most sensors", vertices per label. Counts were computed client-side from returned vertices; a node's sensors ordered by name with `limit` stands in for top-n.
- Effective permission: a block anywhere on the path wins, the nearest grant decides, the user's group clamps. That needs negation and a choice by distance along the path.
- `out` over a set of labels or a label prefix, `union`, emit-first `repeat`, `until`, `not`, a "has key" filter, `values` (the ordered names needed whole vertices).
- Starting from all vertices of a label (`V().hasLabel(..)`): there is no scan, so every query starts from an id or an index.
