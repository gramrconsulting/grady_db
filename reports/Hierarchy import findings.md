# Hierarchy import findings

One real company with its ancestor chain imports cleanly and every traversal matches the current design's answer: no library bug was found. The friction is in what the traversal language cannot say (label sets, union, emit-first, until, negation, aggregation) and in cost: one-hop questions the current design answers with one request take 2 to 3 storage calls (a start-vertex read, plus a vertex read wherever a filter has to tell nodes from sensors), and walks take one edge query per vertex per round.

Setup: `emulator/export-hierarchy.sh gramr_dev eu-central-1` (one read-only Scan, 2,026 items after dropping search items), then `emulator/test.sh --test hierarchy` (`RUST_TEST_NOCAPTURE=1` in front prints the cost rows). Company `HN2#3` (the richest formula set) unless `HIERARCHY_COMPANY` says otherwise; all six companies in the snapshot pass (3, 1, 2, 4, 999, 10002). What stays vacuous, by company:

- No formula: 1, 999, 10002 ("formulas referencing a sensor" stops with a note).
- No sub-meter: 1, 999, 10002 ("sub-meter chains" stops).
- No active sensor: 10002 (the sensor, path, reach and ordered-sensor tests stop).
- Access kinds: `reads` and `blocked` have no edge anywhere in the snapshot, `writes` only onto company 1, so those kinds compare empty sets (noted) for every company but `writes` of company 1. `administrates` is found for every company (two users administrate the root).

## What was imported (company 3)

- 96 vertices: 25 nodes (23 in the company, labels company, building, meter, district_heating_substation, heat_pump, boiler, pv_array; plus the root, label node, and its partner node), 56 active sensors, 13 formulas, 2 users.
- 146 edges: 24 tree edges (22 in the company, plus `has_partner` and `has_company` down the ancestor chain), 56 `has_sensor` (14 with a slot), 13 `has_formula`, 15 `references` (all to sensors), 36 `sub_meter_of`, 2 `administrates` (onto the root).
- 242 storage calls: one per vertex, one per edge; 0 edge transactions cancelled by a conflict at 16 writes in flight (emulator).
- The ancestor chain is found by walking the parents' tree edge rows up from the company; only the one tree edge per ancestor that leads to the company is imported, not its siblings.
- Not imported, whole snapshot: 1,021 weight rows, 211 device locks, 100 device claims, 6 counters, 239 sensor rows (history or other companies), 1 user (its only grant is onto another company), and the other companies' nodes, edges and formulas.
- Value indexes declared: `name` (equality), `level` (range).

## Bugs found in the library

- None. Checked beyond the tests: every node and sensor name of five companies (non-ASCII included) is found by its equality index start.

## Friction

- **`#` in ids:** every source id has one (`HN3#1`, `S#7`, `U#<email>`, the formula key `formula#<energy>#<purpose>`). The import escapes `%` as `%25` and `#` as `%23`, so ids no longer read like the source's.
- **No float:** formula coefficients are floats in the source domain and `scale` is a decimal. Company 3 has 25 non-integer numbers, all inside dropped lists and maps (`activities` quantities, `location` coordinates), so none was imported; the mapping would store a top-level one as text, which sorts and compares as text.
- **Nested attributes dropped:** the company's `schema` map (its type graph), the `activities` list and any `location`, `prices` or other map has no place in a property value. `metadata` is flattened as `metadata.<key>` (empty for every node of company 3).
- **No label set or label prefix:** "children" means any `has_<type>` edge except `has_sensor`, which the current design gets from one `begins_with(sk, "has_")`. The graph has to take `out(None)` and drop sensors and formulas by a vertex filter (`has_where(level, >= i64::MIN)`, "has a level"), which costs a vertex read per hop.
- **No union, no emit-first repeat:** sensors under a subtree take two traversals (the node's own sensors, then those below it); users who reach a sensor take three (one per grant label); users per access kind take two per kind (the company's own grants, then those above it).
- **No `until`:** "up to the company" is a bound of 9 rounds plus a `has(level, 2)` filter afterwards.
- **No visited set across rounds:** walking the whole company (`repeat_emit(both().dedup(), 8)`) re-reads every vertex's edges each round: 1,122 edge queries for 242 vertices and edges.
- **Start existence read:** every `Traversal::v` start reads its start vertex, so a single hop is 1 edge query and 1 vertex batch; a hop to the users of one node is 2 calls where the current design needs 1 GSI query.
- **Concurrent edge writes:** edges sharing a vertex update its degree in their transactions. The import retries `Conflict`; the emulator produced none, real DynamoDB is expected to (not measured).
- **Limits not hit:** the longest key is far below 1,024 bytes, and a vertex write is at most 3 transaction items, far below 100.
- **Tree cut at the company (resolved):** grants on the root or an HN1 node apply to the company in the current design (two users administrate the root), but the first import stopped at the company, so the user tests compared empty sets for every company but 1. The import now takes the ancestor chain and every access edge onto it, and the user tests count inherited grants by walking up to the root.
- **Test plumbing:** `emulator/test.sh` appends `-- --include-ignored`, so `--nocapture` cannot be passed; use `RUST_TEST_NOCAPTURE=1`.

## Cost (company 3)

Storage calls of the library (edge queries + vertex batches + index starts) against the DynamoDB requests of the current design, per the baseline notes.

| Query | Library calls | Items | Current design |
|---|---|---|---|
| Import | 242 | 242 | (not comparable: the current design writes per command) |
| All vertices and edges (count check) | 1,125 (1,122 + 3 + 0) | 242 | one query per kind: level partitions, sensor, formula, reverse user edges |
| Children of a node | 3 (1 + 2 + 0) | 7 | 1 Query (`has_` prefix) |
| Children of one type | 2 (1 + 1 + 0) | 7 | 1 Query (`has_<type>#` prefix) |
| Subtree of the company | 27 (23 + 4 + 0) | 22 | 7 GSI Queries, one per level, concurrent |
| Subtree of an inner node | 7 (4 + 3 + 0) | 3 | 6 GSI Queries |
| Ancestors of the deepest node (up to the root) | 11 (5 + 6 + 0) | 4 | 1 GetItem (path on the row) |
| Active sensors under a subtree | 10 (6 + 4 + 0) | 11 | 1 GSI Query (company sensor partition) |
| Users per access kind (with inherited grants) | 44 (24 + 20 + 0) | 2 | 1 GetItem (path) + 4 GSI Queries per node on the path (13) |
| A node by name | 1 (index start) | 10 | no name index: search items or load the company |
| Nodes of levels 3 and 4 | 1 (range start) | 22 | 2 GSI Queries |
| Formulas referencing a sensor | 2 (1 + 1 + 0) | 2 | no index: load the company's formulas, scan terms |
| Nodes owning those formulas | 4 (3 + 1 + 0) | 2 | as above |
| Users who reach a sensor (with inherited grants) | 54 (33 + 21 + 0) | 2 | 1 Query + 3 GSI Queries per node on the path |
| Path from a sensor to the company | 13 (6 + 7 + 0) | 4 | 1 Query (path on the sensor row) |
| Sub-meters of a main meter | 10 (9 + 1 + 0) | 8 | no reverse index: load the company's sensors |
| First 3 sensors of a node by name | 3 (1 + 2 + 0) | 3 | 1 Query + 1 Query per sensor, sorted in memory |

- The library wins where the current design has no index (reverse references, sub-meters, name lookup) and loses on tree questions the materialized path answers in one request (ancestors, path, sensors under a subtree, inherited grants).
- Walks up now continue past the company to the root, so they cost more than with the tree cut at the company: the path walk runs on to the root before its level filter drops the extra traversers.
- Sub-meter chains exist (36 links in company 3) but none is longer than one link in any company.

## Corrections to the first version

- The first version measured company 2 with the tree cut at the company: its user tests compared empty sets, so "users per access kind" (8 calls) and "users who reach a sensor" (33 calls) measured walks that found nobody. Both now find the two root administrators.
- "Ancestors of the deepest node" stopped at the company; the current design's path, and now the test, go up to the root.
- "First 3 sensors of a node by name" compared two empty lists for company 10002; it now stops with a note, as the other sensor tests do.
- The table above is company 3; the company 2 numbers of the first version are not comparable (different company, no ancestor chain).

## What could not be expressed

- Counting and grouping: "the n nodes with the most sensors", vertices per label. Counts were computed client-side from returned vertices; a node's sensors ordered by name with `limit` stands in for top-n.
- Effective permission: a block anywhere on the path wins, the nearest grant decides, the user's group clamps. That needs negation and a choice by distance along the path.
- `out` over a set of labels or a label prefix, `union`, emit-first `repeat`, `until`, `not`, a "has key" filter, `values` (the ordered names needed whole vertices).
- Starting from all vertices of a label (`V().hasLabel(..)`): there is no scan, so every query starts from an id or an index.
