# Hierarchy import findings

One real company with its ancestor chain imports cleanly and every traversal matches the current design's answer: no library bug was found. Label sets and prefixes, an unchecked start, `until`, emit-first and visit-once repeats (added after the first measurement) bring one-hop questions down to the current design's one request and walks to one edge query per vertex, plus one vertex read per round where `until` tests a level. Presence filters, `where_`/`not`, `union` and the `count`, `values` and `group_count` terminals (added after that) replace client-side counting and make the effective permission expressible except for picking the nearest grant. What remains is that choice, aggregation over values, and tree questions the materialized path answers in one request.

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
- **No label set or label prefix (resolved):** "children" means any `has_<type>` edge except `has_sensor`, which the current design gets from one `begins_with(sk, "has_")`. The graph had to take `out(None)` and drop sensors and formulas by a vertex filter, a vertex read per hop. Now `out(Labels::prefix(has_).except([has_sensor, has_formula]))` is one query per node and reads no vertex, as the current design's query; walks up take `in_(Labels::prefix(has_))`, since only the parent's edge into a node or sensor starts with `has_`.
- **No union, no emit-first repeat (resolved):** sensors under a subtree took two traversals, users who reach a sensor three, users per access kind two per kind. Now each is one traversal: `Repeat::emit_first` keeps the start node, `Labels::any_of` follows all grant labels in one hop, and users per access kind takes the access edges of every kind in one `in_e` and tells them apart by label. "A node with its subtree" is `emit_first` too (one traversal, 4 calls). `union` now exists (`|b| b` is the identity branch), but a branch is a body and holds no repeat, so "itself plus descendants" stays `emit_first`; union is what makes the block check of the effective permission expressible (below).
- **No counting or grouping (resolved):** the count check tallied labels of returned vertices and edges client-side, and "the n nodes with the most sensors" could not be asked. Now `group_count_by_label` returns the counts (same 289 calls), and `group_count` over `out_e(has_sensor).out_v()` counts sensors per node (46 calls, one tree and one sensor query per node); the top 3 is a sort of that map.
- **No `values` (resolved):** the first 3 sensor names needed whole vertices; `values(name)` returns the names in the order of `order` (same 2 calls).
- **No `until` (resolved):** "up to the company" was a bound of 9 rounds plus a `has(level, 2)` filter afterwards, so the walk ran on to the root. Now `Repeat::until(has(level, 2), 9)` stops there, and the ancestors are the one path of `until(has(level, 0), 9)`.
- **No visited set across rounds (resolved):** walking the whole company (`repeat_emit(both().dedup(), 8)`) re-read every vertex's edges each round: 1,122 edge queries for 242 vertices and edges. `Repeat::emit_first(50).visit_once()` queries each of the 96 vertices once per direction (192), plus 96 for listing their edges: 288.
- **Start existence read (resolved):** every `Traversal::v` start read its start vertex, so a single hop was 1 edge query and 1 vertex batch. Every subject of these tests is known to exist, so they start with `Traversal::v_unchecked`, which reads nothing: a hop is 1 query.
- **Concurrent edge writes:** edges sharing a vertex update its degree in their transactions. The import retries `Conflict`; the emulator produced none, real DynamoDB is expected to (not measured).
- **Limits not hit:** the longest key is far below 1,024 bytes, and a vertex write is at most 3 transaction items, far below 100.
- **Tree cut at the company (resolved):** grants on the root or an HN1 node apply to the company in the current design (two users administrate the root), but the first import stopped at the company, so the user tests compared empty sets for every company but 1. The import now takes the ancestor chain and every access edge onto it, and the user tests count inherited grants by walking up to the root.
- **Test plumbing:** `emulator/test.sh` appends `-- --include-ignored`, so `--nocapture` cannot be passed; use `RUST_TEST_NOCAPTURE=1`.

## Cost (company 3)

Storage calls of the library (edge queries + vertex batches + index starts) against the DynamoDB requests of the current design, per the baseline notes. "Before" is the first measurement, without label sets and prefixes, the unchecked start, `until`, emit-first and visit-once. All six companies pass with the rewritten queries (re-measured after union, `where_`/`not`, presence filters and the new terminals: rows that did not change kept their numbers).

| Query | Library calls | Before | Items | Current design |
|---|---|---|---|---|
| Import | 242 | 242 | 242 | (not comparable: the current design writes per command) |
| All vertices and edges (count check, `group_count_by_label`) | 289 (288 + 1 + 0) | 1,125 | 242 | one query per kind: level partitions, sensor, formula, reverse user edges |
| Children of a node | 1 (1 + 0 + 0) | 3 | 7 | 1 Query (`has_` prefix) |
| Children of one type | 1 (1 + 0 + 0) | 2 | 7 | 1 Query (`has_<type>#` prefix) |
| Subtree of the company | 23 (23 + 0 + 0) | 27 | 22 | 7 GSI Queries, one per level, concurrent |
| Subtree of an inner node | 4 (4 + 0 + 0) | 7 | 3 | 6 GSI Queries |
| Ancestors of the deepest node (up to the root) | 8 (4 + 4 + 0) | 11 | 4 | 1 GetItem (path on the row) |
| Active sensors under a subtree | 6 (6 + 0 + 0) | 10 | 11 | 1 GSI Query (company sensor partition) |
| Users per access kind (with inherited grants) | 15 (15 + 0 + 0) | 44 | 2 | 1 GetItem (path) + 4 GSI Queries per node on the path (13) |
| A node by name | 1 (index start) | 1 | 10 | no name index: search items or load the company |
| Nodes of levels 3 and 4 | 1 (range start) | 1 | 22 | 2 GSI Queries |
| Formulas referencing a sensor | 1 (1 + 0 + 0) | 2 | 2 | no index: load the company's formulas, scan terms |
| Nodes owning those formulas | 3 (3 + 0 + 0) | 4 | 2 | as above |
| Users who reach a sensor (with inherited grants) | 21 (21 + 0 + 0) | 54 | 2 | 1 Query + 3 GSI Queries per node on the path |
| Path from a sensor to the company | 6 (3 + 3 + 0) | 13 | 4 | 1 Query (path on the sensor row) |
| Sub-meters of a main meter | 9 (9 + 0 + 0) | 10 | 8 | no reverse index: load the company's sensors |
| First 3 sensors of a node by name (`values`) | 2 (1 + 1 + 0) | 3 | 3 | 1 Query + 1 Query per sensor, sorted in memory |
| An inner node with its subtree (`emit_first`) | 4 (4 + 0 + 0) | new | 4 | 1 GetItem + 6 GSI Queries |
| 3 nodes with the most sensors (`group_count`) | 46 (46 + 0 + 0) | not expressible | 3 | 1 GSI Query (company sensor partition), counted by path in memory |
| Effective permission, deepest node (level 4), one user | 61 (60 + 1 + 0) | not expressible | 1 | 2 GetItems (user, node path) + 2 Queries (user's blocks, grants) |

- The library wins where the current design has no index (reverse references, sub-meters, name lookup) and loses on tree questions the materialized path answers in one request (ancestors, path, sensors under a subtree, inherited grants).
- Walks up read one vertex per round where `until` tests the level (ancestors, path); walks down and grant walks read no vertex at all. A walk still costs one edge query per vertex it passes and direction, where the current design answers tree questions from the materialized path in one request.
- Sub-meter chains exist (36 links in company 3) but none is longer than one link in any company.

## Corrections to the first version

- The first version measured company 2 with the tree cut at the company: its user tests compared empty sets, so "users per access kind" (8 calls) and "users who reach a sensor" (33 calls) measured walks that found nobody. Both now find the two root administrators.
- "Ancestors of the deepest node" stopped at the company; the current design's path, and now the test, go up to the root.
- "First 3 sensors of a node by name" compared two empty lists for company 10002; it now stops with a note, as the other sensor tests do.
- The table above is company 3; the company 2 numbers of the first version are not comparable (different company, no ancestor chain).

## Effective permission

GramrEMS's rule (`effective_permission`): a `blocked` edge from the user onto the node or any ancestor gives no access; otherwise the access edge on the nearest node of that chain decides; the result is clamped by the user's group. The test checks the first two parts for every imported user and company node (46 pairs for company 3, all six companies pass) against the rule read off the materialized path and the reverse user-edge keys. The snapshot has no `blocked` or `reads` edge, so the block is checked on a made-up fixture in `src/traversal.rs` (`the_nearest_grant_applies_unless_a_block_lies_on_the_path`).

One traversal per user and node:

```
v_unchecked([node])
  .not(|b| b.union(<0, 1, ..., 9 hops up>).in_e(blocked).where_(<source has the user's name>))
  .repeat_with(up, Repeat::emit_first(9))
  .in_e(any_of([administrates, reads, writes]))
  .where_(<source has the user's name>)
```

run with the `paths` terminal.

- In the language: the block check (blocked anywhere on the chain drops the node, so the result is empty), the walk up, the user's grants on the chain.
- Client-side, still: **picking the nearest grant**, the grants whose path is shortest. The missing step: an `until` whose condition may be a sub-traversal (`where_`) and that also tests the start (Gremlin's `until(..).repeat(..)`): `until(where_(in_e(grants).where_(user)))` would stop the walk at the nearest node holding a grant, and `in_e(grants)` from there is the answer.
- Workarounds with a cost: a body holds no repeat, so the block check is a union of ten fixed-length walks up (35 of the 60 edge queries for company 3; a repeat inside `not` would make it 5). There is no id filter (Gremlin's `hasId`), so the user is told apart by the `name` of the access edge's source; a user whose name another imported user shares would be skipped (none in the six companies).
- Not attempted: the clamp by the user's group, a minimum over two values, which is aggregation (out of scope).

## What could not be expressed

- Counting and grouping (resolved): vertices per label and "the n nodes with the most sensors" are `group_count_by_label` and `group_count` plus a client-side sort; there is no server-side top-n.
- Effective permission (mostly resolved): see above; the nearest-grant choice is client-side.
- `union`, `not`, a "has key" filter, `values` (resolved): all added. Label sets and prefixes, emit-first `repeat` and `until` were missing in the first version and have been added.
- Aggregation over property values (sum, mean, max), and so the group clamp.
- Starting from all vertices of a label (`V().hasLabel(..)`): there is no scan, so every query starts from an id or an index.
