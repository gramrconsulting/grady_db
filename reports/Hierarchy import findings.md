# Hierarchy import findings

> Historical (written with the closure index, removed 2026-12-06): every tree is now indexed by path through membership items. On company HN2#3 the import then wrote 904 transaction operations and 612 items, against 1153 and 861 with closure items; tree reads cost one or two calls as below, plus one index query.

One real company with its ancestor chain imports cleanly and every traversal matches the current design's answer: no library bug was found. Label sets and prefixes, an unchecked start, `until`, emit-first and visit-once repeats (added after the first measurement) bring one-hop questions down to the current design's one request and walks to one edge query per vertex, plus one vertex read per round where `until` tests a level. Presence filters, `where_`/`not`, `union` and the `count`, `values` and `group_count` terminals (added after that) replace client-side counting and make the effective permission expressible except for picking the nearest grant. Declared trees with a closure index (added last) answer the tree questions the materialized path answers in one request in one or two storage calls as well, and the `nearest` step makes the effective permission one traversal with no client-side choice. Edge hops read by key, `has_id` and `Labels::only` (added last) bring the effective permission of one user on one node to 3 storage calls (the current design needs 4) and the grant questions to one query per node on the path. What remains is aggregation over values and the group clamp; the closure index is paid for at write time (about 1.5 times the transaction operations of the import). Since vertex ids may hold `#` and values may be floats, lists and maps, source ids and attributes import one to one; only null map entries are left out.

Setup: `emulator/export-hierarchy.sh gramr_dev eu-central-1` (one read-only Scan, 2,026 items after dropping search items), then `emulator/test.sh --test hierarchy` (`RUST_TEST_NOCAPTURE=1` in front prints the cost rows). Company `HN2#3` (the richest formula set) unless `HIERARCHY_COMPANY` says otherwise; all six companies in the snapshot pass (3, 1, 2, 4, 999, 10002). What stays vacuous, by company:

- No formula: 1, 999, 10002 ("formulas referencing a sensor" stops with a note).
- No sub-meter: 1, 999, 10002 ("sub-meter chains" stops).
- No active sensor: 10002 (the sensor, path, reach and ordered-sensor tests stop).
- Access kinds: `reads` and `blocked` have no edge anywhere in the snapshot, `writes` only onto company 1, so those kinds compare empty sets (noted) for every company but `writes` of company 1. `administrates` is found for every company (two users administrate the root).

## What was imported (company 3)

- 96 vertices: 25 nodes (23 in the company, labels company, building, meter, district_heating_substation, heat_pump, boiler, pv_array; plus the root, label node, and its partner node), 56 active sensors, 13 formulas, 2 users.
- 146 edges: 24 tree edges (22 in the company, plus `has_partner` and `has_company` down the ancestor chain), 56 `has_sensor` (14 with a slot), 13 `has_formula`, 15 `references` (all to sensors), 36 `sub_meter_of`, 2 `administrates` (onto the root).
- 358 storage calls: one per vertex, one per edge, plus one batch read per tree edge (116); 0 edge transactions cancelled by a conflict at 16 writes in flight (emulator). Edges go in wave by wave down the trees, since a child is attached only as a leaf.
- Trees declared: `nodes` (every `has_<type>` edge but `has_formula`, parent at the source: 24 node edges and 56 sensor edges) and `meters` (`sub_meter_of`, parent at the target: 36 edges). `has_formula` is left out: a formula hangs off a node but is no part of the hierarchy, and no tree question asks for formulas below a node.
- The ancestor chain is found by walking the parents' tree edge rows up from the company; only the one tree edge per ancestor that leads to the company is imported, not its siblings.
- Not imported, whole snapshot: 1,021 weight rows, 211 device locks, 100 device claims, 6 counters, 239 sensor rows (history or other companies), 1 user (its only grant is onto another company), and the other companies' nodes, edges and formulas.
- Value indexes declared: `name` (equality), `level` (range).
- Properties: every attribute of the row but the layout ones (`pk`, `sk`, `gsi1pk`, `gsi1sk`, `type`), as it is: a number as an integer when its text is integral, else a float; lists and maps whole (the company `schema`, `location`, `activities`, `buildings`, `revenue`, `grid_tariff`, `metadata` as a map, a formula's `terms`). Company 3: 96 vertices carry 732 source attributes, 49 of them lists or maps, holding 25 floats; 14 null map entries left out. `imported_vertices_carry_their_source_attributes` checks every one against its source row (all six companies pass).

## Bugs found in the library

- None. Checked beyond the tests: every node and sensor name of five companies (non-ASCII included) is found by its equality index start.

## Friction

- **`#` in ids (resolved):** every source id has one (`HN3#1`, `S#7`, `U#<email>`, the formula key `formula#<energy>#<purpose>`). The import escaped `%` as `%25` and `#` as `%23`, so ids no longer read like the source's. Now any non-empty text is a vertex id: the library escapes ids inside its keys (`%` as `%25`, `#` as `%23`) and unescapes them on the way out, so the import takes source ids as they are.
- **No float (resolved):** formula coefficients are floats in the source domain and `scale` is a decimal. Company 3 has 25 non-integer numbers, all inside dropped lists and maps (`activities` quantities, `location` coordinates), so none was imported; the mapping would have stored a top-level one as text. Now `Value::Float` holds a finite f64 (stored as 8 bytes, so it reads back exactly and never as an integer); the import turns a number with a fraction into a float. All 48 fractional numbers of the snapshot (at most 17 significant digits) convert to an f64 without loss, and every imported one reads back equal.
- **Nested attributes dropped (resolved):** the company's `schema` map (its type graph), the `activities` list and any `location` or other map had no place in a property value, and `metadata` was flattened as `metadata.<key>`. Now `Value::List` and `Value::Map` hold them as DynamoDB lists and maps; the import keeps each whole, `metadata` as a map. (`prices` does not occur in the snapshot.)
- **Integral floats read as integers (new):** DynamoDB numbers carry no type and store 1.0 as 1, so the import cannot tell an integral float from an integer: it makes integral texts integers. `quantity` holds 48 integral and 14 fractional numbers across the snapshot, so it imports as a mix of integers and floats; as integers and floats are separate types in the library, a predicate on one misses the other (`has_where(quantity, gt(2.5))` skips a quantity of 3). No query of these tests filters on it.
- **Nulls (new):** there is no null value. The snapshot's only nulls are map entries (31: `location.unit` and `location.address_area`, two inside `buildings`); the import leaves them out, which reads as a missing key.
- **No label set or label prefix (resolved):** "children" means any `has_<type>` edge except `has_sensor`, which the current design gets from one `begins_with(sk, "has_")`. The graph had to take `out(None)` and drop sensors and formulas by a vertex filter, a vertex read per hop. Now `out(Labels::prefix(has_).except([has_sensor, has_formula]))` is one query per node and reads no vertex, as the current design's query; walks up take `in_(Labels::prefix(has_))`, since only the parent's edge into a node or sensor starts with `has_`.
- **No union, no emit-first repeat (resolved):** sensors under a subtree took two traversals, users who reach a sensor three, users per access kind two per kind. Now each is one traversal: `Repeat::emit_first` keeps the start node, `Labels::any_of` follows all grant labels in one hop, and users per access kind takes the access edges of every kind in one `in_e` and tells them apart by label. "A node with its subtree" is `emit_first` too (one traversal, 4 calls). `union` now exists (`|b| b` is the identity branch), but a branch is a body and holds no repeat, so "itself plus descendants" stays `emit_first`; union is what makes the block check of the effective permission expressible (below).
- **No counting or grouping (resolved):** the count check tallied labels of returned vertices and edges client-side, and "the n nodes with the most sensors" could not be asked. Now `group_count_by_label` returns the counts (same 289 calls), and `group_count` over `out_e(has_sensor).out_v()` counts sensors per node (46 calls, one tree and one sensor query per node); the top 3 is a sort of that map.
- **No `values` (resolved):** the first 3 sensor names needed whole vertices; `values(name)` returns the names in the order of `order` (same 2 calls).
- **No `until` (resolved):** "up to the company" was a bound of 9 rounds plus a `has(level, 2)` filter afterwards, so the walk ran on to the root. Now `Repeat::until(has(level, 2), 9)` stops there, and the ancestors are the one path of `until(has(level, 0), 9)`.
- **No visited set across rounds (resolved):** walking the whole company (`repeat_emit(both().dedup(), 8)`) re-read every vertex's edges each round: 1,122 edge queries for 242 vertices and edges. `Repeat::emit_first(50).visit_once()` queries each of the 96 vertices once per direction (192), plus 96 for listing their edges: 288.
- **Start existence read (resolved):** every `Traversal::v` start read its start vertex, so a single hop was 1 edge query and 1 vertex batch. Every subject of these tests is known to exist, so they start with `Traversal::v_unchecked`, which reads nothing: a hop is 1 query.
- **Permission questions query every ancestor per label (resolved):** the effective permission walked the node's ancestors cheaply through the tree, then ran an edge query per ancestor and grant label (15 of its 25 calls on the deepest node), although it only asks whether known edges (user, label, node) exist; the user was told apart by the name of the edge's source, as there was no id filter. Now `in_e_from(labels, [user])` reads those edges by key: the blocked edges on the node and its ancestors are one BatchGetItem, the grants on all of them another, and the grants on the nearest node come from the run's cache, so it is 3 calls (node read, blocks, grants) for every pair of all six companies, asserted in the test. The questions that do not know the users in advance (users per access kind, users who reach a sensor) take one unlabelled query per node on the path filtered in memory, `Labels::all().only(grants)`, instead of one per label: 13 to 4 and 16 to 6.
- **Concurrent edge writes:** edges sharing a vertex update its degree in their transactions. The import retries `Conflict`; the emulator produced none, real DynamoDB is expected to (not measured).
- **Stale reads before a write (resolved):** the tree read before each edge write was eventually consistent, so on real DynamoDB a read lagging the previous wave could refuse a vertex just written, or in `remove_edge` skip a detach. Now the reads a write is computed from are strongly consistent (`Read::Strong`): same 116 calls for company 3, twice the read units. The emulator reads every write either way, so the import's results are unchanged.
- **Limits not hit:** the longest key is far below 1,024 bytes, a vertex write is at most 3 transaction items, and a tree edge write 4 operations plus one per ancestor of the child (at most 10, for a sensor under a level-9 node), far below 100.
- **Tree questions cost a walk (resolved):** ancestors, the path to the company, a subtree and the sensors under it took one edge query per vertex per level (8, 6, 23 and 6 calls), where the current design reads its materialized path in one request. Now the import declares the node tree and the sub-meter forest, and the library keeps a closure index in the edge transactions: `ancestors(nodes)` reads the start vertex only (1 call), `descendants(nodes, Some(sensor))` is one query of the node's closure partition (1 call), a subtree of nodes is that query plus one batch to leave sensors out (2), and the path to the company is the ancestors from the company's level ordered by level (2). The price is paid at write time (below).
- **Tree cut at the company (resolved):** grants on the root or an HN1 node apply to the company in the current design (two users administrate the root), but the first import stopped at the company, so the user tests compared empty sets for every company but 1. The import now takes the ancestor chain and every access edge onto it, and the user tests count inherited grants by walking up to the root.
- **Test plumbing:** `emulator/test.sh` appends `-- --include-ignored`, so `--nocapture` cannot be passed; use `RUST_TEST_NOCAPTURE=1`.

## Cost (company 3)

Storage calls of the library (edge queries + vertex batches + index or closure queries) against the DynamoDB requests of the current design, per the baseline notes. "Before trees" is the measurement before the closure index; "First" the first measurement, without label sets and prefixes, the unchecked start, `until`, emit-first and visit-once. All six companies pass with the rewritten queries.

"Before key reads" is the measurement before edge hops by key, `has_id` and `Labels::only`; edge batches (BatchGetItem of edge keys) are listed apart. Re-measured after ids with `#`, floats and nested values went in: every number of "Library calls" is unchanged. No query became cheaper or simpler: none of them relied on the escaped ids or on the attributes that had been dropped, so none was rewritten; the one new row is the attribute check. Re-measured again, all six companies, after the read a write is computed from became strongly consistent: every number of "Library calls" and of the write cost table is unchanged and no query was rewritten (queries still read eventually); the import's tree reads now cost twice the read units each.

| Query | Library calls | Before key reads | Before trees | First | Items | Current design |
|---|---|---|---|---|---|---|
| Import (storage calls) | 358 (242 writes + 116 strongly consistent tree reads) | same | 242 | 242 | 242 | (not comparable: the current design writes per command) |
| All vertices and edges (count check, `group_count_by_label`) | 289 (288 + 1 + 0) | same | 289 | 1,125 | 242 | one query per kind: level partitions, sensor, formula, reverse user edges |
| Children of a node | 1 (1 + 0 + 0) | same | 1 | 3 | 7 | 1 Query (`has_` prefix) |
| Children of one type | 1 (1 + 0 + 0) | same | 1 | 2 | 7 | 1 Query (`has_<type>#` prefix) |
| Subtree of the company (`descendants`, sensors left out) | 2 (0 + 1 + 1) | same | 23 | 27 | 22 | 7 GSI Queries, one per level, concurrent |
| Subtree of an inner node | 2 (0 + 1 + 1) | same | 4 | 7 | 3 | 6 GSI Queries |
| Ancestors of the deepest node (up to the root, `ancestors`) | 1 (0 + 1 + 0) | same | 8 | 11 | 4 | 1 GetItem (path on the row) |
| Active sensors under a subtree (`descendants` of label sensor) | 1 (0 + 0 + 1) | same | 6 | 10 | 11 | 1 GSI Query (company sensor partition) |
| Users per access kind (with inherited grants) | 4 (3 + 1 + 0; `only`, one query per node) | 13 (12 + 1 + 0) | 15 | 44 | 2 | 1 GetItem (path) + 4 GSI Queries per node on the path (13) |
| A node by name | 1 (index start) | same | 1 | 1 | 10 | no name index: search items or load the company |
| Nodes of levels 3 and 4 | 1 (range start) | same | 1 | 1 | 22 | 2 GSI Queries |
| Formulas referencing a sensor | 1 (1 + 0 + 0) | same | 1 | 2 | 2 | no index: load the company's formulas, scan terms |
| Nodes owning those formulas | 3 (3 + 0 + 0) | same | 3 | 4 | 2 | as above |
| Users who reach a sensor (with inherited grants) | 6 (5 + 1 + 0; `only`, one query per node) | 16 (15 + 1 + 0) | 21 | 54 | 2 | 1 Query + 3 GSI Queries per node on the path |
| Path from a sensor to the company (`ancestors`, `order` by level) | 2 (0 + 2 + 0) | same | 6 | 13 | 4 | 1 Query (path on the sensor row) |
| Sub-meters of a main meter (`descendants` in `meters`) | 1 (0 + 0 + 1) | same | 9 | 10 | 8 | no reverse index: load the company's sensors |
| First 3 sensors of a node by name (`values`) | 2 (1 + 1 + 0) | same | 2 | 3 | 3 | 1 Query + 1 Query per sensor, sorted in memory |
| An inner node with its subtree (union with `descendants`) | 2 (0 + 1 + 1) | same | 4 | new | 4 | 1 GetItem + 6 GSI Queries |
| 3 nodes with the most sensors (`descendants`, `nearest` non-sensor, `group_count`) | 3 (0 + 2 + 1) | same | 46 | not expressible | 3 | 1 GSI Query (company sensor partition), counted by path in memory |
| Effective permission, deepest node (level 4), one user (`nearest`) | 3 (0 + 1 + 0, plus 2 edge batches; hops by key) | 25 (23 + 2 + 0) | 61 | not expressible | 1 | 2 GetItems (user, node path) + 2 Queries (user's blocks, grants) |
| Every imported vertex with its attributes (`vertices`) | 1 (0 + 1 + 0) | same | new | new | 96 | per kind: level partitions, sensor and formula queries, a GetItem per user |

- Tree questions now cost what the materialized path costs, or one call more: ancestors 1 against 1, sensors under a subtree 1 against 1, the path to the company 2 against 1 (the second call reads the levels to order by), a subtree 2 against 7 (the second call reads the vertices to leave sensors out: node labels vary, so no one label prefix selects nodes).
- Grant questions: the effective permission reads the user's blocks and grants on the whole path by key (3 calls against the current design's 4); users per access kind and users who reach a sensor query each node on the path once (4 and 6 against 13 and 16 requests), as they do not know the users in advance.
- The library still wins where the current design has no index (reverse references, sub-meters, name lookup).

### Write cost of the closure index

Per source item imported, transaction operations and items written, without the trees (as before) and with them, from the import's own count (an edge write is 2 edge items and 2 vertex updates, plus one closure item per ancestor of its child):

| Company | Source items | Storage calls | Operations per source item | Items written per source item | Closure items |
|---|---|---|---|---|---|
| 3 | 178 | 242 -> 358 | 4.43 -> 6.48 | 2.79 -> 4.84 | 365 |
| 1 | 33 | 33 -> 46 | 3.09 -> 4.48 | 2.12 -> 3.52 | 46 |
| 2 | 178 | 221 -> 338 | 4.06 -> 6.47 | 2.60 -> 5.01 | 429 |
| 4 | 150 | 187 -> 268 | 3.99 -> 5.97 | 2.58 -> 4.56 | 297 |
| 999 | 87 | 87 -> 128 | 3.03 -> 4.85 | 2.05 -> 3.86 | 158 |
| 10002 | 13 | 13 -> 17 | 3.31 -> 4.08 | 2.38 -> 3.15 | 10 |

- The extra storage call per tree edge is the batch read of both ends before the write. Operations grow by about half, items written by about three quarters: a sensor under a level-5 node writes 6 closure items.

## Corrections to the first version

- The first version measured company 2 with the tree cut at the company: its user tests compared empty sets, so "users per access kind" (8 calls) and "users who reach a sensor" (33 calls) measured walks that found nobody. Both now find the two root administrators.
- "Ancestors of the deepest node" stopped at the company; the current design's path, and now the test, go up to the root.
- "First 3 sensors of a node by name" compared two empty lists for company 10002; it now stops with a note, as the other sensor tests do.
- The table above is company 3; the company 2 numbers of the first version are not comparable (different company, no ancestor chain).

## Effective permission

GramrEMS's rule (`effective_permission`): a `blocked` edge from the user onto the node or any ancestor gives no access; otherwise the access edge on the nearest node of that chain decides; the result is clamped by the user's group. The test checks the first two parts for every imported user and company node (46 pairs for company 3, all six companies pass) against the rule read off the materialized path and the reverse user-edge keys. The snapshot has no `blocked` or `reads` edge, so the block is checked on a made-up fixture in `src/traversal.rs` (`the_nearest_grant_applies_unless_a_block_lies_on_the_path`).

One traversal per user and node, nothing left to the client:

```
v_unchecked([node])
  .not(|b| b.union(|u| u.branch(|b| b).branch(|b| b.ancestors(nodes))).in_e_from([blocked], [user]))
  .nearest(nodes, |b| b.in_e_from([administrates, reads, writes], [user]))
  .in_e_from([administrates, reads, writes], [user])
```

run with the `edges` terminal; the access kinds are the labels of the edges found.

- In the language: the block check (blocked on the node or any ancestor drops the node), and the nearest grant (resolved): `nearest(tree, sub)` moves to the node itself or its nearest ancestor from which `sub` yields something (Gremlin's `until(sub).repeat(..)`, the start tested too), so picking the grants on the shortest path is no longer client-side.
- The block check is one union of the node and its ancestors (resolved: it was a union of ten fixed-length walks up, 35 of the 60 edge queries). Company 3, deepest node: 25 calls instead of 61 at the time, of which 15 were the three grant labels queried on each of the 5 candidates for `nearest` (now read by key, above).
- Edges by key (resolved): the user and the nodes are known, so every candidate edge is a key. Company 3, deepest node: 3 calls (the node's read for its ancestors, one batch of 5 blocked keys, one of 15 grant keys); the last hop's 3 keys were read inside `nearest`. A block found ends it after 2.
- Id filter (resolved): the user was told apart by the `name` of the access edge's source, skipping a user whose name another shared. The hops by key take the user's id, and `has_id` filters by id with no read; every user is checked now.
- Not attempted: the clamp by the user's group, a minimum over two values, which is aggregation (out of scope).

## What could not be expressed

- Counting and grouping (resolved): vertices per label and "the n nodes with the most sensors" are `group_count_by_label` and `group_count` plus a client-side sort; there is no server-side top-n.
- Effective permission (resolved): see above; the nearest grant is the `nearest` step.
- `union`, `not`, a "has key" filter, `values` (resolved): all added. Label sets and prefixes, emit-first `repeat` and `until` were missing in the first version and have been added.
- Aggregation over property values (sum, mean, max), and so the group clamp.
- Starting from all vertices of a label (`V().hasLabel(..)`): there is no scan, so every query starts from an id or an index.

## What a source row still cannot hold

- A null: the 31 null map entries are left out (above).
- The integer or float type of an integral number: DynamoDB does not keep it, so the import guesses integer (above).
- The layout attributes (`pk`, `sk`, `gsi1pk`, `gsi1sk`, `type`) are left out by choice: the graph's own keys and labels replace them.
