# Hierarchy service: DynamoDB single-table adjacency-list baseline

Source root: `/home/sla/projects/GramrEMS`. All citations are relative to it, as `path:lines`.
Abbreviations: **M** = `crates/model/src`, **H** = `crates/services/hierarchy`, **K** = `knowledge`.
Read directly: the CDK table definition, the whole `M/repository/dynamodb/` access layer (non-test parts), `M/domain/{ids,path,sensor_sk}.rs`, `M/logic/{hierarchy,access}.rs`, `H/src/repo_fns.rs`, parts of `H/src/query.rs`, and the knowledge pages cited. Nothing was built or run. Examples use generic ids.

## 1. What are the exact PK/SK/GSI key formats and what does each item type look like?

### Takeaway
One table (`pk`, `sk`, both strings) with a single overloaded GSI `gsi1` (`gsi1pk`, `gsi1sk`, projection ALL) and one vector index. Entities are rows with `pk = sk = id`; edges are rows in the source's partition with `sk = <verb>#<target id>`; the GSI serves seven different partition families, of which the tree one is keyed "level / materialized path", not "target / source".

### Cited Findings

Table and indexes
- Table `hierarchy`: `pk` (S) / `sk` (S), on-demand billing, stream `NEW_AND_OLD_IMAGES`, PITR, deletion protection — `H/cdk/app.go:218-234`
- One GSI `gsi1`: `gsi1pk` (S) / `gsi1sk` (S), `ProjectionType_ALL` — `H/cdk/app.go:236-247`
- One vector index `search_names`: attribute `embedding`, 256 dims, cosine, search schema `company` = HASH and `kind` = INLINE_FILTER, projection INCLUDE `name,label,path,kind,daq_id`; declared through a `CfnTable` property override — `H/cdk/app.go:548-582`
- No other table or index is declared for this data; two stream consumers (bridge, search indexer) hang off the table — `H/cdk/app.go:505-519`, `H/cdk/app.go:584-618`

Id and path formats
- Node id `HN<depth 0-9>#<u32>`, root `HN0#root`; the level is part of the id and never stored separately — `M/domain/ids.rs:101-174`, `K/domain/hierarchy.md:24`
- Ids are unique per level, not globally; identity is `(level, int)` — `K/domain/hierarchy.md:45-46`
- Sensor id `S#<u32>`; user id `U#<email>` — `M/domain/ids.rs:5-49`, `M/domain/ids.rs:176-236`
- Node path: `|`-joined ancestor chain root to self, e.g. `HN0#root|HN1#10|HN2#200|HN3#1`; a sensor path is the parent path plus `|S#<n>`; stored verbatim so `begins_with` works — `M/domain/path.rs:1-8`, `M/domain/path.rs:109-117`

Item types (generic examples)

| Item | pk | sk | gsi1pk | gsi1sk | Source |
|---|---|---|---|---|---|
| Node (`type=node`) | `HN3#1` | `HN3#1` | `HN3` (level) | path `HN0#root|HN1#10|HN2#200|HN3#1` | `M/repository/dynamodb/codec.rs:597-616` |
| Tree edge parent to child (`type=edge`) | `HN2#200` (parent) | `has_<label>#HN3#1` | `HN3` (child's level) | child's path | `codec.rs:903-925` |
| Node to sensor edge | `HN3#1` | `has_sensor#S#7` | none (not projected) | none | `codec.rs:916-923` |
| User (`type=user`) | `U#<email>` | `U#<email>` | literal `user` | `U#<email>` | `codec.rs:1182-1196` |
| Access / block edge | `U#<email>` | `administrates#HN2#200`, `reads#…`, `writes#…`, `blocked#…` | `HN2#200` (target) | `administrators#U#<email>`, `readers#…`, `writers#…`, `blocks#…` | `codec.rs:884-899`, `M/domain/values.rs:55-63` |
| Sensor, active version (`type=sensor`) | `S#7` | `active#<rfc3339Z created>` | `S#HN2#200` (per company) | sensor path `…|HN3#1|S#7` | `codec.rs:963-973`, `codec.rs:114-122` |
| Sensor, history version | `S#7` | `<rfc3339Z>` | none | none | `codec.rs:1004-1016`, `M/domain/sensor_sk.rs:5-11` |
| Device lock (`type=daq_lock`) | `DAQ#<daq_id>` | `belongs_to#S#7` (+ `path` attr) | none | none | `codec.rs:1018-1047` |
| Device claim (`type=daq_claim`) | `DAQ#<daq_id>` | `claim` | none | none | `codec.rs:1058-1074` |
| Id counter (`type=counter`) | `count#HN3` or `count#S` | `count` (attrs `n`, `live`) | none | none | `M/repository/dynamodb/node.rs:24-47`, `node.rs:78-84` |
| Node formula | `HN3#1` (the node) | `formula#<energy_type>#<purpose>` | `F#HN2#200` | `<node path>#<energy_type>#<purpose>` | `codec.rs:1243-1290`, `M/repository/dynamodb/node_formula.rs:1-2,13,52` |
| Coefficient-matrix row | `HN2#200` (the company) | `weight#<node path>#<energy>#<purpose>#<sensor>` | `W#HN2#200` | `<node path>#<energy>#<purpose>#<sensor>` | `codec.rs:1341-1373` |
| Search item (no `type`) | the node's or sensor's own pk | `search` | `search#HN2#200` | path | `M/repository/dynamodb/search.rs:1-5,48-83` |

- Node row attributes beyond the keys: `name`, `created`, `updated`, `metadata` (map), `child_count` (N), optional `label` (the node's type), `schema`, `region` and other domain attributes — `codec.rs:597-625`
- The node's path is not a separate attribute: it is read back from `gsi1sk`, and the parent is derived from the path's second-to-last segment — `codec.rs:722-727`, `codec.rs:864-872`
- Schemas are not items: the per-company type graph is the `schema` attribute on the company (`HN2`) node row — `codec.rs:620-622`, `K/domain/hierarchy.md:50-59`
- Permissions are not items of their own: they are the four user-side edge kinds — `K/domain/users-and-access.md:29-37`
- Edge rows carry `name` (for a tree edge, the child's display name), `created`, and for `has_sensor` an optional `slot` — `codec.rs:910-915`, `M/logic/hierarchy.rs:273-283`
- An edge's kind is recovered only from the sk verb; a stored `kind` attribute on old rows can disagree and is ignored — `M/domain/values.rs:33-51`, `codec.rs:946-952`
- `gsi1` partition families in use: `HN<d>` (nodes and tree edges of one level, all tenants), `<node id>` (reverse user edges), `user`, `S#HN2#<cid>`, `F#HN2#<cid>`, `W#HN2#<cid>`, `search#HN2#<cid>` — rows of the table above
- The sensor GSI partition is deliberately sparse: only active sensor rows carry GSI keys; history rows and `has_sensor` edges do not — `M/repository/dynamodb/sensor.rs:152-153`, `codec.rs:916-918`
- An item missing `gsi1sk` is not indexed at all, noted as a trap for the matrix rows — `codec.rs:1357-1358`

### Inferences
- The tree GSI is not an "inverted edge" index. It is a level-partitioned materialized-path index; the reverse of a tree edge (child to parent) is never stored and is read from the child's path instead.
- Only user-side edges get a true inverted index (target as GSI partition, reverse verb + source as GSI sort key), and that inversion is a GSI projection, not a second written item.
- With projection ALL, every node, tree edge, user, user edge, active sensor, formula, weight and search item is stored twice (base + GSI).

### Gaps
- The exact string returned by `NodeFormula::sk()` was not read; the format above is taken from the delete key in `node_formula.rs:52`.
- `docs/hierarchy-and-sensors.md:408-415` describes HN-side edges with `gsi1pk` "level anchor / `S`" and a stored `kind` attribute; the current codec does not project `has_sensor` edges and writes no `kind` (`codec.rs:903-925`). That doc is partly stale; the code was taken as authoritative.

## 2. Which graph-like queries are a single Query, which need N round trips, which are precomputed?

### Takeaway
One-hop reads are a single Query or GetItem. Ancestors cost no read because the path is materialized on the node. Descendants are not a single Query: the index is partitioned by level, so a subtree costs one Query per level (at most ten levels, issued in parallel). Everything beyond one hop is either the materialized path, a per-company partition loaded whole, or client-side work.

### Cited Findings

Single request
- Get node: `GetItem pk = sk = id` — `M/repository/dynamodb/node.rs:403-422`
- Child refs (id + name, no node read): `Query pk = parent AND begins_with(sk, "has_")`, or `"has_<label>#"` for one child type; the name comes off the edge row — `node.rs:859-923`
- Direct children as full node rows, as the tree drill reads them: one GSI `Query gsi1pk = "HN<d+1>" AND begins_with(gsi1sk, <parent path>)`, keeping `type = node` rows; `label` and `child_count` on the row make leaf-ness free — `node.rs:561-591`, `H/src/repo_fns.rs:152-164`, `H/src/query.rs:557-564`
- All nodes of one level under any ancestor: the same query with the ancestor's path as prefix — `node.rs:568-585`
- Everything about one user (user row, access edges, blocks): one `Query pk = U#<email>`, replacing a GetItem plus four Queries — `M/repository/dynamodb/user.rs:233-261`, `K/systems/hierarchy-service.md` ("A query reads the caller's rows once")
- Reverse of a user edge (users blocked on a node): `Query gsi1 gsi1pk = <node id> AND begins_with(gsi1sk, "blocks#")` — `user.rs:197-231`
- All users: `Query gsi1 gsi1pk = "user"` — `user.rs:68-88`
- Active sensors under a subtree within one company: `Query gsi1 gsi1pk = "S#HN2#<cid>" AND begins_with(gsi1sk, <path prefix>)` — `sensor.rs:155-168`
- All formulas / the whole coefficient matrix of a company: `Query gsi1 gsi1pk = "F#HN2#<cid>"` / `"W#HN2#<cid>"` — `node_formula.rs:87-114`, `M/repository/dynamodb/weight.rs:134-165`
- Current version of a sensor: `Query pk = S#<n> AND begins_with(sk, "active#")`, limit 1, descending — `sensor.rs:23-49`

Precomputed / materialized
- Ancestors: parsed from the node's own path, no read — `M/logic/access.rs:12-23`
- `child_count` on each node, maintained by the add transaction and a post-delete decrement — `node.rs:187-201`, `node.rs:813-818`
- Child name duplicated onto the parent's edge row — `M/logic/hierarchy.rs:280`, `docs/hierarchy-and-sensors.md:404`
- The coefficient matrix: formulas flattened with ancestry baked in, one row per `(node path, energy type, purpose, sensor)`, replaced wholesale per company — `K/domain/node-formula.md:28,108-114`, `weight.rs:1-37`
- Search items: one extra row per node and active sensor, written by a stream consumer — `K/systems/hierarchy-search.md:29-50`

Several round trips
- Children by edge then nodes: edge Query, then `BatchGetItem` in chunks of 100 with unprocessed-key retries (2+ round trips) — `node.rs:935-1018`
- Whole subtree / all nodes of a company: one GSI Query per level, `HN2..HN9` issued concurrently and concatenated — `H/src/repo_fns.rs:391-414`; `delete_subtree` does the same per level at or below the node — `node.rs:555-559,729-752`
- Ancestor rows (for inherited schema, location, opening hours): one GetItem per ancestor, issued concurrently, deduplicated by a per-request `NodeCache` — `H/src/query.rs:814-820`, `H/src/repo_fns.rs:428-461`
- Tree drill: two rounds (caller's edges + blocks + node; then children + company schema); it was five or six sequential reads before optimisation — `H/src/query.rs:518-567`, `K/systems/hierarchy-service.md` ("A tree drill is two DynamoDB rounds")
- Top of the tree for a user: access edges, then (for a root grant) root's child edges, then one GetItem per start node, 16 at a time — `H/src/query.rs:593-624`, `M/logic/access.rs:325-348`
- Sensors on a node via edges: `Query pk = node AND begins_with(sk, "has_sensor#")`, then one Query per sensor — `sensor.rs:86-118`, `docs/hierarchy-and-sensors.md:295-298`; the HTML view avoids the N+1 by filtering the company-wide sensor listing instead — `K/systems/hierarchy-service.md` ("A node's sensor list has no read per sensor")
- Sensor by device: Query the `DAQ#` partition, then the sensor's active row — `sensor.rs:51-84`
- The "meters" table: sensors under a level, then one names Query per level the sensors pass through — `H/src/query.rs:930-998`
- Search: per readable company one vector search plus a paged filtered GSI Query, then one `get_node` per distinct hit for the access filter — `K/systems/hierarchy-search.md:156-178`

Permission checks
- `effective_permission(user, node)`: user row, target node, blocks and access edges are read concurrently (one user-partition Query + one GetItem in production); the walk over `[node] + ancestors` happens in memory: any block on the chain denies, otherwise the nearest access edge decides, clamped by the user's group — `M/logic/access.rs:124-177`, `K/domain/users-and-access.md:39-43`
- Listings are filtered client-side by `Sight`: a row is visible if its path contains a granted node id and no blocked node id — `M/logic/access.rs:350-386`

Client-side work and scans
- `begins_with` on a path over-matches (`HN3#9` matches `HN3#90`); every prefix query is followed by a segment-aware client filter — `node.rs:563-564,617-620,657-664`, `M/domain/path.rs:138-146`
- A level partition holds node rows and tree-edge rows with the same `gsi1sk`; readers must drop the edges by `type` or "decoding an edge as a node self-loops any walk" — `node.rs:587-591`
- Substring search is a `contains()` filter expression over a company's search partition, applied after `Limit`, paged 100 at a time with a 50-match cap and a 1,000-item read budget; results can be flagged incomplete — `M/repository/dynamodb/search.rs:191-277`
- The only table `Scan` found is an operator CLI backfill that recomputes `child_count` from the edges — `H/src/ops/backfill.rs:22-41`
- "Which formulas reference this node or sensor" has no index: delete loads the company's formulas, sensors and nodes and computes the detach in memory — `M/logic/hierarchy.rs:404-413`

### Inferences
- A general k-hop traversal has no support: the only multi-hop answers are ancestors (path), descendants (level fan-out), and "load the whole tenant and compute in memory" (formulas, matrix, schema checks).
- The depth cap of ten levels is what keeps the per-level fan-out bounded; in a general graph the same design would need one query per hop frontier.
- Listing direct children through the level partition reads each child twice (node row and edge row share the prefix) and discards half client-side.

### Gaps
- Read-unit and latency figures per pattern were not measured here; the knowledge page gives only request-level timings (p50 27 ms after a memory change) — `K/systems/hierarchy-service.md`.
- `H/src/query.rs` was read only around the tree, node page and meters handlers; other handlers may add patterns not listed.

## 3. How many items are written per logical node/edge, and what must be rewritten on move or rename?

### Takeaway
A node costs two new base items in one transaction (node row + parent edge row) plus two updates (level counter, parent `child_count`), and later a third item (search) from the stream. There is no move operation and no rename command; the materialized path sits in the keys of five item families, so a move would be a subtree-wide rewrite.

### Cited Findings

Writes per logical operation
- Add node: one `TransactWriteItems` with (1) counter Update conditioned on `n = :current`, (2) node Put conditioned on `attribute_not_exists(pk)`, (3) edge Put conditioned on `attribute_not_exists(sk)`, (4) parent `ADD child_count 1` — `node.rs:117-201`
- The counter is read first, the transaction retried up to 5 times on a counter race, then `Conflict` — `node.rs:27,249-307`
- Cancellation reasons are interpreted by position in the transaction (0 counter, 1 row, 2 edge, 4 device claim) — `node.rs:211,234-247`
- Search item for a node or active sensor inside a company: one more `PutItem`, written asynchronously by the stream indexer — `K/systems/hierarchy-search.md:113-143`
- Access / block edge: one unconditional `PutItem`; existence of the user and node is checked by reads beforehand, outside any transaction — `M/repository/dynamodb/edge.rs:12-52`, `M/logic/access.rs:204-261`
- User: one `PutItem` conditioned on `attribute_not_exists(pk)` — `user.rs:12-28`
- Attach sensor: the same allocation transaction with counter, sensor row, `has_sensor` edge, device lock, and device claim (Put only if absent); no parent `child_count` bump — `node.rs:164-185,376-401`
- Edit a sensor: its sort key embeds `created`, so an edit is a transaction of delete old active (must exist) + put history + put new active, plus four more operations when the device changes — `sensor.rs:170-322`, `docs/hierarchy-and-sensors.md:313-316`
- Edit a node: `UpdateItem` (not Put, so `child_count` survives) conditioned on `attribute_exists(pk) AND (attribute_not_exists(updated) OR updated = :seen)`; a missing row is 404, a stale stamp 409 — `node.rs:424-553`
- Coefficient matrix: recomputed for the whole company, diffed against existing keys, written with `BatchWriteItem` in chunks of 25, four chunks in flight — `weight.rs:21-37,82-132`

Deletes
- Delete subtree is not transactional: per-level GSI queries by path prefix, per-company sensor and formula partition queries, one GSI Query per deleted node for user edges pointing at it, then batched deletes, then counter and parent `child_count` adjustments as separate updates — `node.rs:706-821`
- "The delete spans many batches and is not transactional. Failure leaves a count one too high" — `node.rs:813-815`
- Delete user: list edges, delete each edge one by one, then the user row; sequential and non-transactional — `M/logic/users.rs:108-143`
- Delete sensor: enumerate its partition, the parent edge, the device lock and claim, then one `DeleteItem` each — `sensor.rs:324-404`

Move and rename
- "No operation changes a node's path today. If a move is ever added, it must rewrite every descendant node row and every descendant sensor's `active#` row" — `K/systems/hierarchy-search.md:238-243`
- A company's region is "never changed afterwards (moving a company needs a data copy)" — `K/domain/hierarchy.md:35-36`
- The `update_node` command carries only `id` and `metadata`; its handler calls `update_node_metadata` — `H/src/command.rs:126-130`, `H/src/dispatch.rs:238-262`; contradicted by `K/domain/users-and-access.md:65`, which lists "`update_node` (name, metadata)"
- A child is always at `parent.level + 1`, and the level is in the id — `K/domain/hierarchy.md:42-44`, `M/domain/ids.rs:166-173`
- The search indexer rewrites a node's search item on MODIFY only when the embedded text, company or path changed — `K/systems/hierarchy-search.md:125-126`

### Inferences
- Storage per node in a company: 3 base items (node, parent edge, search) and 3 GSI copies.
- Storage per user grant: 1 base item and 1 GSI copy; per sensor: active row, `has_sensor` edge, lock, claim, search item, plus one history row per edit.
- A rename, if added, would have to update the node row, the parent's edge row (which duplicates the name) and the search item; the first two are not tied together by any existing write path.
- A move, if added, would have to rewrite, for the node and every descendant: the node row's `gsi1sk`; the parent-edge row's `gsi1sk` (and delete/re-put the moved node's own edge under the new parent's pk); each active sensor's `gsi1sk` and lock `path`; each formula's `gsi1sk`; each weight row's `sk` and `gsi1sk` (a base-key change, so delete + put); each search item; and both parents' `child_count`. Crossing a company boundary also changes `gsi1pk` for sensors, formulas, weights and search items.
- A move that changes depth would change the node's primary key itself (level is in the id), and with it every edge sort key, user-edge sort key, formula term reference and path segment that names the node. The design effectively rules moves out.
- The `max` cardinality check on add reads existing children before the transaction and is not part of it (`M/logic/hierarchy.rs:340-350`), so two concurrent adds could both pass it.

### Gaps
- Whether any other command (company-file import, seed) changes a node's name was not traced beyond a grep that found no name assignment in `M/logic` or `H/src/dispatch.rs`.
- The write-unit cost per operation is not measured anywhere I read.

## 4. Which parts are generic graph mechanics and which are domain-specific?

### Takeaway
The reusable core is small: entity rows, out-edge rows in the source partition, an inverted GSI for reverse lookups, optimistic concurrency, and transactional create. Almost every efficient multi-hop read relies on domain facts (it is a tree, depth is at most ten, the tenant is always path segment 2) rather than on general graph indexing.

### Cited Findings

Generic mechanics present
- Vertex row `pk = sk = id`; out-edges as `sk = <verb>#<target>` in the source partition, so "all out-edges" and "out-edges of one label" are both `begins_with` queries — `codec.rs:597-601,884-890`, `node.rs:863-891`
- Inverted edge index for one edge family: GSI partition = target, sort = `<reverse verb>#<source>` — `codec.rs:894-897`, `docs/hierarchy-and-sensors.md:430-432`
- Reading a vertex with its whole out-edge set in one partition Query — `user.rs:242-293`
- Denormalised target property on the edge (name) to avoid the second hop read — `docs/hierarchy-and-sensors.md:404,456,466-467`
- Sparse GSI membership as a filter (only "current" rows carry GSI keys) — `sensor.rs:152-153`, `codec.rs:1004-1016`
- Versioning by sort key: `active#<ts>` for current, bare `<ts>` for history, swapped atomically — `M/domain/sensor_sk.rs:5-11`, `sensor.rs:170-247`
- Uniqueness constraint as a fixed-key row written only when absent — `codec.rs:1058-1067`
- Optimistic concurrency on a vertex by an `updated` stamp — `node.rs:434-443`
- Degree counter kept on the vertex inside the edge-creating transaction — `node.rs:187-201`
- Batch plumbing: `BatchGetItem` 100 with unprocessed-key retry and request-order replay; `BatchWriteItem` 25 with retry — `node.rs:925-995`, `weight.rs:39-80`
- Storage injected into pure logic as async closures, with an in-memory `Store` mirroring the table for tests — `M/logic/hierarchy.rs:1`, `H/src/repo_fns.rs:1-3`, `M/repository/memory.rs:1-2`
- Derived indexes maintained from the table stream by a separate consumer, with conditional deletes to survive unordered records — `K/systems/hierarchy-search.md:113-143`

Domain-specific
- Level encoded in the id and used as the GSI partition; fixed levels `HN0..HN9` — `M/domain/ids.rs:51-99`, `codec.rs:110-112`
- Materialized path as GSI sort key; only valid because the structure is a strict tree with one parent — `M/domain/path.rs:1-8`, `K/domain/hierarchy.md:42`
- Tenant sharding by the `HN2` path segment for sensors, formulas, weights, search — `M/domain/path.rs:186-200`, `codec.rs:114-128,1232-1252`
- Edge kinds are a closed enum (`has_<label>`, `has_sensor`, `administrates`, `reads`, `writes`, `blocked`); only `has_<label>` is open-ended — `M/domain/values.rs:8-21`
- Two edge encoders: user-side edges get the inverted GSI keys, tree edges get level/path keys — `M/repository/mod.rs:16-88`
- Permission semantics (nearest edge on the ancestor chain, block wins, clamp by group) — `M/logic/access.rs:124-177`
- Per-company schema as a type graph that constrains which child types and metadata are allowed — `K/domain/hierarchy.md:50-64`
- Sensors, device locks, formulas, coefficient matrix, trigram vector search — `K/domain/sensor.md:71-80`, `K/domain/node-formula.md:108-114`, `K/systems/hierarchy-search.md:57-63`

### Inferences
- Relationships that are not tree or access edges are not modelled as edges at all: `sub_meter_of` is an attribute on the sensor row (`codec.rs:994-997`) and formula term references live inside a list attribute (`codec.rs:1260-1269`). Neither has a reverse index, which is why their reverse lookups load the whole company.
- There is no generic property index: lookup by attribute value exists only for name (search items), device id (lock partition) and node type (edge label prefix in the sort key).
- The edge label in the sort key prefix (`has_<label>#`) is the one place where the design already behaves like a labelled-adjacency index: "children of type X" is a key condition, not a filter.

### Gaps
- No evidence of a query language or generic traversal API; every read pattern is a hand-written repository function. Whether one was ever considered is not recorded in the pages read.

## 5. What limitations or workarounds are visible in code comments, knowledge pages or tests?

### Takeaway
The recurring strains are GSI eventual consistency, non-transactional cascades that leave orphans or drifted counters, client-side fixes for prefix matching and mixed row types, and the fact that paths in keys make structural change expensive enough that it is simply not offered.

### Cited Findings
- GSI lag: after a company listing, sensors are re-read by id because "the company listing came from an index that can lag, and a stale `created` would leave two active rows" — `H/src/repo_fns.rs:331-333`
- GSI lag: the seed plans from what it just wrote "so planning does not depend on index lag" — `H/src/ops/seed.rs:963-964`
- Prefix over-match workaround, stated three times — `node.rs:563-564,657-664`, `H/src/repo_fns.rs:376-377`, `M/domain/path.rs:179-184`
- Mixed row types in a level partition must be filtered or walks self-loop — `node.rs:587-591`
- `child_count` can drift: decrement after delete is a separate best-effort update; a CLI backfill scans the table to repair it — `node.rs:813-857`, `H/src/ops/backfill.rs:22-41`
- A Put on a node would erase `child_count`, hence UpdateItem with per-attribute SET/REMOVE — `node.rs:475-478`
- Orphaned user edges: edges onto nodes deleted before the cascade was added "still exist and count as root's" — `K/domain/users-and-access.md:45-47`
- Orphaned search items: `--reindex` "does not sweep orphans"; a removed sensor's orphan shows until deleted by hand — `K/systems/hierarchy-search.md:232-236`
- Stream records of one transaction are unordered, so consumers use conditional deletes keyed on the source row's sort key — `K/systems/hierarchy-search.md:128-132`, `K/systems/cross-account-bridge.md:86`
- A sensor edit is a REMOVE + INSERT in the stream, not a MODIFY, because the version timestamp is in the sort key — `K/systems/hierarchy-service.md` ("An edit is not a MODIFY in the hierarchy stream")
- Derived data stored on the entity row would be lost on every whole-item write, so search data lives in a separate row — `K/systems/hierarchy-search.md:48-50`
- IAM cannot restrict a writer to one sort key; code confines the indexer to `sk = search` rows — `K/systems/hierarchy-search.md:141-143`
- Filter-after-limit in the substring search, with read budget and an "incomplete" flag — `search.rs:191-219`, `K/systems/hierarchy-search.md:164-167`
- Vector index: creation took about 25 minutes on a 354-item table; projection excludes the class attribute, so a similarity-only hit lacks it; CloudFormation cannot adopt a hand-made index — `K/systems/hierarchy-search.md:95-97,249,272-278`
- Per-request memoisation was added to stop reading the same node and user rows repeatedly; the drill went from five or six sequential reads to two rounds — `K/systems/hierarchy-service.md` (2026-11-07 entries), `H/src/repo_fns.rs:428-535`
- At 256 MB "concurrent DynamoDB calls queued behind the CPU share"; memory was doubled — `K/systems/hierarchy-service.md` ("512 MB, not 256")
- `TransactionConflict` is treated like a failed condition (retry or 409), never a 500 — `node.rs:228-232`
- Some listings silently skip rows that fail to decode (`.ok()`), others propagate; the choice is per function — `user.rs:83-86`, `node_formula.rs:81-84` versus `node.rs:566-567`, `sensor.rs:163-167`
- Node history is designed but not built: append-only `v#<ts>` snapshot rows beside the current row, no GSI keys on version rows; whole-tree-as-of-T is deferred because it needs versioned edges — `K/domain/hierarchy.md:74-78`, `docs/superpowers/specs/2026-07-01-hierarchy-node-time-versioning-design.md` (context and non-goal sections)
- An older design doc still describes children as "Query then GetItem per child" and delete as walking edge rows; current code uses BatchGetItem or the level partition, and path-prefix queries for delete — `docs/hierarchy-and-sensors.md:451-474` versus `node.rs:935-1018,706-752`

### Inferences
- GSI partitions `HN<d>` and `user` are global across all tenants (`codec.rs:110-112,1193`), while sensors, formulas, weights and search were sharded per company. The level partitions are the likely scaling limit; the code comments justify the per-company shard for sensors but say nothing about nodes.
- One counter item per level serialises all node creation at that level (5 retries, then a 409). Acceptable for human-paced edits, not for bulk graph loads.
- Consistency is strong only inside the single create/replace transactions. Cascades, existence checks before edge writes, cardinality checks and derived rows (search, matrix, counts) are all eventually or best-effort consistent.
- For the new design, the baseline shows what an adjacency list gives for free (labelled out-edges, optional inverted GSI) and what it does not: reverse traversal for all edge types, property lookup, and any traversal deeper than one hop without either a materialized path (tree only) or loading a whole tenant.

### Gaps
- `H/tests/` (HTML golden tests) and the `#[cfg(test)]` modules were not read for further workarounds; only non-test code and comments were.
- The bridge and search-indexer crates were read through their knowledge pages only, not their source.
- No table size, item count per partition, or throttling incident is recorded in the pages read, so the hot-partition concern is unverified.
- The advisor review step was unavailable (rate-limited); these notes had no second-pass review.
