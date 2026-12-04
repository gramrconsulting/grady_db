# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

`graph_ddb` is a Rust library experimenting with a graph database built on top of DynamoDB.
The model is Datomic on DynamoDB: Datomic stores its indices in DynamoDB tables and answers Datalog over them.
Here, the indices are DynamoDB items too, but the query language is graph-oriented, Gremlin-like (traversals such as `V(ids).out(..).has(..)`), not Datalog.

Research and open questions: `reports/Graph index design on DynamoDB.md` (notes in `research_notes/`).

## Design decisions

Record decisions here as they are made. Counts (other than a vertex's degree) are still open.

- **Deployment:** the library must work from both short-lived callers (Lambda, no warm cache) and long-lived processes. Nothing may depend on a warm cache or a background process.
- **No transactor:** no single serial writer as in Datomic. Writers are independent and use DynamoDB's own conditional writes and transactions where atomicity is needed.
- **Edge identity:** no parallel edges. An edge is identified by (source, label, target); there is no separate edge id.
- **Index layout (candidate B in the report):** each edge is two base-table items, always written in one DynamoDB transaction.
  - Vertex: `pk = V#<id>`, `sk = V`, attributes `label` (string), `props` (map), `degree` and `revision` (numbers; storage bookkeeping, never properties).
  - Out-edge: `pk = V#<source>`, `sk = O#<label>#<target>`, attribute `props` (map).
  - In-edge: `pk = V#<target>`, `sk = I#<label>#<source>`, attribute `props` (a copy). Target-first, so `in()` works with or without a label.
  - `#` is not allowed in vertex ids or labels, and a label prefix ends with `#`, so `knows` never matches `knowsx`.
  - No GSI for the reverse edge. Counts are still open.
- **Value index:** base-table items, no GSI. For each property whose key the caller declares, `pk = P#<property key>#<S|I|B>#<value>`, `sk = V#<id>`, written in the same transaction as the vertex.
  - Equality only: the value is in the partition key, so range lookups (`age > 30`) need a second layout.
  - Declared by the caller: `Indexes` (a map from `PropertyKey` to `IndexKind`: `Equality`, `Range` or `Both`) passed to `add_vertex`, `Traversal::v_has` and `Traversal::v_has_where`, which refuse a key without the index they need. Nothing is stored in the table.
  - No backfill: a vertex added before a key was declared, or by a writer with a different declaration, is missing from the index, and a lookup cannot tell.
  - `update_vertex` and `delete_vertex` replace or remove the index items in the vertex's transaction, so an index item never outlives or contradicts its vertex; index starts skip the existence read.
  - All vertices sharing one key and value sit in one partition, and an index start reads all of it.
- **Range index:** base-table items, no GSI, written in the vertex's transaction beside any equality item. `pk = R#<property key>#<S|I>`, `sk = <ordered value>\0<id>`.
  - Integers: the value with its sign bit flipped, as 16 hex digits, so byte order is numeric order. Strings: themselves (byte-wise UTF-8, DynamoDB's order).
  - NUL (`keys::END`) ends the value: it sorts below every other character, so a value sorts before its extensions, and the id is everything after the first NUL. Text under a range-declared key may not contain NUL: `add_vertex` refuses it with `NulInRangeText`, writing nothing.
  - Every item of value v sorts strictly between `v\0` and `v\u{1}`, so each predicate maps (`keys::range_of`) to a `KeyRange` with inclusive, optionally open bounds that never equal an item: one DynamoDB key condition (`BETWEEN`, `>=`, `<=`).
  - Bools are not range-indexed: a bool under a range-declared key gets no range item.
  - All vertices with one key and value type share a partition (a `shortcut:`); bucket when it gets hot.
  - Same limits as the equality index: no backfill, a delete must remove the items, the start skips the existence read.
  - Provisional (Claude's choice): the `R#` prefix, the NUL terminator and hex integer encoding, inclusive-only `KeyRange` bounds, and a reversed `between` answered with nothing and no query (DynamoDB refuses `BETWEEN` with lower > upper).
- **Edge properties:** an edge carries a `Properties` map; its identity stays `Edge` (source, label, target). `EdgeWithProperties` pairs the two.
  - Both edge items hold a copy in `props`, so `logic::edges` returns them in either direction from the one query. No new items, no index on edge properties.
  - `add_edge(edge, properties, ..)` writes them on both items in the edge's transaction; refusals as before, nothing written.
  - `update_edge(edge, changes, ..)`: same `changes` format as `update_vertex`. One transaction of two Updates, each conditioned on `attribute_exists(pk)`, with one `SET props.#pN` / `REMOVE props.#pN` per changed key. No read, so updates of different properties never overwrite each other (concurrent ones may still be cancelled as `Conflict`; retry). Missing edge: `EdgeMissing`, nothing written. Degrees and revisions untouched.
  - `remove_edge` deletes both items with their properties; a re-added edge starts with only its new properties.
  - Ports: `logic::edges` reads through `query_edges_fn` returning `keys::EdgeItem` (key plus stored props; adapter `query_edges`). Index starts and range starts keep their key-only ports (`query_prefix`, `query_range`).
  - Provisional (Claude's choice): the names `EdgeWithProperties`, `EdgeItem`, `EdgeUpdate`, `CorruptEdge` (a stored edge property key that does not parse); `add_edge` takes the properties as a separate argument; an empty `props` map is always written, so per-property `SET props.#k` works; an empty change set still checks the edge exists (`SET props = props`); all changes in one update expression (a `shortcut:`, DynamoDB caps expressions at 4 KB).
  - Traversal hops (edge steps and `out`/`in_`/`both` alike) read through `query_edges`; the key-only prefix port serves only the value-index start.
- **Duplicate edge:** adding an edge that already exists is refused with `EdgeExists`; it is not an idempotent upsert.
- **Vertices:** a vertex has an id, a label and properties. `add_edge` requires both vertices to exist, checked in the same transaction as the edge pair (the degree updates carry the existence condition).
- **Degree counter:** `degree` on the vertex item counts the edge items in its partition (a->b counts 1 on each, a self-loop 2 in one update, as a transaction may not touch an item twice). `add_edge` adds to it and `remove_edge` subtracts, in the edge's transaction; it exists so `delete_vertex` can require zero edges atomically.
- **remove_edge:** one transaction deletes both edge items (each must exist) and decrements the degrees; a missing edge is `EdgeMissing`, nothing written.
- **update_vertex(id, changes, indexes, ..):** `changes` maps a key to `Some(value)` (set) or `None` (remove); label and id are immutable. Read, compute, then one transaction: the vertex `Update` (`SET props, revision`, condition `revision = read revision`, so `degree` is untouched) plus delete/put of exactly the index items of properties whose value changed. Edge writes never bump the revision.
  - Refusals: `VertexMissing`; `Conflict` (revision moved on); `NulInRangeText`; `TransactionTooLarge(n)`.
  - The 100-operation check runs before any storage call, so it uses an upper bound: 1 + 2 per declared index kind per changed key. Updates near the limit whose old values had fewer items are refused although they would fit.
- **delete_vertex(id, indexes, ..):** read, then one transaction deleting the vertex item (condition `revision = read revision AND degree = 0`) and its index items. Refusals: `VertexMissing`, `Conflict` (checked before the degree), `VertexHasEdges`. No cascade: the caller removes edges first, since a cascade over more than 100 items cannot be atomic.
- **Conflicts:** a stale revision and a DynamoDB `TransactionConflict` cancellation (another transaction on the same item) are both `GraphError::Conflict`: nothing was written; read again and retry. Every adapter transaction maps it; a failed condition wins over a conflict.
- **Indexes at update/delete time:** index items are computed from the `Indexes` passed to `update_vertex`/`delete_vertex`. If that differs from the declaration the vertex was written with, items are orphaned (left behind, so an index start yields a vertex that no longer matches or no longer exists) or missing. There is no backfill or repair; callers must pass the same declaration everywhere.
- **Revision restart:** a vertex deleted and re-added starts again at revision 0, so a write read before the delete can still pass against the new vertex (a `shortcut:` in `add_vertex`).
- Provisional (Claude's choice): `degree` and `revision` as fields of `keys::Record` (degree is read but never turned into a property); `changes` as `BTreeMap<PropertyKey, Option<Value>>`; a no-op update still writes and bumps the revision; the conservative 100-operation bound above; old values are not checked for NUL (only new ones); the names `EdgeDelete`, `VertexUpdate`, `VertexDelete`, `EdgeMissing`, `VertexHasEdges`, `Conflict`, `TransactionTooLarge`, `StoreError::{Conflict, HasEdges}`; the adapter tells refusals apart with `ReturnValuesOnConditionCheckFailure::ALL_OLD` on the one conditioned vertex operation; `degree` is maintained with `ADD`.
- **Stored items written before these fields existed** lack `degree`/`revision` (vertices) or `props` (edges, for `query_edges` and `update_edge`) and now read as malformed: there is no migration.
- **Table management:** creating the table is not part of the library API; the adapter tests create their shared table themselves.
- **Open:** `VertexId`, `Label` and indexed string values have no length limit yet, but DynamoDB caps the sort key (`O#<label>#<id>`) at 1,024 bytes and the partition key (`V#<id>`, `P#<key>#S#<value>`) at 2,048. Over-long keys fail in DynamoDB as a `Storage` error.
- **Traversal language:** an embedded Rust builder (`Traversal::v(ids).out(label).has(key, value)`) producing a list of steps; no text syntax yet.
  - A traversal starts from vertex ids (`Traversal::v`), from the value index (`Traversal::v_has`) or from the range index (`Traversal::v_has_where(indexes, key, predicate)`). `V()` without either needs a scan; never scan.
  - `v_has_where` is one paged range query and no vertex reads. It is refused at build with `NotIndexed` (no range index on the key) or `NotRangeIndexable` (`Neq`, a bool, mixed types in `Between`, text containing NUL).
  - Predicates (`domain::Predicate`): `Eq`, `Neq`, `Gt`, `Gte`, `Lt`, `Lte`, `Between` (lower inclusive, upper exclusive, as Gremlin's `P.between`). Only one type compares (int, string; bool only `Eq`/`Neq`); another type or a missing property never matches, `Neq` included.
  - Steps: `out`, `in_`, `both`, `out_e`, `in_e`, `both_e` (one label or `None`), `in_v`, `out_v`, `other_v`, `both_v`, `has_label`, `has` (equality), `has_where` (predicate), `simple_path`, `dedup`, `limit`, `order` (not in repeat bodies). Terminals: `ids`, `vertices` (vertex traversals), `edges` (edge traversals, returns `EdgeWithProperties`), `paths` (both kinds, returns `Vec<Vec<Element>>`).
  - Element kinds in the type: `Traversal<At = OnVertex>` and `Body<At = OnVertex>`, `At` being `OnVertex` or `OnEdge`. A step or terminal on the wrong kind is a compile error: `out`/`in_`/`both`/`*_e`/`repeat`/`ids`/`vertices` need vertices, `*_v` and `edges` need edges; `repeat` takes only a `Body` that ends on vertices, and a body may pass through edges. Filters, `dedup` and `limit` work on both kinds.
  - An edge traverser remembers the direction it was reached in, so `other_v` is the end it did not come from (for a self-loop, the same vertex). `both_e` yields a self-loop twice, once per direction; `both_v` yields source and target.
  - On edges, `has`/`has_where` test the edge's own properties and `has_label` its label, with no storage call (the properties came with the edge); `dedup` uses the edge identity. `*_v` steps and the `edges` terminal make no storage call; a vertex reached through an edge is read only if a later vertex filter or `vertices` needs it, at most once per run.
  - `out(l)`, `in_(l)`, `both(l)` are built as the edge step of `out_e(l)`, `in_e(l)`, `both_e(l)` followed by `other_v()`, with the edge left out of the path (`Step::Edges` carries `EdgeInPath`). So they reach the same vertices as `out_e(l).in_v()`, `in_e(l).out_v()`, `both_e(l).other_v()` (tests check it), but their paths hold only the vertex, as Gremlin's `out().path()`.
  - Ports of the terminals, in order: `query_edges_fn` (`Fn`, every hop), `get_vertices_fn` (`Fn`, batch vertex reads), `query_prefix_fn` (`FnOnce`, value-index start only), `query_range_fn` (`FnOnce`, range start only).
  - **Batch vertex reads:** `get_vertices_fn` takes vertex keys and returns `(Key, Record)` for those that exist; a missing key means no such vertex. `load` (the per-run cache) splits the distinct, uncached ids into chunks of at most `BATCH_SIZE` (100, BatchGetItem's limit), run concurrently under `CONCURRENCY`. No call with no key, no key twice in a call; an empty frontier, an index or range start and edge steps read no vertex. Unit tests: the fake's `gets` counts vertices read (one per key), `batches` the size of each call, and the fake refuses an empty batch, over 100 keys or a duplicate.
  - The adapter's `get_vertices` is one BatchGetItem, eventually consistent, parsing items with the single read's `record_of`. Keys left in `UnprocessedKeys` (throttling, a response over 16 MB) are requested again by `until_processed` (pure, unit-tested with closures) after a wait of 50 ms doubling, at most 5 requests in all; keys still unprocessed are a storage error. `logic::get_vertex` and the adapter's `get_vertex` stay for single reads, `update_vertex` and `delete_vertex`.
  - Provisional (Claude's choice): the port returns tuples, not a named item type; `logic::get_vertices` is `pub(crate)` (the traversal's only); keys returned but not requested are ignored; 5 attempts with 50 ms doubling (750 ms of waits at most); the waits use the client's own sleep implementation (`config().sleep_impl()`), and a client without one is refused with a storage error; the names `get_vertices`, `BATCH_SIZE`, `BATCH_ATTEMPTS`, `BATCH_BACKOFF`, `until_processed`, `record_of`.
  - Provisional (Claude's choice): one edge port for all hops (simpler, at the cost of reading edge properties also for `out`/`in_`/`both`); the marker names `OnVertex`/`OnEdge` and a type parameter (not separate edge types), so shared filters are written once; the terminal name `edges` (it shares its name with `logic::edges`; import it by module path when both are needed); the closure order above; the interpreter keeps one untyped frontier (vertices or edges) and treats a kind mismatch as `unreachable!`, which the builder types rule out.
  - Provisional (Claude's choice): the names `Predicate`, `has_where`, `v_has_where`, `IndexKind`, `Indexes`, and `query_range_fn` as the last parameter of `ids` and `vertices`.
  - Bag semantics as in Gremlin: two paths to a vertex yield it twice; `both` yields a self-loop vertex twice. Unknown start ids are dropped.
  - **Result order** is unspecified (for traversals and `logic::edges`; tests sort before comparing), with one exception: after `order`, steps that move no traverser keep the relative order. Filters (`has`, `has_where`, `has_label`, `simple_path`) keep it, `dedup` keeps the first traverser per element, `limit(n)` the first n (so `order(..).limit(n)` is a top n), and the terminals return that order. A step that moves traversers (`out`, `in_v`, `repeat`, ...) makes it unspecified again. Without `order`, `limit` keeps any n and `dedup` any one. The interpreter guarantees this: every filter, `dedup`, `limit` and terminal walks the frontier in order (`apply` says so); tests after `order` compare without sorting.
  - `order(key, Order::Asc | Order::Desc)`: a stable sort by the property of the current element; a traverser whose element lacks the key is dropped (TinkerPop 3.5+). Vertices are loaded through the per-run cache (each read at most once per run); edges use their own properties, no storage call. Mixed types sort by the total order of `Value` (derived `Ord`): type first, bool < integer < string (Gremlin's type order), then false before true, integers numerically, strings byte-wise.
  - **Paths:** `paths` returns each traverser's path, the `Element`s (`Vertex(id)` or `Edge(edge)`) it visited from its start (the start vertex, also for index and range starts), as Gremlin's `path()`. A move appends the element it reaches (`out` the vertex, `out_e` the edge, `*_v` the vertex, each repeat round its moves); filters, `dedup`, `limit` and `order` append nothing. `simple_path` keeps traversers whose path has no element twice; in a repeat body it is how a walk stops on a cycle before the bound. Bag semantics stay exact: two traversers on one vertex with different paths are two results; `dedup` still looks at the current element only.
  - Path cost: no storage call is added; hops still query each distinct vertex and direction once, however many paths sit there. A path is an `Option<Arc<Visit>>` linked list sharing prefixes. It is `None` unless the terminal is `paths` or the traversal holds `simple_path` (`needs_paths`): then no path is built, but each traverser still carries the one-pointer `None` field (8 bytes).
  - Provisional (Claude's choice): the names `paths`, `Element`, `simple_path`, `order`, `Order` (in `domain`), `EdgeInPath`, `Visit`; the type order bool < integer < string, taken from TinkerPop; `order` only on `Traversal` (not `Body`), so it is a compile error in a repeat body; order keys are cloned once per traverser for the sort; `Element` derives `Ord` so callers can sort paths; a path is dropped recursively (a `shortcut:`: ~100k elements may overflow the stack).
  - `repeat(body, times)` and `repeat_emit(body, times)`: the body is a `Body`, a builder with the plain steps only, so repeats cannot nest and there is no unbounded form. `repeat` returns the traversers after exactly `times` rounds (0 changes nothing); `repeat_emit` returns the bag of rounds 1..times, without the start (Gremlin's `repeat().emit().times()`). A round is a normal run of the body steps, so the cost rule holds per round (one query per distinct vertex and direction, each vertex read once per run). It stops early on an empty frontier.
  - Provisional (Claude's choice): the names `repeat` / `repeat_emit`, the bound as a second argument (not a `.times(n)` call, so a missing bound is a compile error), the body as a closure over `Body` (not a `Traversal`, so no runtime check is needed), and an empty body allowed (identity).
  - Not built: `order` by more than one key or by id/label, nested `repeat`, `until`, edge starts (`E()`), an index on edge properties.
- **Reads:** eventual consistency is acceptable, so GSIs and stream-maintained items are allowed on read paths.

## Architecture

- `domain`: `VertexId`, `Label`, `PropertyKey`, `Value` (string, integer or bool; no floats yet; totally ordered), `Vertex`, `Edge` (identity), `EdgeWithProperties`, `Direction`, `IndexKind`/`Indexes`, `Predicate`, `Order`. Ids, labels and keys are built only through `parse`.
- `keys`: the item key layout above, as pure functions (encode, prefix, range, decode), `KeyRange`, the description a range query closure receives, and `EdgeItem`, what an edge query closure returns.
- `logic`: graph operations (`add_vertex`, `get_vertex`, `update_vertex`, `delete_vertex`, `add_edge`, `update_edge`, `remove_edge`, `edges`). Storage comes in as closures over `Key`s and write descriptions (`keys::{VertexWrite, VertexUpdate, VertexDelete, EdgeWrite, EdgeUpdate, EdgeDelete}`), each applied atomically; unit tests pass an in-memory map that enforces the same conditions.
- `traversal`: the stage list (a plain step or a bounded repeat of plain steps), its builder and the interpreter. Traversers sit on vertices or on edges (`OnVertex`/`OnEdge` in the type), each with an optional path. It runs one frontier at a time on top of `logic::edges` (with properties) and `logic::get_vertices`: one query per distinct vertex and direction per hop, vertices read in batches of up to 100, at most 16 storage calls in flight, and each vertex read once per run. Its unit tests count storage calls.
- `dynamodb`: the adapter (`put_vertex`, `get_vertex`, `get_vertices`, `update_vertex`, `delete_vertex`, `put_edge`, `update_edge`, `delete_edge`, `query_prefix`, `query_edges`, `query_range`), the only module that names the AWS SDK. `put_edge`/`delete_edge` are one transaction: the two edge items plus a conditional degree update per vertex (one for a self-loop). All transactions go through `transact`, which reports the first failed condition (with the old item when asked for) or `Conflict`. Callers wrap its functions in closures for `logic`; see `tests/emulator.rs`.

## Commands

```sh
cargo build
cargo test                      # all tests
cargo test <name_substring>     # tests whose path contains the substring
cargo test -- --nocapture       # show println! output
cargo clippy --all-targets -- -D warnings   # lint; must be clean
cargo fmt

emulator/start.sh               # AWS Emulator in Docker on 127.0.0.1:9297 (foreground, state in memory)
emulator/test.sh                # all tests incl. the emulator ones; extra args go to cargo test
emulator/test.sh --test emulator an_existing_edge   # one emulator test
emulator/test-aws.sh <profile> <region>   # the adapter tests against real DynamoDB; creates and deletes the table graph-ddb-test
emulator/export-hierarchy.sh <profile> <region>   # read-only Scan of GramrEMS's hierarchy table to data/hierarchy/table.json
emulator/test.sh --test hierarchy               # one company of that snapshot as a graph; HIERARCHY_COMPANY=<n> picks HN2#<n> (default 3)
RUST_TEST_NOCAPTURE=1 emulator/test.sh --test hierarchy   # also prints the cost rows (test.sh's own -- swallows --nocapture)
```

The check for a step to count as "ready": `cargo test` and `cargo clippy --all-targets -- -D warnings` both pass, plus `emulator/test.sh` when `dynamodb` or `keys` changed.

### Emulator notes

- Real DynamoDB: `emulator/test-aws.sh` sets `GRAPH_DDB_REAL_AWS=1`, which is the only way the tests leave the emulator. Run it before relying on behaviour the emulator might not share. All adapter tests passed on real DynamoDB on 2026-12-04.
- Real DynamoDB throttles a new table: raw batch writes in test setup must resend unprocessed items (`write_all`).
- `tests/emulator.rs` holds the adapter tests. They are `#[ignore]`d under plain `cargo test` and refuse any endpoint other than `https://127.0.0.1:`.
- The emulator is AWS Emulator (github.com/aws/aws-emulator), built from `emulator/Dockerfile`; AWS publishes no image. `start.sh` turns its telemetry off.
- The Rust SDK ignores `AWS_CA_BUNDLE`, so the test client builds its trust store from the emulator's `ca.pem`.
- A table is `CREATING` right after `CreateTable`; wait for it (`ensure_table` does).
- All adapter tests share one table, `graph-ddb-test`, kept between runs (the emulator keeps it until the container restarts). Each test starts with `shared_table(name)`, which creates the table if missing (`ResourceInUseException` counts as success, since tests start in parallel), waits until it is active and sets the test's namespace. No test deletes it; `test-aws.sh` does afterwards.
- Isolation: the namespace (`<test name>-<nanoseconds>`, a thread-local, as each test runs on its own thread) prefixes every vertex id (`v`) and property key (`key`), so vertex, edge, value-index and range-index partitions differ between tests and runs. Raw keys written or queried with the SDK, and expected values, must go through `v`/`key` too; a missed spot shows only as rare cross-test interference. Labels need no namespace: they appear only in edge sort keys under a namespaced `V#<id>` partition and in the vertex's `label` attribute. Breaking the namespace makes most tests fail, so the isolation is not incidental.
- The namespace makes ids longer: `edges_beyond_one_query_page_are_all_read` pads targets to 950 characters (was 990) to stay under the 1,024-byte sort key; `a_range_beyond_one_query_page_is_all_read` is at 1,023 bytes, so a longer test name there needs shorter padding.
- Provisional (Claude's choice): the table name constant `TABLE`, the helper names `shared_table`, `ensure_table`, `ns`, `key`, the thread-local rather than a context value, namespacing every property key (also non-indexed and edge ones), and the `-` separator.
- `tests/common/mod.rs` holds what both emulator targets share: `TABLE`, `emulator_client` (refuses any endpoint but `https://127.0.0.1:`) and `ensure_table`. `shared_table` and the thread-local namespace stay in `tests/emulator.rs`.
- The emulator implements BatchGetItem's 16 MB response limit: 50 vertices of 390 KB come back 43 in the first response and 7 in `UnprocessedKeys`, so `a_batch_read_over_16_mb_returns_every_vertex` exercises the retry for real.

### Hierarchy import test

- `tests/hierarchy.rs` imports one company of a snapshot of the GramrEMS `hierarchy` table (layout: `research_notes/Graph index design on DynamoDB/hierarchy_adjacency_list_baseline.md`) and checks traversals against the current design's answers. Findings: `reports/Hierarchy import findings.md`.
- The snapshot `data/hierarchy/table.json` is real customer data (names, e-mail addresses): `/data/` is git-ignored and must never be committed, nor may real names, addresses or ids other than the company number appear in code, test names or reports. The only real-AWS access allowed is the export script's read-only Scan; GramrEMS itself is read-only.
- The import runs once per test-binary run (`OnceLock`, on a thread with its own runtime, since each test's runtime ends with it), only through `add_vertex`/`add_edge`, under one namespace per run (`hierarchy-<nanos>`) on every vertex id and property key; each test makes its own client.
- Expected answers come from the snapshot through the current design's access patterns (`query`, `query_gsi`, `get_item`, the segment-aware `below` filter), or brute force for queries it has no index for. The import walks the source's edge rows instead, so the two share only id translation. Subjects are picked by structure at run time (`most`), never by name. Tests whose subject needs data a company lacks (sensors, formulas, sub-meters) print a note and stop; empty access kinds print a note. Vacuous in the snapshot: no formulas or sub-meters in 1, 999, 10002; no sensors in 10002; `reads` and `blocked` nowhere, `writes` only onto company 1.
- Mapping: node row -> vertex labelled with its `label` (or `node`), properties its scalar attributes, `metadata.<key>` flattened, and `level` from the id; tree edge -> `has_<type>` with `name`; `has_sensor` with `slot`; active sensor row -> `sensor`; formula -> `formula` vertex (energy type, purpose), `has_formula` and one `references` per term; `sub_meter_of` attribute -> edge when the main meter is in the company; the ancestor chain (root and HN1 parent) -> node vertices plus the one tree edge per ancestor leading to the company, found by walking the parents' edge rows up; users with an access edge onto a company node or an ancestor -> `user` plus the access edge, since a grant on an ancestor applies to everything below it. The user tests count such inherited grants (expected answers from the node or sensor path up to the root). Layout attributes (`pk`, `sk`, `gsi1pk`, `gsi1sk`, `type`) are left out; other lists and maps are dropped.
- Provisional (Claude's choice): ids escape `%` as `%25` and `#` as `%23` (injective; the spec's `#` -> `.` example is not, as e-mail addresses contain dots); the formula vertex id is the escaped `<node>#formula#<energy>#<purpose>`; a non-integer number becomes its text; `references` edges carry no coefficient; `blocked` does not count as reaching a sensor; the env var `HIERARCHY_COMPANY` and default company 3 (richest formula set); importing only the tree edge down the company's path from each ancestor (not its siblings); "users per access kind" as two traversals per kind (own grants, then those above, for lack of emit-first); aws-smithy-json and aws-smithy-types (already in the tree) as dev-dependencies to parse the snapshot; edge writes retried on `Conflict` with 16 writes in flight; cost rows printed per test (`cost | query | calls | items | current design`) rather than one table.

## Tests are the spec

- Write valid tests first: each asserts the intended behaviour, not whatever the code happens to do.
- When a test fails, fix the code, never the test. Change a test only when it is plainly wrong (wrong expectation, typo, impossible setup), and say why in the commit message.
- Business rules (index contents, traversal semantics) get Given/When/Then-style tests.
- Core logic is tested without DynamoDB: inject storage operations as closures and pass in-memory ones in tests.

## Code style

Follow the `writing-rust` skill:
- Domain types are enums and newtypes, not strings or `Option`/bool soup.
- The query and index logic stays pure. DynamoDB access is passed in as `async` closure parameters; only the adapter layer depends on `aws-sdk-dynamodb`.
- Domain errors are `thiserror` enums; `anyhow` only at the outer edge.
- Run independent DynamoDB calls concurrently (`tokio::try_join!`, `try_join_all`).
