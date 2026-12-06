# Design decisions

`grady_db` stores a property graph in one DynamoDB table and queries it with a Gremlin-like traversal builder. The model is Datomic on DynamoDB, but with the indexes as plain items and a graph query language instead of Datalog. This page lists the decisions behind the current design and why they were made. The first part holds the decisions recorded as settled; the second part holds the choices Claude made while building, marked provisional: they are open to change without a design discussion. The research behind the layout is in [Graph index design on DynamoDB](../reports/Graph%20index%20design%20on%20DynamoDB.md) (notes in `research_notes/`), and the evidence from a real data set in [Hierarchy import findings](../reports/Hierarchy%20import%20findings.md). Key formats are in [storage-layout.md](storage-layout.md), the query language in [traversal.md](traversal.md).

## Settled decisions

### Runtime

- **Works from short-lived and long-lived callers.** Lambda has no warm cache, so nothing may depend on a warm cache or a background process.
- **No transactor.** No single serial writer as in Datomic. Writers are independent and use DynamoDB's conditional writes and transactions where atomicity is needed.
- **Eventual consistency is acceptable on reads.** So GSIs and stream-maintained items are allowed on read paths. Queries read eventually consistently. The read a conditional write is computed from reads strongly (provisional, below): a stale one there refuses a vertex just written; its conditions catch every change since the read as `Conflict` (see Write atomicity).
- **The library does not manage tables.** The caller creates the table (string `pk` and `sk`). The tests create their own.
- **Futures are `Send`.** Every async function returns a `Send` future when the storage closures and their futures are, and `Graph` is `Send + Sync`, so queries run inside `tokio::spawn` on a multi-threaded runtime and an `Arc<Graph>` serves an ordinary async service. The core still runs on non-`Send` closures (the unit-test fakes use `RefCell`). The library depends on no runtime; tokio is a dev-dependency.
- **Storage is injected as closures.** `logic` and `traversal` are pure and take async closures; only `dynamodb` names the AWS SDK. Unit tests run on in-memory closures, with no mocks and no storage trait.

### Graph model

- **Edge identity is (source, label, target).** No parallel edges and no separate edge id. Adding an existing edge is refused (`EdgeExists`), not an upsert.
- **`add_edge` requires both vertices to exist**, checked in the edge's transaction: the degree updates carry the existence condition.
- **A degree counter on each vertex** counts its edge items, updated in the edge's transaction, so `delete_vertex` can require zero edges atomically.
- **No cascade on `delete_vertex`.** The caller removes edges first: a cascade over more than 100 items cannot be atomic.
- **A vertex holds at most 99 index items** (decided 2026-12-06, provisional), so it can always be deleted in one transaction: `add_vertex` and `delete_vertex` refuse more (`TransactionTooLarge`), and `update_vertex` refuses an update that grows a vertex past it, after the read; one that shrinks it passes, so a vertex over the limit (declarations grown since it was written) can be brought back. `Memory` refuses vertex writes over 100 operations as DynamoDB does.
- **A vertex write without index items goes alone** (decided 2026-12-06, provisional): `UpdateItem` or `DeleteItem` instead of a one-item transaction, at half the write units, with the same condition and refusals (a `TransactionConflictException` is `Conflict`). Unlike a transaction, which the SDK retries under one client token, a write retried after a lost reply fails its own condition: `Conflict` or `VertexMissing` for a write that was done; a caller that reads again converges.
- **Optimistic writes.** `update_vertex` and `delete_vertex` read (strongly consistent), then write conditioned on the read revision and creation stamp (`crtd`). A stale revision and a DynamoDB `TransactionConflict` are both `GraphError::Conflict`: nothing was written, read again and retry. A failed condition wins over a conflict.
- **`update_vertex` changes properties only**; label and id are immutable. Only properties whose value changes get new index items. The 100-operation check runs before any call, so it uses an upper bound (1 + 2 per declared index kind per changed key).
- **Edge properties** are stored on both edge items, so one query returns edges with properties in either direction. `update_edge` writes each changed property on its own with no read, so concurrent updates of different properties all survive.
- **Vertex ids are any non-empty text**, because ids come from data. The key layer escapes them.
- **Values**: bool, integer, finite float, string, list and map. Integers and floats are separate types and never compare with each other (one range partition per type, no shared encoding). Floats refuse NaN and the infinities (no DynamoDB or JSON number holds them) and store as 8 binary bytes, so every finite f64 round-trips exactly. Lists and maps are payload: compared for equality, never ordered by a predicate, never indexed.

### Index layout

- **Flat items, grady's attributes under reserved names** (decided 2026-12-06, by the user; before, every grady attribute started with `#`). Each property of a vertex or edge is a top-level attribute named by its key, beside the library's own attributes. Those are reserved names, short to keep items small (`pk`, `sk`, `lbl`, `dgr`, `rev`, `crtd`, `tpth`, `sbtr`, `lblx`, `prnt`, `chld`, in `domain::RESERVED`), or per tree `up#<tree>` and `chldn#<tree>`. A property key may be no reserved name (`ParseError::Reserved`) and still may not contain `#` (index keys embed it unescaped), so it never equals a per-tree name either, and reading an item takes every attribute that is not reserved and holds no `#` as a property. Reason: DynamoDB's own features then work on any property: a GSI, a vector index, a stream filter or a TTL can name it directly, which a `props` map hides. A vertex update sets and removes the changed attributes only. The three path-index GSIs project `ALL`, as there is no single attribute to include. Items of the earlier layout read as malformed; there is no migration.
- **A creation stamp tells a re-added vertex apart.** `add_vertex` writes `crtd` once, a ULID made by storage (`dynamodb::ulid`; `Memory` counts), and `update_vertex`/`delete_vertex` are conditioned on `rev` and `crtd` as read. A vertex deleted and added again restarts at revision 0 but gets a new stamp, so a stale writer fails even when the properties are the same. This replaces the comparison with the properties as read, which a flat item no longer holds in one attribute and which let a re-add with equal properties take a stale write. `logic` stays pure: the stamp is made in the storage port.
- **Candidate B of the research report.** Each edge is two base-table items, one per end, written in one transaction. The in-edge is target-first, so `in()` works with or without a label. No GSI for the reverse direction. Reason: every surveyed graph store keeps a small fixed set of sort orders rather than materialised paths (see the report).
- **Value indexes are declared by the caller** (`Indexes`, passed to every call) and stored as base-table items in the vertex's transaction, so an index item never outlives or contradicts its vertex. Nothing about the declaration is stored. Equality and range are separate kinds: the equality item has the value in its partition key, so ranges need a second layout.
- **No backfill.** A vertex written before a key was declared, or by a writer with another declaration, is missing from the index, and a lookup cannot tell. `update_vertex` and `delete_vertex` compute index items from the declaration passed to them: a different one orphans items (an index start then yields a vertex that no longer matches or exists) or misses them. Callers pass the same declaration everywhere.
- **Declared trees use a closure index**, chosen over a materialised-path sort key: every ancestor gets its own partition holding exactly its descendants, with no per-tenant partition scheme to configure. Tree questions then cost one or two calls instead of a walk. Declared like indexes (`Trees`), not stored, no backfill. (Superseded 2026-12-06 by "Every declared tree is indexed by path" below; the closure index is deleted.)
- **One tree a table may be indexed by path instead** (decided 2026-12-05, after the measurements in [tree-index-proposal.md](tree-index-proposal.md)). The containment of objects is a strict tree and is what is read by subtree, so it gets the index that reads a subtree with its properties in one query; any other hierarchy over the same vertices stays ordinary edges or a closure tree. (Superseded 2026-12-06: every declared tree is indexed by path, below.)
  - Each vertex carries a path; three GSIs answer descendants, descendants of one label, and children (since 2026-12-06 over membership items, not the vertex items). An attach is 5 operations at any depth (4 before the membership item).
  - **A path component is a ULID** (decided 2026-12-06, by the user), not the parent's next ordinal. A component only has to differ from its siblings'; their order does not matter. The ULID (48-bit time in ms, 80 random bits) is made in the storage port like `crtd` (`dynamodb::ulid`; `Memory` counts), and `logic` takes it as a closure, so it stays pure. It is written as its 26 lower-case Crockford digits led by their count in base 36, `q`: 27 bytes a level, about 37 levels in 1,024 bytes. The scheme stays self-delimiting, so paths stored with ordinal components (2 bytes, `10`) stay valid beside new ones: an old component never equals a new one, as their lengths differ. The parent's `#nxt` counter and its condition go, so children of one parent attached from stale reads no longer conflict; the parent's update keeps `chldn#<tree>` +1, `dgr` and the condition on its `tpth` as read. Two transactions on one parent item in flight at the same instant can still be cancelled by DynamoDB (`TransactionConflict`, reported as `Conflict`), as with any item. A `#nxt` left by the earlier code is ignored.
    - Rejected: the per-parent ordinal (`#nxt`; siblings conflict); a global or round-robin sharded counter (one more write per attach, and a shard count fixed at table creation); the vertex id as the component (ids may be up to about 1,000 bytes and need escaping).
  - All reads through these indexes are eventually consistent; no strongly consistent subtree read is offered for this tree.
  - The label index was chosen over filtering after the read and over keeping closure items for label reads.
  - The subtree and label indexes are partitioned at a declared depth below each root; 0 is one partition per root, which fits one root per tenant.
  - Closure trees stay as they are, and are the default. (Superseded by the next decision, built 2026-12-06.)
- **Every declared tree is indexed by path, on the same three GSIs** (decided 2026-12-06, by the user; built, replacing the one-tree limit and closure trees). Eventually consistent reads are acceptable and grady targets read-heavy graphs, so strong subtree reads and write cost are no reason to keep closure items; grady is general purpose, so no choice is tuned to one dataset.
  - A vertex has one membership item per tree it is in (its partition, sort key `T#<tree>`), carrying that tree's index attributes, the vertex's label and a copy of its properties; the GSI key values name the tree (`S#<tree>#..`, `L#<tree>#..`, `K#<tree>#..`, `E#<tree>#..`). One item can hold one value per attribute, so a vertex in several trees cannot carry its paths on its own item.
  - The vertex item leaves the GSIs: its counters (`dgr`, `chldn#`) and properties outside any tree are written once. A property write updates the vertex and each of its membership items in one transaction.
  - Open: the layout change needs existing tables rewritten (no backfill).
  - Provisional (2026-12-06, mine): a vertex keeps each tree's path on its own item under a name no GSI uses (`pth#<tree>`), beside `up#<tree>` and `chldn#<tree>`, so writes read and condition it on the operation they already have and tree reads take a start's path from its vertex read.
  - Provisional (2026-12-06, mine): logic computes a vertex's index keys, and the head of its edges' `E#` partitions, from `up#<tree>`, `pth#<tree>`, its label and the declaration passed now, not from the stored `sbtr`. The parent's condition in an attach, an indexed edge's source condition and the re-index ConditionCheck hold on `pth#<tree>` alone, as a ULID path is unique per attach and so pins the partition too; this replaces the `tpth` (and `sbtr`) conditions the ULID and edge-label bullets name.
  - Provisional: an attach or detach copies or drops the child's properties, so it bumps the child's `rev` and is conditioned on `rev` as read, as `update_vertex` is; otherwise an update planned before an attach misses the new membership item, or an attach copies properties an update has since changed.
  - Provisional (mine): the condition also holds `crtd` as read, as `update_vertex`'s does, since a child deleted and added again restarts at revision 0.
  - Provisional (mine): the membership put and delete carry no condition of their own, as the child's update already holds its place.
  - Provisional: an attach is 5 operations (two edge puts, two vertex updates, the membership put), a detach 5 likewise; the room for re-indexed out-edges shrinks by one.
  - Provisional (mine): `update_vertex` tells the membership items from the vertex's paths as read (`pth#<tree>`) and updates it in the same transaction, conditioned on `attribute_exists(pk)` so it is never recreated; the vertex's `rev` condition already guards against an attach or detach. A membership item gone while the vertex is as read is refused as a storage error, not a retryable conflict. The pre-read size bound counts one membership item per declared tree (`update_vertex` takes the `Trees`; it took the `PathIndexes` until they were merged into `Tree`); the after-read bound, which keeps the vertex deletable, does not, as a delete never holds a membership item.
  - Provisional: an out-edge item holds one `lblx` and `tpth`, so an edge label may be declared in the `edge_labels` of one tree only; a declaration naming one label in two is refused. (`shortcut:` edge membership items would lift it, when a use needs one edge label indexed in two trees.)
  - Provisional (2026-12-06, mine; superseded by the next bullet): the declaration is `domain::PathIndexes`, a map from tree to `PathIndex` built by `PathIndexes::parse`, which refuses a tree given twice (`ParseError::PathIndexedTwice`) and two indexes whose `edge_labels` overlap in any `Labels` form (`ParseError::EdgeLabelsOverlap`, naming both trees), so the refusal is at declaration and `Graph::build` stays infallible. The handle keeps its field `path_index`, now `PathIndexes` with `setter(into)` and `From<PathIndex>`, so one index still builds it as before. `add_edge_indexed`, `remove_edge_indexed`, `update_vertex` and `Traversal::indexed` take `&PathIndexes`; `reindex_out_edges` keeps one `PathIndex`, and the handle runs it per index in turn (each chunk checks the same vertex item, so concurrent ones would cancel each other).
  - Provisional (2026-12-06, mine): the declaration is `Trees`, built by `Trees::parse`, which refuses a tree named twice (`ParseError::TreeTwice`) and two trees whose `edge_labels` overlap (`ParseError::EdgeLabelsOverlap`); each `Tree` carries its `partition_depth` and `edge_labels`, so `PathIndex`, `PathIndexes` and the handle's `path_index` are gone and `Graph` holds only its trees. `add_edge_indexed`, `remove_edge_indexed`, `update_vertex` and `Traversal::indexed` take `&Trees`; `reindex_out_edges` takes a tree's name and its `Tree`, and the handle runs it per tree in turn. `add_edge` and `remove_edge` take no trees and no read: an attach needs the ULID and edge-query ports, so a tree edge goes through the `_indexed` pair. `descendants` in a tree no declaration names yields nothing, without a query; `children` and `subtree_out_e` there stay refused (`NotPathIndexed`). Closure items an earlier version left in a table are ignored.
  - Provisional (mine): one edge whose label two path-indexed trees' `Tree::edges` share attaches or detaches its child in both in one transaction; the child's update names `rev` once (one step, as DynamoDB refuses two paths on one attribute), and each tree's re-indexed out-edges take the room the trees before left. `edges_with_paths` gives an edge its source's path in the tree whose index declares the edge's label.
- **Edges of declared labels are indexed by their source's path** (decided 2026-12-05), so all edges of one label from a partition of the path-indexed tree (every weight edge of a company) are one query instead of one per source vertex.
  - `Tree::edge_labels` (until 2026-12-06 `PathIndex::edge_labels`) declares the labels, none by default. An out-edge of such a label whose source has a path carries `lblx = E#<tree>#<head>#<label>` and `tpth` = the source's path, reusing the `labels` GSI: no new GSI.
  - The attributes are written in the edge's transaction and follow the source in its attach and detach. Changed 2026-12-05 (a company has a weight edge to each of its hundreds of sensors and is detached when deleted): the attach's or detach's transaction holds as many of the source's edges as fit (95 beside its 5 operations; 96 beside 4 before the membership item), and the rest follow once it is done, in transactions of 99 edges and a ConditionCheck that the source still has the path and partition being written. Until they land, those edges keep their old keys, as a GSI lags anyway; a later move of the source wins over a slow follow-up, an edge removed in between is left out, and a follow-up that fails otherwise leaves the write done and reports `ReindexIncomplete`, repaired by `reindex_out_edges`. No more refusal for many edges.
  - Reads are eventually consistent, like the other tree reads.
- **Only leaves attach or detach.** Re-rooting a subtree rewrites more than 100 closure items, which one transaction cannot hold; in the path-indexed tree it would rewrite every descendant's path. (With closure items gone, the path rewrite is the reason.)

### Traversal language

- **An embedded Rust builder**, no text syntax (a Gremlin text parser is out of scope).
- **No full scan.** A traversal starts from ids or from a declared index; `V()` would need a scan.
- **Gremlin semantics where Gremlin has the step**: bag results, `path()`, `P.between` bounds, the scalar part of the sort order.
- **Bounded repeats only.** Every repeat form takes its bound, so a missing bound is a compile error.
- **A Gremlin-like front end over the pure core.** A graph handle `g` (`graph::Graph`) holds the storage, the indexes and the trees, built with a typed builder (`typed-builder`, as in GramrEMS): the storage is required at compile time, the declarations default to none. Traversals start from it, take plain arguments and end with async terminal methods; writes go through it too, so reads and writes share one declaration. Storage is a plain struct of closures (no trait), built over DynamoDB or from custom closures. Repeats are typed-state: a repeat without its bound cannot be continued, run or awaited. `to`/`to_e` take a direction (Out, In, Both). `logic` and `traversal` stay the pure core; the handle adds no graph rule.

### Open

- Counts other than a vertex's degree.
- Length limits on ids, labels and indexed strings. DynamoDB caps the sort key at 1,024 bytes and the partition key at 2,048; over-long keys fail as `GraphError::Storage`.
- Hot partitions: all vertices sharing an indexed value, and all descendants of an ancestor, are one partition (`shortcut:` comments in `keys`).

## Provisional choices (Claude's)

### Range index

- the `R#` prefix, the NUL terminator and hex integer encoding, inclusive-only `KeyRange` bounds, and a reversed `between` answered with nothing and no query (DynamoDB refuses `BETWEEN` with lower > upper).

### Edge properties

- the names `EdgeWithProperties`, `EdgeItem`, `EdgeUpdate`, `CorruptEdge` (a stored edge property key that does not parse); `add_edge` takes the properties as a separate argument; each change is its own `SET #pN` or `REMOVE #pN` of a top-level attribute; an empty change set still checks the edge exists (a ConditionCheck of both items); all changes in one update expression (a `shortcut:`, DynamoDB caps expressions at 4 KB).

### The path-indexed tree

- the names `PathIndex`, `path_index` (both gone since every tree is indexed by path), `Position`, `IndexKeys`, `TreePath`, `Indexed`, `IndexQuery`, `IndexItem`, `TreeIndex`, `PathTooLong`, `NotPathIndexed`; the attribute names `tpth`, `sbtr`, `lblx`, `prnt`, `chld` and the GSI names `subtree`, `labels`, `children`, fixed, as every path-indexed tree shares them (their key values name the tree); the partition key prefixes `S#`, `L#`, `K#`.
- a path component is a ULID led by its length in base 36 (above); `Ulid` in `keys`, lower-case Crockford digits so a component stays within a path's `[0-9a-z]`; the `Storage` field `ulid` and the `add_edge_indexed` parameter `ulid_fn` (`Fn`, called once per attach in a path-indexed tree); the adapter's ULID is the time and two `RandomState` hashes, std only, with no monotonic ordering within a millisecond. A path is a type (`TreePath`), built only by extending a parent's or by parsing a stored one, and a vertex has all five index keys or none (`Option<IndexKeys>`).
- the subtree and label partitions are keyed by the id of the vertex that heads them, not by a path prefix, so `descendants` can query the partition its start would head beside the start's read: one round trip for a start at the partition depth, at the cost of one wasted query for any other start.
- `add_edge_indexed` and `remove_edge_indexed` beside `add_edge` and `remove_edge`, so callers without a path tree are unchanged (since every tree is indexed by path, `add_edge` and `remove_edge` take no trees); the core's terminals take a sixth closure, the tree index query, and `no_tree_index` for callers without one.
- the handle rewrites `descendants` and `children` of the path tree into index reads at the terminal (`Traversal::indexed`), bodies included, so the builder needs no knowledge of the declaration; `children` of any other tree is refused at run time.
- vertices found in an index are cached with label and properties but without ancestry; `ancestors` and `nearest` read those vertices' items (`load_placed`).
- every attribute is projected into all three indexes (`ALL`), so every write to an attached vertex item, a property write or an edge write moving `dgr` or `chldn#`, costs three index writes.

### Edges indexed by source path

- the names `edge_labels`, `Labels::none`, `subtree_out_e`, `edges_with_paths`, `NotEdgeIndexed`, `EdgeIndexKeys`, `IndexedEdge`, `Reindex`, `edge_partition`, `head_of_subtree`, `TreeIndex::Edges`; the `E#` prefix; `IndexItem::label` an `Option` (an edge item has none).
- a step from vertices to edges rather than a start, so it composes (`in_v`, filters); the source path through a terminal (`edges_with_paths`) from the run's cache rather than a new edge type; the step reuses the query plan of `descendants` (a guess of the start's own partition beside its read).
- the edge index read through the existing `query_index` port, not a seventh closure; the storage edge query takes a `Read`, as the attach and detach read the child's edges strongly; `add_edge_indexed` and `remove_edge_indexed` take that query as a parameter.
- the add of a declared edge conditioned on the source's `pth#<tree>` as read (until 2026-12-06 `tpth` and `sbtr`); the attach and detach guarded by the child's `dgr` as read (a `shortcut:`: an add and a removal since the read cancel out), each re-indexed edge by `attribute_exists(pk)`; no edge query for a child of degree 0, but the degree condition still; the edges beyond the transaction's room as follow-ups (`EdgeReindex`, the `reindex_edges` port, `StoreError::Moved` for a source no longer at the place written, `GraphError::ReindexIncomplete` with the error, `reindex_out_edges` in `logic` and on the handle); follow-up chunks run one after another, not concurrently, as DynamoDB cancels transactions that touch one item at once ("An item within a `TransactWriteItems` request is part of another ongoing `TransactWriteItems` request", [Transaction conflict handling](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/transaction-apis.html#transaction-conflict-handling); not reproduced by the emulator) and every chunk checks the source; a chunk refused for a missing edge is sent again without it, and then all the child's declared out-edges are queried and written again, as the missing edge may have been swapped for one the degree guard missed (rare, so simply everything again); a chunk cancelled by a concurrent transaction (any edge write on the source) sent again at once, at most twice, but no retry of throttling, which needs a pause the pure core cannot take (the caller runs `reindex_out_edges`); the edges in the transaction are the first in sort-key order.
- a root's own out-edges are not indexed: it has no path (it heads no `E#` partition of its own edges).

### Declared trees

- the names `Trees`, `Tree`, `TreeName`, `Parent`, `Place`, `Attach`, `Detach`, `TreeParentExists`, `TreeHasChildren` (attach and detach alike), `TreeLoop`, `closure_key`, `closure_prefix`, `descendant_from_closure_key`, `Ancestry`; the `T#` prefix and 3-digit depth (the closure names and the depth went with the closure index; `T#` now leads only the membership sort key); ancestors stored as one `#`-joined string (a string equality is the guard condition) rather than a list; flat `up#<tree>`/`chldn#<tree>` attributes rather than a map (no parent map has to exist for `SET`, and old vertices need no migration); refusals decided from the (strongly consistent) read, the transaction's conditions only guarding against change (`Conflict`); an edge label matching several declared trees attaches in each; `has_formula` left out of the hierarchy test's node tree.
- `nearest` as the way to expose distance (rather than an ordered `ancestors` with `limit`), the names `ancestors`, `descendants`, `nearest`, `descend`; no depth bound on `descendants` (the depth is in the sort key, so a bound is a filter or, with a label, a range: add it when a query needs it) and no `parent`/`children` steps (children is the one-query hop over the tree's labels; no query needed `parent` so far); `Cache` as a struct of vertices and ancestries.

### Vertex writes

- `degree`, `revision` and `born` as fields of `keys::Record`; `VertexWrite` holds only what `logic` decides and `VertexWrite::record` builds the stored item from a stamp; `VertexUpdate::changes` holds only the properties whose value changes; the adapter's stamp is a ULID from `dynamodb::ulid` (time in ms and a `RandomState` hash, std only) (degree is read but never turned into a property); `changes` as `BTreeMap<PropertyKey, Option<Value>>`; a no-op update writes nothing (it used to bump the revision, which only made concurrent writers conflict); the conservative 100-operation bound above; old values are not checked for NUL (only new ones); the names `EdgeDelete`, `VertexUpdate`, `VertexDelete`, `EdgeMissing`, `VertexHasEdges`, `Conflict`, `TransactionTooLarge`, `StoreError::{Conflict, HasEdges}`; the adapter tells refusals apart with `ReturnValuesOnConditionCheckFailure::ALL_OLD` on the one conditioned vertex operation; `degree` is maintained with `ADD`.

### Vertex ids

- `%` as the escape character with percent-style escapes; escaping only `%` and `#`; the names `escape`, `unescape`, `ancestor_list`, `ancestors_from_list`; no length limit on ids.

### Floats

- separate types rather than Gremlin's numeric cross-type comparison (one range partition per type, no shared encoding needed); refusing the infinities although binary storage could hold them; -0.0 normalised; binary storage; `{:e}` text in the equality key; the names `Float`, `NotFinite`.

### Nested values

- not indexed rather than a domain error; lists before maps in the type order; the name `NotIndexable`; `index_key`/`index_prefix` returning `Option`.

### Batch vertex reads

- the port returns tuples, not a named item type; `logic::get_vertices` is `pub(crate)` (the traversal's only); keys returned but not requested are ignored; 5 attempts with 50 ms doubling (750 ms of waits at most), keys still unprocessed then reported as `Throttled`; the waits use the client's own sleep implementation (`config().sleep_impl()`), and a client without one is refused with a storage error; the names `get_vertices`, `BATCH_SIZE`, `BATCH_ATTEMPTS`, `BATCH_BACKOFF`, `until_processed`, `record_of`.

### Traversal ports, types and names

- one edge port for all hops (simpler, at the cost of reading edge properties also for `out`/`in_`/`both`); the marker names `OnVertex`/`OnEdge` and a type parameter (not separate edge types), so shared filters are written once; the terminal name `edges` (it shares its name with `logic::edges`; import it by module path when both are needed); the closure order above; the interpreter keeps one untyped frontier (vertices or edges) and treats a kind mismatch as `unreachable!`, which the builder types rule out.
- the names `Predicate`, `has_where`, `v_has_where`, `IndexKind`, `Indexes`, and `query_range_fn` as the last parameter of `ids` and `vertices`.

### Paths and order

- the names `paths`, `Element`, `simple_path`, `order`, `Order` (in `domain`), `EdgeInPath`, `Visit`; the type order bool < integer < float < string < list < map, the scalar part taken from TinkerPop; `order` only on `Traversal` (not `Body`), so it is a compile error in a repeat body; order keys are cloned once per traverser for the sort; `Element` derives `Ord` so callers can sort paths; a path is dropped recursively (a `shortcut:`: ~100k elements may overflow the stack).

### Repeats and label sets

- in the core, the names `repeat` / `repeat_emit`, the bound as a second argument (not a `.times(n)` call, so a missing bound is a compile error; the handle gets the same guarantee from its typed-state `times(n)`), the body as a closure over `Body` (not a `Traversal`, so no runtime check is needed), and an empty body allowed (identity).
- the names `Labels`, `any_of`, `prefix`, `except`, `v_unchecked`, `Repeat`, `repeat_with`, `emit_first`, `until`, `Until`, `visit_once`, `edge_label_prefix`, `edges_under`; a label prefix is a `Label` (non-empty, no `#`); `except` combines with every form (the hierarchy's "children" needs prefix minus `has_sensor`/`has_formula`); visit-once as a modifier of `Repeat` and taking a vertex when it is first reached (also one that leaves through `until`), not only when expanded; `until` and emit-first not combinable (one ending per `Repeat`); `Until` holds vertex filters only.

### Filters, sub-traversals and terminals

- the names `has_key`, `has_not`, `where_` (`where` is a keyword), `not`, `union`, `Union`, `branch`, `count`, `values`, `value_rows`, `group_count`, `group_count_by_label`, `group_count_by`, `sifted`, `numbered`, `joined`, `described`, `looks_at_paths`, `Visit::origin`; the key as the terminal's second argument; union branches run one after another, not concurrently (they share the `&mut` cache); the union builder as a closure over `Union` (so every branch is typed from the current kind); `where_`/`not` and `union` also in bodies; sub-traversal paths start at the element; no compaction of sub-traversers beyond what hops do; three `group_count` functions rather than one with a `by` argument (their keys differ in type).

### Hops by key, id filter and `only`

- the names `out_e_to`, `in_e_from`, `both_e_with`, `out_to`, `in_from`, `both_with`, `has_id`, `Labels::only`, `get_edges_fn`, `dynamodb::get_edges`; the port placed after `get_vertices_fn` and returning the existing `EdgeItem` (no new key type); labels as an iterator of `Label` rather than `Labels`, so a prefix or every label is a type error; each key read from the traversed vertex's own partition (`O#` item for out, `I#` for in), so a self-loop reached in both directions is two keys and two traversers, as `both_e`.
- edge keys go through the per-run cache, misses included: a hop repeating keys already read (the grants after `nearest`) costs nothing, which brings the effective permission to 3 calls.
- `nearest` left as it was: its sub-traversal already runs over all distinct candidates of all traversers together, so a hop by key inside is one batch for a vertex and all its ancestors.
- no negative `has_id` and no edge-end id steps: `not(has_id(..))` and `where_(out_v().has_id(..))` express them with no storage call; an `until` of id tests reads no vertex.
- `only` as a modifier of every `Labels` form, the mirror of `except`; two `only` keep the labels both list; `only` with no label still runs the query (only `any_of` of nothing makes none).

### Graph handle

- the modules `graph` (handle, query, storage) and `memory`; the names `Graph`, `Query`, `Sub` (an anonymous traversal, Gremlin's `__`), `Branches`, `Cond`, `Repeating`, `Open`, `Chosen`, `EmitFirst`, `Storage`, `Port`, `Stored`, `Arg`, `Has`, `P`, `Direction`, `GraphError::Invalid`, `dynamodb::storage`.
- `Storage` has one boxed closure per adapter function, named after it, each `Send + Sync + 'static` returning a boxed `Send` future (but `ulid`, a plain `Fn() -> Ulid`, as it does no I/O), so a handle can be shared across threads; its fields are public (wrapping a few ports of an existing storage is struct update syntax, as the hierarchy test counts calls) and `Storage::builder()` takes plain closures. `dynamodb::storage` takes an owned `Client` (cheap to clone) and the table name.
- one generic `Arg<T>` trait for every plain argument, with explicit impls: text, `String` and the parsed type for names; `i32`/`i64` (`Int`), `bool`, `&str`/`String`, `f64` (parsed as `Float`), `Float` and `Value` for values; a label, `None` or `Labels` for a hop's labels. `From` impls on `Value` for those literal types, so write properties are `(key, Value)` pairs (`("age", 42.into())`) and changes `(key, Option<Value>)`; an edge is three arguments.
- a query holds `Result<Traversal<At>, GraphError>`: the first argument error wins and later steps are skipped; the core's index-start refusals (`NotIndexed`, ...) are returned by the terminal too, so no step needs `?`.
- `has(key, x)` overloaded through the `Has` enum (value or predicate): no value type is a predicate type, so the choice is unambiguous; `has_where` kept. Predicates are free functions `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `between` returning `P`, which keeps a NaN bound's error for the terminal.
- `Direction` is a front-end enum, separate from `domain::Direction` (the two stored directions); `to`/`to_e` map it to the core's `out`/`in_`/`both` hops, so `Both` never reaches the key layer and the core is unchanged; `out`, `in_`, `both` and the edge forms call `to`/`to_e`.
- the repeat bound as `.times(n)` closing a `Repeating` value (Gremlin's shape) rather than `until(cond, max)`: `until(cond).times(max)`; two state markers, `Open` (may take `emit` or `until`) and `Chosen`, as the core allows one ending per repeat; emit-first as `emit()` on the query, which offers only `repeat`.
- crate-private `empty()` constructors on `Body`, `Union` and `Until`, so the front end builds bodies directly rather than through the core's closures.
- `Memory` shipped in the crate (the README examples run on it and assert), with the adapter's write conditions under one lock and BatchGetItem's limits refused as a storage error; the logic tests run on it too and read its items in place; the traversal tests keep their own fake, as they count storage calls.

### Send futures

- the fan-out of `load`, `expand`, `between` and the tree index reads (`descend` until the closure index went) goes through one helper, `bounded`: it collects the inputs first (batch keys are copied before the first call rather than as each starts) and polls at most `CONCURRENCY` futures in a `FuturesUnordered`, starting the next as one finishes, instead of `stream::iter(..).map(..).buffer_unordered(n)`, whose closures over borrowed items the compiler cannot prove `Send`; no future is boxed. Same calls, batches and early exit on the first error.
- the proof as tests: `every_future_of_the_handle_is_send` (each write and terminal, on vertex and edge queries, and `Graph`/`Storage` being `Send + Sync`), `terminals_over_send_closures_are_send`, `operations_over_send_closures_are_send`, and two runtime tests spawning four queries on a 4-worker runtime, `queries_run_in_spawned_tasks` (memory) and `queries_run_in_spawned_tasks_over_the_table` (emulator).

### Read consistency

- `keys::Read` (`Eventual`, `Strong`) rather than a bool. Every adapter read takes one; the `get_vertex` and `get_vertices` ports take `(key or keys, Read)` instead of a second pair of ports, and `dynamodb::storage` binds the other read ports to `Eventual`. `logic` is unchanged: its docs require the read before a write to be strongly consistent, and the handle passes `Read::Strong` there and `Read::Eventual` in queries, `get_vertex` included. `Memory` reads every write, so it ignores `Read`.
- Why strong although the conditions catch staleness: a stale read is refused, wrongly as `VertexMissing`, `TreeParentExists` or `TreeHasChildren`, or as `Conflict` (in `remove_edge`, a child not yet seen attached), and a retry may read stale again. Measured on real DynamoDB: 0 stale reads in 960 eventually consistent reads right after an attach, so the cost is paid for a rare case; the observed intermittent failure was throttling.
- The adapter tests read strongly, so an assertion right after a write cannot lag; the handle's tests, whose queries read eventually by design, assert with `assert_eventually` (same expected value, at most 10 reads 200 ms apart). Test writes retry `Throttled` (`unthrottled`, `retrying`); `write_all` also resends a throttled batch.
- `#[allow(clippy::type_complexity)]` on the `get_vertices` port rather than a new type alias.
- `remove_edge` decides from its read whether the child hangs under the edge; when it does not, the delete is conditioned on the child's ancestors as read (`keys::Stay`), so an edge removed and re-added with the tree declared between the read and the write is a `Conflict` (see Write atomicity).
- Keys still unprocessed after the 5 batch requests are `Throttled` rather than a storage error: only capacity leaves keys unprocessed that long.

### Write atomicity

Every write that reads first plans its transaction from one strongly consistent read, and the transaction holds only if everything the plan was derived from is still true at commit; otherwise it is `Conflict` with nothing written. The audit below considered, between the read and the write, another writer adding, updating, deleting or deleting and re-adding each vertex and edge involved, and an edge label matched by several declared trees (one tree decision per tree, each with its own conditions; all conditions on one vertex go into the one operation the transaction has on it). Refusals decided from the read (`VertexMissing` before a tree write, `TreeParentExists`, `TreeHasChildren`, `TransactionTooLarge`) write nothing, so they report what was true at the read.

| Write | Read | Derived from | Guarded at commit by |
|---|---|---|---|
| `add_vertex` | none | nothing | vertex `attribute_not_exists(pk)` |
| `update_vertex` | the vertex | existence | the revision condition fails on a missing item (no old item: `VertexMissing`) |
| | | revision | `rev = <read>` |
| | | properties: the changes, the index items deleted and put | `rev` and `crtd = <read>` (a re-added vertex restarts at revision 0 with a new stamp) |
| | | label | not used |
| `delete_vertex` | the vertex | existence, revision, properties (index items deleted) | as `update_vertex` |
| | | no edges | not read: `dgr = 0` |
| | | tree state | none needed: with degree 0 it has no parent or child, so no membership item names it |
| `add_edge` of no declared tree | none | nothing | both vertices `attribute_exists(pk)`, both edge items `attribute_not_exists(pk)` |
| `add_edge`, per declared tree | both vertices | both exist, edge absent | as above |
| | | the child has no parent | child `attribute_not_exists(up#t)` |
| | | the child has no children | child `chldn#t` absent or 0 |
| | | the child's label (its membership item) | child `lbl = <read>` (closed here) |
| | | the parent's ancestors (the child's ancestors) | parent `up#t = <read>`, or absent |
| | | the parent's label and child count | not used |
| | | in the path-indexed tree: the parent's path (the child's path and index keys) | parent `pth#<tree> = <read>`, absent if none |
| `remove_edge` of no declared tree | none | nothing | both edge items `attribute_exists(pk)`, both vertices exist |
| `remove_edge`, per declared tree, child hanging under the edge | the child | the decision to detach, the ancestors (membership item deleted) | child `up#t = <read>` |
| | | the child has no children | child `chldn#t` absent or 0 |
| | | the child's label (its membership item) | child `lbl = <read>` (closed here) |
| | | the parent counts the child | implied: the child's ancestors end with the parent |
| `remove_edge`, per declared tree, child not under the edge or missing | the child | the decision not to detach | child `up#t = <read>`, or absent (`keys::Stay`; closed here) |
| `update_edge` | none | nothing | both edge items `attribute_exists(pk)` |

Races this closed, none needing a stale read: a tree edge removed and attached again before a planned plain removal; a child missing at the read, then added and attached; a child deleted and added again with another label before an attach or (under the same ancestors) a detach; an update or delete of a vertex deleted and added again, with other properties or the same.

- A creation stamp (`crtd`) rather than the properties as read or a revision that never restarts: see the settled decision above. It replaced the comparison with the properties as read, which let a vertex re-added with the same properties take a stale write; items without a stamp read as malformed (`a_vertex_item_of_an_earlier_layout_reads_as_malformed`).
- Every new condition goes into a vertex operation the transaction already has, so operation counts are unchanged.
- The exception to one plan, one transaction: an attach or detach in the path-indexed tree with more declared out-edges than its transaction holds. The rest follow after the commit, each chunk guarded by the source's `pth#<tree>` as the commit left it (or their absence) and each edge by `attribute_exists(pk)`; so the edges' keys agree with the source only eventually, and a crash between commit and follow-ups leaves them stale until `reindex_out_edges` runs (or the source moves again).
- The names `Stay`, `EdgeDelete::stay`, `Attach::label`, `Detach::label`, `VertexUpdate::born`; each grady attribute `<name>` has the placeholder `#<name>` in the adapter's expressions (`#lbl` for `lbl`) and the value placeholder `:<name>`; generated placeholders (`#p0`, `:u0`) hold a digit, so the two never clash.
- Not a race, left open: `remove_edge` takes the child to hang under the edge when its last ancestor is the edge's parent. With two edges of one tree between the same pair (the second added without the tree declared), removing either detaches the child.
