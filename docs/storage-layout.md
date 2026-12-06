# Storage layout

Everything lives in one DynamoDB table with a string partition key `pk` and a string sort key `sk`. It has no secondary index, unless trees are indexed by path: then three GSIs, shared by all of them, over the membership items and declared out-edges (see [Path-indexed trees](#path-indexed-trees)). A vertex is one item; an edge is two items, one in each end's partition; declared value indexes and declared trees add key-only items of their own, and a vertex attached in a path-indexed tree a membership item there. Every attribute the library owns has a reserved name (`domain::RESERVED`) or, per tree, holds `#`; every other attribute of a vertex or edge item is a property (property keys may be no reserved name and may not contain `#`). Every write that touches more than one item is a single DynamoDB transaction, so the items never disagree; the one exception is an attach or detach of a vertex with more declared out-edges than its transaction holds (below). The key formats are pure functions in `src/keys.rs`; only `src/dynamodb.rs` turns them into SDK calls.

[one-graph.html](one-graph.html) draws one graph with the path index: an org chart in the table and its three GSIs, and which items each read and write touches. Open it in a browser.

## Items

| Item | `pk` | `sk` | Attributes |
|---|---|---|---|
| Vertex | `V#<id>` | `V` | `lbl`, `dgr`, `rev`, `crtd`, per tree `up#<tree>`, `chldn#<tree>` and `pth#<tree>`, one per property |
| Out-edge | `V#<source>` | `O#<label>#<target>` | one per property; `lblx` and `tpth` for an edge label a path index declares (below) |
| In-edge | `V#<target>` | `I#<label>#<source>` | one per property (a copy) |
| Equality index | `P#<property key>#<S\|I\|F\|B>#<value>` | `V#<id>` | none |
| Range index | `R#<property key>#<S\|I\|F>` | `<ordered value>\0<id>` | none |
| Closure | `T#<tree>#<ancestor>` | `<descendant's label>#<depth, 3 digits>#<descendant>` | none |
| Membership | `V#<id>` | `T#<tree>` | `lbl`, one per property (a copy, kept in step by `update_vertex`), `tpth`, `sbtr`, `lblx`, `prnt`, `chld`; one per path-indexed tree the vertex is attached in |

Every `<id>`, `<source>`, `<target>`, `<ancestor>` and `<descendant>` is escaped (see below).

### Vertex attributes

- `lbl` (S): the vertex label.
- `<property key>`: one top-level attribute per property, named by its key, valued as below. Reading an item, every attribute whose name is not reserved and holds no `#` is a property; one that is not a supported value makes the item malformed.
- `dgr` (N): the number of edge items in the vertex's partition. An edge a->b counts 1 on each vertex, a self-loop 2. Maintained with `ADD` in the edge's transaction, so `delete_vertex` can require 0 atomically.
- `rev` (N): starts at 0 and grows by 1 with every property write, and with every edge write that attaches or detaches the vertex in path-indexed trees (which copies or drops its properties): by 1 however many trees one edge moves it in. Other edge writes leave it alone.
- `crtd` (S): a ULID written once by `add_vertex` (26 lower-case Crockford digits), so a vertex deleted and added again gets another. `update_vertex` and `delete_vertex` are conditioned on `rev` and `crtd` as read: a re-added vertex restarts at revision 0, and its stamp tells it apart.
- `up#<tree>` (S): the vertex's ancestors in that tree, root-most first, each escaped, joined by `#`. Absent when it has no parent.
- `chldn#<tree>` (N): its child count in that tree. Absent until it first has a child, then left at 0 when the last one goes.
- `pth#<tree>` (S): its path in that path-indexed tree (`tpth`, below), under a name no GSI uses. Absent when it has no parent there.


grady's attributes are bookkeeping, never properties. Items of an earlier layout are not supported and there is no migration: those with the properties in one `props` map read as malformed, and a table of the `#` layout (keys `#pk` and `#sk`, attributes `#label`, `#path`, ...) must be created again, as every request to it fails on the key schema.

### Values

| `Value` | Stored as |
|---|---|
| `Bool` | `BOOL` |
| `Int(i64)` | `N` |
| `Float` | `B`: the f64's 8 bytes, big-endian |
| `Str` | `S` |
| `List` | `L` |
| `Map` | `M` |

A float is binary, not a number: DynamoDB reads `1.0` back as `1` and its numbers cover only 1E-130 to 9.99E+125. As binary, `Int(1)` and `Float(1.0)` round-trip as themselves and every finite f64 is exact.

### Equality index

- One item per declared property, written with the vertex. The partition key holds the value: all vertices with one key and value are one partition, and an index start reads it whole.
- Value text by type tag: `S` the string itself, `I` the decimal integer, `F` the shortest round-trip text in `{:e}` form, `B` `true` or `false`. The type tag keeps `Int(42)` and `Str("42")` apart.
- Lists and maps get no index item.

### Range index

- One item per range-declared property of type integer, float or string. Bools, lists and maps get none.
- All vertices with one key and value type share one partition.
- Ordered value text, so byte order is value order:
  - integer: the value with its sign bit flipped, as 16 hex digits;
  - float: the f64 bits with the sign bit flipped (all bits for a negative value), as 16 hex digits;
  - string: itself (byte-wise UTF-8, DynamoDB's order).
- NUL (`keys::END`) ends the value. It sorts below every other character, so a value sorts before its extensions, and the id is everything after the first NUL. Text under a range-declared key may not contain NUL: `add_vertex` and `update_vertex` refuse it with `NulInRangeText`.
- Every item of value v sorts strictly between `v\0` and `v\u{1}`. `keys::range_of` maps each predicate to a `KeyRange` with inclusive, optionally open bounds that never equal an item: one key condition (`BETWEEN`, `>=`, `<=`). A range with lower bound above upper bound is answered with nothing and no query, as DynamoDB refuses it.

### Closure items

- One item per (ancestor, descendant) pair in a declared tree. All descendants of an ancestor are one partition.
- The sort key starts with the descendant's vertex label, so the descendants of one label are one prefix query (`<label>#`). Within a label they sort by depth, nearest first.
- All descendants are one query on the partition alone (an empty prefix; DynamoDB refuses an empty key value, so the adapter queries `pk = :pk`).
- The depth has 3 digits; the 100-operation transaction limit keeps trees far shallower.

### Path-indexed trees

Any number of declared trees may be indexed by path (`PathIndex`, several as `PathIndexes`) instead of closure items, each at most once. A vertex attached in one has a membership item there carrying these attributes (its vertex item only the path, as `pth#<tree>`), and no closure item is written for it; a vertex in several such trees has one membership item in each:

| Attribute | Value | Present |
|---|---|---|
| `tpth` | one component per level below the root: a ULID given at the attach, its 26 lower-case Crockford digits led by their count in base 36, `q` (27 bytes) | while it has a parent |
| `sbtr` | `S#<tree>#<head>`: the id of its ancestor `partition_depth` levels below the root, or its own id at or above that depth | while it has a parent |
| `lblx` | `L#<tree>#<head>#<label>` | while it has a parent |
| `prnt` | `K#<tree>#<parent>` | while it has a parent |
| `chld` | `<label>#<id>` | while it has a parent |

- Each component is led by its length, so no component is a prefix of another and a path starts with exactly its ancestors' paths. A ULID is unique, so a path never names two vertices, a detached child's included.
- Paths written before ULIDs have ordinal components (the child's ordinal in base 36 led by its digit count: `0` is `10`) and stay valid: new children under them get ULID components, and an old component never equals a new one (2 to 14 bytes against 27). Such parents may still carry a `#nxt` (N) counter; it is ignored and left as it is.
- A vertex `partition_depth` levels below a root heads a partition: it and everything under it share `sbtr` (and `lblx` per label). A vertex above that depth has a partition of its own. The key holds the tree name (which holds no `#`) and the head's escaped id, so a read from a head needs no path, and neither two roots nor two trees share a partition.

The table must have three GSIs, shared by every path-indexed tree (their keys name the tree), each with string keys and projecting every attribute (`ALL`), as each property is an attribute of its own:

| GSI | Partition key | Sort key | Answers |
|---|---|---|---|
| `subtree` | `sbtr` | `tpth` | the descendants of a vertex: all of the partition it heads, or `begins_with(tpth, <its path>)` in its head's partition |
| `labels` | `lblx` | `tpth` | the same, of one label |
| `children` | `prnt` | `chld` | a vertex's children, of one label with `begins_with(chld, <label>#)` |

Only membership items and declared out-edges are in the GSIs. A property write rewrites the membership item's three index entries, as every attribute is projected; an edge write that only moves `dgr` or `chldn#<tree>` on a vertex item reaches no GSI.

An attached vertex's membership item (`V#<id>`, `T#<tree>`) carries the five attributes, its label and a copy of its properties, so a read takes the vertex from it. Its copy of the properties is the one read at the attach, and `update_vertex` changes it with the vertex item. The vertex's `pth#<tree>` tells it has one in that tree.

#### Edges in the labels index

`PathIndex::edge_labels` declares edge labels whose out-edges are indexed by their source's place in that tree. An out-edge item holds one place, so an edge label may be declared by one path index only: `PathIndexes::parse` refuses two that share one (`ParseError::EdgeLabelsOverlap`). An out-edge item of such a label whose source has index keys in the declaring tree carries:

| Attribute | Value |
|---|---|
| `lblx` | `E#<tree>#<head>#<edge label>`: the source's tree and partition head (as in its `sbtr`), the head escaped |
| `tpth` | the source's path |

- The item lands in the `labels` GSI, sorted by its source's path: the edges of one label from a partition are one query, from a vertex below the head `begins_with(tpth, <its path>)`, which includes the vertex's own. A vertex's `lblx` starts with `L`, an edge's with `E`, so the two never share a partition.
- The in-edge item, and an out-edge whose source has no index keys (a root, a vertex outside the tree), carry neither attribute.
- `update_edge` leaves them alone; `remove_edge` deletes the item.
- They follow the source in its attach and detach, below.

## Escaping

- Labels, property keys and tree names may not contain `#` (`ParseError::ContainsSeparator`); a property key may also be no reserved attribute name (`ParseError::Reserved`). A label prefix query ends in `#` where it names a whole label, so `knows` never matches `knowsx`.
- Vertex ids may hold any non-empty text. Wherever an id is embedded (every key kind and the `up#<tree>` list), `keys::escape` maps `%` to `%25` and `#` to `%23`. An escaped id holds no `#`, so every key splits uniquely.
- `keys::unescape` reverses it and refuses text no id escapes to (a stray `%` or `#`). The mapping is injective, and an id with neither character keeps its keys byte for byte.
- NUL and `\u{1}` need no escape: an id is always the last segment of a sort key, after the NUL of a range key.
- An index partition's string value is not escaped: it is the last segment of the partition key.
- Key length: DynamoDB caps the partition key at 2,048 bytes and the sort key at 1,024. The library checks neither; an over-long key fails as `GraphError::Storage`. Each `%` or `#` in an id takes 3 bytes of a key.

## Writes

Every write is one request, but for the follow-ups of an attach or detach with many declared out-edges. A transaction holds at most 100 operations. Every attribute name in an expression is a placeholder (`#<name>`, or `#pN` for a property): several of grady's names are DynamoDB reserved words, and a property key may be one.

| Operation | DynamoDB request | Contents |
|---|---|---|
| `add_vertex` without index items | PutItem | the vertex item with a new `crtd`, condition `attribute_not_exists(pk)` |
| `add_vertex` with index items | TransactWriteItems | Put of the vertex (same condition), Put of each equality and range item |
| `update_vertex` | TransactWriteItems (UpdateItem alone when no index item changes and the vertex is in no path-indexed tree; nothing when no value changes) | Update of the vertex (`SET` of each changed property and `rev`, `REMOVE` of each removed property, condition `rev = <read> AND crtd = <read>`), Update of each of its membership items (the same `SET` and `REMOVE` of the properties, condition `attribute_exists(pk)`; a membership item gone while the vertex is as read is refused as a storage error), Delete of the old index items and Put of the new ones, for changed properties only |
| `delete_vertex` | TransactWriteItems (DeleteItem alone when it has no index items) | Delete of the vertex (condition `rev = <read> AND crtd = <read> AND dgr = 0`), Delete of its index items |
| `add_edge` | TransactWriteItems | one Update per vertex (`ADD dgr`, condition `attribute_exists(pk)`, plus the tree changes below), Put of both edge items (condition `attribute_not_exists(pk)`, each with the properties; the out-edge with `lblx` and `tpth` for a declared edge label), Put of each new closure item, Put of the child's membership item in each path-indexed tree it attaches in (no condition), Update of each declared out-edge of an attached child (below) |
| `update_edge` | TransactWriteItems | Update of both edge items: one `SET #pN` or `REMOVE #pN` per changed key, condition `attribute_exists(pk)`; no changes is a ConditionCheck of both (still checks the edge exists) |
| `reindex_edges` (out-edges an attach or detach had no room for) | TransactWriteItems | ConditionCheck of the source vertex (`pth#<tree>` as given, or `attribute_exists(pk) AND attribute_not_exists(pth#<tree>)`), then per out-edge, at most 99, `SET lblx, tpth` or `REMOVE lblx, tpth` under `attribute_exists(pk)`; refused as `Moved` (the source) or `Missing` (the first absent edge) |
| `remove_edge` | TransactWriteItems | Delete of both edge items (condition `attribute_exists(pk)`), one Update per vertex (`ADD dgr -n`, plus the tree changes below), Delete of the child's closure items, Delete of its membership item in each path-indexed tree it detaches from (no condition), Update of each declared out-edge of a detached child (below) |

A self-loop has one vertex update adding 2, as a transaction may not touch an item twice.

### Tree changes in an edge write

- Attach (`add_edge` of an edge whose label is in a declared tree): both ends are read first (one BatchGetItem). The child's update sets `up#<tree>` under the condition that it has no `up#<tree>`, no or zero `chldn#<tree>`, and its `lbl` as read (the closure items carry it). The parent's update adds 1 to `chldn#<tree>` under the condition that its `up#<tree>` is as read (or absent). One closure item per ancestor of the child, the parent included. Operations: 2 edge items + 2 vertex updates + one per ancestor, so a vertex may be at most 96 levels below its root.
- Detach (`remove_edge` of the edge through which the child hangs under the parent): the child is read first. The child's update removes `up#<tree>` under the condition that it is as read, the child has no children and its `lbl` is as read; the parent's update adds -1 to `chldn#<tree>`. Its closure items are deleted.
- Stay (`remove_edge` of a tree-label edge through which the child was read not hanging: added without the tree declared, or the child missing): the child's update is conditioned on `up#<tree>` being as read (absent if none), so an edge attached since the read is not removed from under its child.
- In a path-indexed tree an attach writes no closure item. The child's update also sets `pth#<tree>` (the parent's as read plus a new ULID component); the parent's is also conditioned on its own `pth#<tree>` (absent for a root) as read, and writes no counter, so a sibling attached since the read is no conflict. The child's update also adds 1 to `rev`, conditioned on `rev` and `crtd` as read, so an update planned before the attach and one landing between its read and write both conflict. Its membership item is put beside it, with the five attributes (`tpth` the path), its label and its properties as read: 5 operations at any depth; a path over 1,024 bytes (about 37 levels) is refused before the write (`PathTooLong`). A detach removes `pth#<tree>` from the child, with the same `rev` change and condition, and deletes its membership item: 5 operations. An edge whose label two path-indexed trees share attaches or detaches its child in both in one update of the child, `rev` moving on by 1, plus one membership item each.
- An edge of a label an `edge_labels` declares: its source is read first (strongly; alone, or in the batch read of both ends when the edge is also a tree edge). The source's update is conditioned on `pth#<tree>` as read (`attribute_not_exists(pth#<tree>)` if it had none), so a source attached, detached or moved since is `Conflict`. If an attach in the same write places the source in the declaring tree, the edge gets its new keys there.
- When a tree's `edge_labels` declares any label, an attach or detach in that tree also queries the child's out-edges of those labels (strongly, one query per label prefix, none for a child of degree 0), conditions the child's update on `dgr` as read, and adds one Update per edge, as many as fit (95 beside the 5 operations of the attach or detach, fewer with closure items or a second tree, whose edges take the room the first left): `SET lblx, tpth` (attach) or `REMOVE lblx, tpth` (detach), condition `attribute_exists(pk)`. The edge a detach deletes is left out, as a transaction may not touch an item twice. The degree does not catch one edge added and another removed since the read (a `shortcut:` in `logic`).
- The edges beyond those follow once the transaction is done, as `reindex_edges` writes (Writes table): 99 edges each, one after another, each conditioned on the child still having the `pth#<tree>` just written (none, after a detach). Until they land, those edges' items keep their old `lblx` and `tpth`, so `subtree_out_e` may find them at the old place or miss them at the new one. An edge removed in between is left out and its chunk sent again, and afterwards the child's declared out-edges are queried again (strongly) and all written again: one removed past the transaction's edges may have been swapped for one added before the commit, which the degree condition does not catch; a child moved again in between makes the rest stop, as that move re-indexes every edge of the child itself. Any other failure leaves the attach or detach done and returns `ReindexIncomplete`; `reindex_out_edges` on the child repairs it, as does its next move.
- A failed tree condition (a vertex changed since the read) is `Conflict`; so is a failed condition on a re-indexed edge.

### How refusals are told apart

- The adapter puts the conditioned vertex operation where it can identify it, and asks for the old item (`ReturnValuesOnConditionCheckFailure::ALL_OLD`) on vertex operations. No old item means the vertex is missing; an old item means its revision, creation stamp, label or tree state changed (or, for a delete with all of those as read, that it has edges).
- `transact` reports the first failed condition in request order; only without one does a `TransactionConflict` cancellation become `StoreError::Conflict`, and a throttling cancellation `StoreError::Throttled`.

## Reads

| Read | DynamoDB request |
|---|---|
| one vertex (`get_vertex`, before `update_vertex`/`delete_vertex`) | GetItem, strongly consistent before a write, eventually in a query |
| many vertices (traversals, tree checks) | BatchGetItem of at most 100 keys, strongly consistent for the tree checks of `add_edge`/`remove_edge`, eventually in traversals; unprocessed keys requested again, at most 5 requests with waits from 50 ms doubling, then `Throttled` |
| edges known by both ends (hops by key) | BatchGetItem of at most 100 edge item keys (`O#` or `I#` item in the traversed vertex's partition), eventually consistent, retried as vertex batches |
| a vertex's edges | Query `pk = V#<id> AND begins_with(sk, <O\|I>#[<label>[#]])`, all pages |
| an equality index start | Query `pk = P#... AND begins_with(sk, V#)`, all pages |
| a range index start | Query `pk = R#...` with `BETWEEN`, `>=` or `<=` on `sk`, all pages |
| a tree's descendants | Query `pk = T#<tree>#<ancestor>`, with `begins_with(sk, <label>#)` for one label, all pages |
| descendants and children in a path-indexed tree | Query on the `subtree`, `labels` or `children` GSI, all pages, reading membership items only; eventually consistent only (a GSI has no consistent read) |
| declared out-edges of a subtree (`subtree_out_e`) | Query on the `labels` GSI, `lblx = E#<tree>#<head>#<label>`, with `begins_with(tpth, ...)` below the head, all pages; eventually consistent only |
| a child's declared out-edges before its attach or detach, or a vertex's in `reindex_out_edges` | Query `pk = V#<child> AND begins_with(sk, O#<label>#)`, strongly consistent, all pages |

Every adapter read takes a `keys::Read`: `Strong` sets `ConsistentRead` and costs twice the read units of `Eventual`. The handle reads strongly only where a write is computed from the read.
