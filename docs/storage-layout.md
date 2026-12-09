# Storage layout

Everything lives in one DynamoDB table with a string partition key `pk` and a string sort key `sk`. It has no secondary index, unless trees are declared: then three GSIs, shared by all of them, over the membership items and declared out-edges (see [Path-indexed trees](#path-indexed-trees)). A vertex is one item; an edge is two items, one in each end's partition; declared value indexes add key-only items of their own, and a vertex attached in a declared tree a membership item there. Every attribute the library owns has a reserved name (`domain::RESERVED`) or, per tree, holds `#`; every other attribute of a vertex or edge item is a property (property keys may be no reserved name and may not contain `#`). Every write that touches more than one item is a single DynamoDB transaction, so the items never disagree; the one exception is an attach or detach of a vertex with more declared out-edges than its transaction holds (below). The key formats are pure functions in `src/keys.rs`; only `src/dynamodb.rs` turns them into SDK calls.

[one-graph.html](one-graph.html) draws one graph with the path index: an org chart in the table and its three GSIs, and which items each read and write touches. Open it in a browser.

## Items

| Item | `pk` | `sk` | Attributes |
|---|---|---|---|
| Vertex | `V#<id>` | `V` | `lbl`, `dgr`, `rev`, `crtd`, per tree `up#<tree>`, `chldn#<tree>`, `nxt#<tree>` and `pth#<tree>`, one per property |
| Out-edge | `V#<source>` | `O#<label>#<target>` | one per property; `lblx` and `tpth` for an edge label a tree declares (below) |
| In-edge | `V#<target>` | `I#<label>#<source>` | one per property (a copy); `lblx` and `tpth` for an edge label a second tree declares (below) |
| Equality index | `P#<property key>#<S\|N\|B>#<value>`; sharded `P#<property key>#<shard>/<count>#<S\|N\|B>#<value>` | `V#<id>` | none |
| Range index | `R#<property key>#<S\|N>`; sharded `R#<property key>#<shard>/<count>#<S\|N>` | `<ordered value>\0<id>` | none |
| Membership | `V#<id>` | `T#<tree>` | `lbl`, one per property (a copy, kept in step by `update_vertex`), `tpth`, `sbtr`, `lblx`, `prnt`, `chld`; one per tree the vertex is attached in |

Every `<id>`, `<source>` and `<target>` is escaped (see below). In a vertex's partition the sort keys `V`, `O#...`, `I#...` and `T#<tree>` start apart, so an edge prefix query never reads the vertex or a membership item.

### Vertex attributes

- `lbl` (S): the vertex label.
- `<property key>`: one top-level attribute per property, named by its key, valued as below. Reading an item, every attribute whose name is not reserved and holds no `#` is a property; one that is not a supported value makes the item malformed.
- `dgr` (N): the number of edge items in the vertex's partition. An edge a->b counts 1 on each vertex, a self-loop 2. Maintained with `ADD` in the edge's transaction, so `delete_vertex` can require 0 atomically.
- `rev` (N): starts at 0 and grows by 1 with every property write, and with every edge write that attaches or detaches the vertex in declared trees (which copies or drops its properties): by 1 however many trees one edge moves it in. Other edge writes leave it alone.
- `crtd` (S): a ULID written once by `add_vertex` (26 lower-case Crockford digits), so a vertex deleted and added again gets another. `update_vertex` and `delete_vertex` are conditioned on `rev` and `crtd` as read: a re-added vertex restarts at revision 0, and its stamp tells it apart.
- `up#<tree>` (S): the vertex's ancestors in that tree, root-most first, each escaped, joined by `#`. Absent when it has no parent.
- `chldn#<tree>` (N): its child count in that tree. Absent until it first has a child, then left at 0 when the last one goes.
- `nxt#<tree>` (N): how many children it has had in that tree, counted by `ADD` before each attach under it (`next_ordinal`) and never decreased: the last child's path component. Absent until its first attach as a parent; no GSI key, and gone with the vertex item.
- `pth#<tree>` (S): its path in that tree (`tpth`, below), under a name no GSI uses. Absent when it has no parent there.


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
- Value text by type tag: `S` the string itself, `N` a number, `B` `true` or `false`. A number that is whole and fits an i64 is its decimal integer, an `Int` and a `Float` alike (`20` and `20.0` are `N#20`); any other float is its shortest round-trip text in `{:e}` form (`N#5e-1`). So numerically equal values share one key and unequal ones never do. The type tag keeps `Int(42)` and `Str("42")` apart.
- Tables written before 2026-12-08 have integers under `I` and floats under `F` (equality and range); `reindex_vertex` deletes those.
- Lists and maps get no index item.

### Range index

- One item per range-declared property of type integer, float or string. Bools, lists and maps get none.
- All vertices with one key share one partition per value type: numbers (`N`, integers and floats together) or strings (`S`), or one per shard of each (see Shards).
- Ordered value text, so byte order is value order:
  - number: the nearest f64 (the value itself for a float) as its bits with the sign bit flipped (all bits for a negative value), 16 hex digits, then how far the exact value is from that float, as a 16-bit integer with its sign bit flipped, 4 hex digits. Rounding to the nearest float never reverses order and an i64 is at most 512 from its float, so the pair orders every integer and float exactly: `2^53 + 1` is `c3400000000000008001`, just above the float `2^53` (`c3400000000000008000`);
  - string: itself (byte-wise UTF-8, DynamoDB's order).
- NUL (`keys::END`) ends the value. It sorts below every other character, so a value sorts before its extensions, and the id is everything after the first NUL. Text under a range-declared key may not contain NUL: `add_vertex` and `update_vertex` refuse it with `NulInRangeText`.
- Every item of value v sorts strictly between `v\0` and `v\u{1}`. `keys::range_of` maps each predicate to a `KeyRange` with inclusive, optionally open bounds that never equal an item: one key condition (`BETWEEN`, `>=`, `<=`). A range with lower bound above upper bound is answered with nothing and no query, as DynamoDB refuses it.

### Shards

- A key declared with `Indexes::sharded` and a count n above 1 has its equality and range items under n partition keys, the shard and count after the key (`P#age#3/4#N#42`). One shard counts as none: the key is as above.
- A vertex's shard is the FNV-1a (64 bit) hash of its id's bytes modulo n (`keys::shard_of`); it is part of the layout and never changes.
- A key has no `#` and a type tag is a letter, so the layouts of different counts never share a partition: an old count's items are read only while `Indexes::was` names it.
- Writes delete the items of the counts `Indexes::was` names for the values they change or remove; `reindex_vertex` deletes them, the unsharded layout's and the current count's for the values a vertex holds.
- Lookups read the current count's shards and those of every count `Indexes::was` names, and return each vertex once, so a migration misses nothing.

### Path-indexed trees

Every declared tree (`Tree` in `Trees`, each named once) is indexed by path, with the `partition_depth` and `edge_labels` its `Tree` declares. A vertex attached in one has a membership item there carrying these attributes (its vertex item only the path, as `pth#<tree>`); a vertex in several trees has one membership item in each:

| Attribute | Value | Present |
|---|---|---|
| `tpth` | one component per level below the root: the vertex's ordinal among its parent's children (`nxt#<tree>` counted at the attach, from 1) in base 36, led by its digit count: `11` for 1, `210` for 36; 2 bytes up to 35, 3 up to 1,295, 4 up to 46,655, 5 up to 1,679,615 | while it has a parent |
| `sbtr` | `S#<tree>#<head>`: the id of its ancestor `partition_depth` levels below the root, or its own id at or above that depth | while it has a parent |
| `lblx` | `L#<tree>#<head>#<label>` | while it has a parent |
| `prnt` | `K#<tree>#<parent>` | while it has a parent |
| `chld` | `<label>#<id>` | while it has a parent |

- Each component is led by its length, so no component is a prefix of another and a path starts with exactly its ancestors' paths. A parent's count never goes back, so under one root a path never names two vertices, a detached child's included; under different roots it repeats (every root's first child is `11`), so the conditions that pin a place hold `up#<tree>` beside the path.
- Depth: the 1,024-byte sort key holds 512 levels of 2-byte components and, at worst (5 bytes a level, every ancestor past its 46,655th child), 204 levels up to about 1.68 million children of one parent.
- Paths written with ULID components (`q` and 26 lower-case Crockford digits, 27 bytes) stay valid: new children under them get ordinal components, and a ULID component never equals an ordinal one (27 bytes against 2 to 14). Paths from before ULIDs have ordinal components counted from 0 by a `#nxt` (N) counter, which is ignored and left as it is; the new count starts at 1 beside it, so its children past the first may share a component with new siblings (such tables need rewriting anyway, as the membership layout does).
- A vertex `partition_depth` levels below a root heads a partition: it and everything under it share `sbtr` (and `lblx` per label). A vertex above that depth has a partition of its own. The key holds the tree name (which holds no `#`) and the head's escaped id, so a read from a head needs no path, and neither two roots nor two trees share a partition.

The table must have three GSIs, shared by every declared tree (their keys name the tree), each with string keys and projecting every attribute (`ALL`), as each property is an attribute of its own:

| GSI | Partition key | Sort key | Answers |
|---|---|---|---|
| `subtree` | `sbtr` | `tpth` | the descendants of a vertex: all of the partition it heads, or `begins_with(tpth, <its path>)` in its head's partition |
| `labels` | `lblx` | `tpth` | the same, of one label |
| `children` | `prnt` | `chld` | a vertex's children, of one label with `begins_with(chld, <label>#)` |

Only membership items and declared out-edges are in the GSIs. A property write rewrites the membership item's three index entries, as every attribute is projected; an edge write that only moves `dgr` or `chldn#<tree>` on a vertex item reaches no GSI.

An attached vertex's membership item (`V#<id>`, `T#<tree>`) carries the five attributes, its label and a copy of its properties, so a read takes the vertex from it. Its copy of the properties is the one read at the attach, and `update_vertex` changes it with the vertex item. The vertex's `pth#<tree>` tells it has one in that tree.

#### Edges in the labels index

`Tree::edge_labels` declares edge labels whose out-edges are indexed by their source's place in that tree. An edge item holds one place, and an edge has two items, so an edge label may be declared by two trees: the first by name indexes it on the out-edge item, the second on the in-edge item (`Trees::edge_item`). `Trees::parse` refuses three that share one (`ParseError::EdgeLabelInThreeTrees`), as it refuses a tree named twice (`ParseError::TreeTwice`). The edge item of such a label whose source has index keys in the declaring tree carries:

| Attribute | Value |
|---|---|
| `lblx` | `E#<tree>#<head>#<edge label>`: the source's tree and partition head (as in its `sbtr`), the head escaped |
| `tpth` | the source's path |

- The item lands in the `labels` GSI, sorted by its source's path: the edges of one label from a partition are one query, from a vertex below the head `begins_with(tpth, <its path>)`, which includes the vertex's own. A vertex's `lblx` starts with `L`, an edge's with `E`, so the two never share a partition.
- An edge item of no declaring tree, and one whose source has no index keys there (a root, a vertex outside the tree), carry neither attribute.
- Both items carry the properties, so either answers `subtree_out_e` with them; `update_edge` leaves the keys alone; `remove_edge` deletes both items.
- Declaring a label in a tree that sorts before the one already declaring it moves that tree to the in-edge item, and dropping it from the first tree moves the second to the out-edge item: run `reindex_out_edges` on the sources, as for any new declaration. The item a tree used before keeps its keys, but `subtree_out_e` reads only the item the tree uses now (`Trees::edge_item`), so they are never returned; they stay in the GSI until the edge is removed.
- They follow the source in its attach and detach, below.

## Escaping

- Labels, property keys and tree names may not contain `#` (`ParseError::ContainsSeparator`); a property key may also be no reserved attribute name (`ParseError::Reserved`). A label prefix query ends in `#` where it names a whole label, so `knows` never matches `knowsx`.
- Vertex ids may hold any non-empty text. Wherever an id is embedded (every key kind and the `up#<tree>` list), `keys::escape` maps `%` to `%25` and `#` to `%23`. An escaped id holds no `#`, so every key splits uniquely.
- `keys::unescape` reverses it and refuses text no id escapes to (a stray `%` or `#`). The mapping is injective, and an id with neither character keeps its keys byte for byte.
- NUL and `\u{1}` need no escape: an id is always the last segment of a sort key, after the NUL of a range key.
- An index partition's string value is not escaped: it is the last segment of the partition key.
- Key length: DynamoDB caps the partition key at 2,048 bytes and the sort key at 1,024. The library checks neither; an over-long key fails as `GraphError::Storage`. Each `%` or `#` in an id takes 3 bytes of a key.

## Writes

Every write is one request, but for an attach, which first takes its parent's count (one UpdateItem per tree), and the follow-ups of an attach or detach with many declared out-edges. A transaction holds at most 100 operations. Every attribute name in an expression is a placeholder (`#<name>`, or `#pN` for a property): several of grady's names are DynamoDB reserved words, and a property key may be one.

| Operation | DynamoDB request | Contents |
|---|---|---|
| `add_vertex` without index items | PutItem | the vertex item with a new `crtd`, condition `attribute_not_exists(pk)` |
| `add_vertex` with index items | TransactWriteItems | Put of the vertex (same condition), Put of each equality and range item |
| `update_vertex` | TransactWriteItems (UpdateItem alone when no index item changes and the vertex is in no tree; nothing when no value changes) | Update of the vertex (`SET` of each changed property and `rev`, `REMOVE` of each removed property, condition `rev = <read> AND crtd = <read>`), Update of each of its membership items (the same `SET` and `REMOVE` of the properties, condition `attribute_exists(pk)`; a membership item gone while the vertex is as read is refused as a storage error), Delete of the old index items (and of the layouts `Indexes::was` names) and Put of the new ones, for changed properties only |
| `delete_vertex` | TransactWriteItems (DeleteItem alone when it has no index items) | Delete of the vertex (condition `rev = <read> AND crtd = <read> AND dgr = 0`), Delete of its index items and of the layouts `Indexes::was` names |
| index update (`reindex_vertex`; the parts of a `Writes::Split` write) | TransactWriteItems, one after another | Update of the vertex changing no property (`SET rev`, condition `rev = <the one before> AND crtd = <read>`), Delete and Put of up to 99 index items |
| `add_edge` | TransactWriteItems | one Update per vertex (`ADD dgr`, condition `attribute_exists(pk)`, plus the tree changes below), Put of both edge items (condition `attribute_not_exists(pk)`, each with the properties; with `lblx` and `tpth` on the item each declaring tree indexes), Put of the child's membership item in each tree it attaches in (no condition), Update of each declared out-edge of an attached child (below) |
| `add_edge` that attaches | UpdateItem per tree, before the transaction | the parent's `ADD nxt#<tree> 1`, condition `attribute_exists(pk)`, `UPDATED_NEW` (below) |
| `update_edge` | TransactWriteItems | Update of both edge items: one `SET #pN` or `REMOVE #pN` per changed key, condition `attribute_exists(pk)`; no changes is a ConditionCheck of both (still checks the edge exists) |
| `reindex_edges` (out-edges an attach or detach had no room for) | TransactWriteItems | ConditionCheck of the source vertex (`pth#<tree>` and `up#<tree>` as given, or `attribute_exists(pk) AND attribute_not_exists(pth#<tree>)`), then per out-edge, at most 99, `SET lblx, tpth` or `REMOVE lblx, tpth` under `attribute_exists(pk)`; refused as `Moved` (the source) or `Missing` (the first absent edge) |
| `move_subtree`, per vertex (`rehang`) | TransactWriteItems | Update of the vertex (`SET up#<tree>, pth#<tree>`, `ADD rev 1`, and for a root moved `ADD dgr 1`; condition `up#<tree>` and `pth#<tree>` as read or absent, `lbl`, `rev` and `crtd` as read, `dgr` as read when out-edges are re-indexed), Put of its membership item with the new keys, Update of each declared out-edge (as in an attach); below the top, a ConditionCheck that its parent still has the ancestors and path the new place was computed from; for the top only: Update of the old parent (`ADD dgr -1, chldn#<tree> -1`), Update of the new parent (`ADD dgr 1, chldn#<tree> 1`, condition `up#<tree>` and `pth#<tree>` as read), Delete of the old tree edge's items (`attribute_exists(pk)`) and Put of the new one's (`attribute_not_exists(pk)`, with the old properties). Any failed condition is `Conflict`. |
| `reindex_tree`, per vertex attached (`rehang`, kept edge) | TransactWriteItems | as `move_subtree` for a root moved, but the tree edge stays: a ConditionCheck `attribute_exists(pk)` of each of its two items instead of their Delete and Put, no degree change, and the parent's Update only `ADD chldn#<tree> 1` (with `ADD dgr 0`) under the same conditions |
| `remove_edge` | TransactWriteItems | Delete of both edge items (condition `attribute_exists(pk)`), one Update per vertex (`ADD dgr -n`, plus the tree changes below), Delete of the child's membership item in each tree it detaches from (no condition), Update of each declared out-edge of a detached child (below) |

With `Writes::Split`, a vertex write over 100 operations or 100 changed properties is made in parts, each an index update or an ordinary one: `add_vertex` puts the vertex with its first 99 index items, then `reindex_vertex` follows; `update_vertex` deletes the old values' index items, changes the properties 100 at a time (with the membership items), then puts the new values' items; `delete_vertex` deletes the index items, then the vertex with the last 99. No part leaves an index item the stored values do not explain.

A self-loop has one vertex update adding 2, as a transaction may not touch an item twice.

### Tree changes in an edge write

- Attach (`add_edge_indexed` of an edge whose label is in a declared tree): both ends are read first (one BatchGetItem). The child's update sets `up#<tree>` under the condition that it has no `up#<tree>`, no or zero `chldn#<tree>`, and its `lbl` as read (its membership item carries it). The parent's update adds 1 to `chldn#<tree>` under the condition that its `up#<tree>` is as read (or absent).
- Detach (`remove_edge_indexed` of the edge through which the child hangs under the parent): the child is read first. The child's update removes `up#<tree>` under the condition that it is as read, the child has no children and its `lbl` is as read; the parent's update adds -1 to `chldn#<tree>`.
- Stay (`remove_edge` of a tree-label edge through which the child was read not hanging: added without the tree declared, or the child missing): the child's update is conditioned on `up#<tree>` being as read (absent if none), so an edge attached since the read is not removed from under its child.
- Before the transaction, once nothing read refuses the attach, the parent's count is taken: one UpdateItem `ADD nxt#<tree> :one` with condition `attribute_exists(pk)` and `ReturnValues UPDATED_NEW` per tree attached in (concurrently), its result the child's component. A parent gone since the read is `VertexMissing`; `TransactionConflict` is `Conflict`, throttling `Throttled`; an attach that fails after it leaves a gap. The child's update also sets `pth#<tree>` (the parent's as read plus that component); the parent's is also conditioned on its own `pth#<tree>` (absent for a root) as read, and carries no condition on the count, so a sibling attached since the read is no conflict. The child's update also adds 1 to `rev`, conditioned on `rev` and `crtd` as read, so an update planned before the attach and one landing between its read and write both conflict. Its membership item is put beside it, with the five attributes (`tpth` the path), its label and its properties as read: 5 operations at any depth, plus the count; a path over 1,024 bytes is refused before the write (`PathTooLong`; before the count when even a 2-byte component would not fit). A detach removes `pth#<tree>` from the child, with the same `rev` change and condition, and deletes its membership item: 5 operations. An edge whose label two trees share attaches or detaches its child in both in one update of the child, `rev` moving on by 1, plus one membership item each.
- An edge of a label an `edge_labels` declares: its source is read first (strongly; alone, or in the batch read of both ends when the edge is also a tree edge). The source's update is conditioned on `pth#<tree>` and `up#<tree>` as read (`attribute_not_exists(pth#<tree>)` if it had no path; a path alone may repeat under another root), so a source attached, detached or moved since is `Conflict`. If an attach in the same write places the source in the declaring tree, the edge gets its new keys there.
- When a tree's `edge_labels` declares any label, an attach or detach in that tree also queries the child's out-edges of those labels (strongly, one query per label prefix, none for a child of degree 0, nor in a detach for one of degree 1, whose only edge is the one deleted), conditions the child's update on `dgr` as read, and adds one Update per edge, as many as fit (95 beside the 5 operations of the attach or detach, fewer with a second tree, whose edges take the room the first left): `SET lblx, tpth` (attach) or `REMOVE lblx, tpth` (detach), condition `attribute_exists(pk)`. The edge a detach deletes is left out, as a transaction may not touch an item twice. The degree does not catch one edge added and another removed since the read (a `shortcut:` in `logic`).
- The edges beyond those follow once the transaction is done, as `reindex_edges` writes (Writes table): 99 edges each, one after another, each conditioned on the child still having the `pth#<tree>` and `up#<tree>` just written (none, after a detach). Until they land, those edges' items keep their old `lblx` and `tpth`, so `subtree_out_e` may find them at the old place or miss them at the new one. An edge removed in between is left out and its chunk sent again, and afterwards the child's declared out-edges are queried again (strongly) and all written again: one removed past the transaction's edges may have been swapped for one added before the commit, which the degree condition does not catch; a child moved again in between makes the rest stop, as that move re-indexes every edge of the child itself. Any other failure leaves the attach or detach done and returns `ReindexIncomplete`; `reindex_out_edges` on the child repairs it, as does its next move.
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
| descendants and children in a tree | Query on the `subtree`, `labels` or `children` GSI, all pages, reading membership items only; eventually consistent only (a GSI has no consistent read) |
| declared out-edges of a subtree (`subtree_out_e`) | Query on the `labels` GSI, `lblx = E#<tree>#<head>#<label>`, with `begins_with(tpth, ...)` below the head, all pages; eventually consistent only |
| a child's declared out-edges before its attach or detach, or a vertex's in `reindex_out_edges` | Query `pk = V#<child> AND begins_with(sk, O#<label>#)`, strongly consistent, all pages |

Every adapter read takes a `keys::Read`: `Strong` sets `ConsistentRead` and costs twice the read units of `Eventual`. The handle reads strongly only where a write is computed from the read.
