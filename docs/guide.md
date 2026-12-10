# Guide

The details behind the [README](../README.md): how each operation behaves, what it costs and where its limits are. Every example runs (it is a doctest). The traversal language is in [traversal.md](traversal.md), its Gremlin equivalents in [gremlin.md](gremlin.md).

- [The graph handle](#the-graph-handle)
- [Vertices, properties and values](#vertices-properties-and-values)
- [Edges and edge properties](#edges-and-edge-properties)
- [Update and delete](#update-and-delete)
- [Split writes](#split-writes)
- [Value indexes](#value-indexes)
- [Declared trees](#declared-trees)
- [The path index](#the-path-index)
- [Edges indexed by their source's path](#edges-indexed-by-their-sources-path)
- [Traversals](#traversals)
- [Plain arguments and their errors](#plain-arguments-and-their-errors)
- [The pure core underneath](#the-pure-core-underneath)
- [Sharing the handle between tasks](#sharing-the-handle-between-tasks)
- [Backfill after a declaration change](#backfill-after-a-declaration-change)
- [Errors](#errors)
- [Cost model](#cost-model)
- [Limits and known gaps](#limits-and-known-gaps)

## The graph handle

Everything goes through a graph handle `g`, as in Gremlin. It holds the storage and the declared indexes and trees, so every read and write uses the same declarations. `Graph::builder()` requires the storage (leaving it out does not compile); indexes and trees default to none.

Storage is a plain struct of async closures, one per storage operation (no trait):

- `dynamodb::storage(client, table)`: the DynamoDB adapter.
- `Memory::new().storage()`: items in memory, with the write conditions the adapter checks. For tests and examples, not for production.
- `Storage::builder()`: your own closures, every one required. Its fields are public, so you can also wrap a few operations of an existing storage, for metrics for example.

## Vertices, properties and values

A vertex has an id, a label and properties. Ids, labels, property keys and tree names are built through `parse`, so holding one proves it is valid. An id is any non-empty text; labels, property keys and tree names are non-empty and may not contain `#`, and a property key may not be one of the attribute names grady keeps (`domain::RESERVED`: `pk`, `lbl`, `rev`, ...). A `Value` is a bool, a 64-bit integer, a finite float, a string, a list or a map; lists and maps nest.

```rust
use std::collections::BTreeMap;

use grady_db::domain::{Float, Label, ParseError, Properties, PropertyKey, Value, Vertex, VertexId};

let key = |k: &str| PropertyKey::parse(k).unwrap();
let sensor = Vertex {
    id: VertexId::parse("site-1/sensor#7")?, // any non-empty text
    label: Label::parse("sensor")?,
    properties: Properties::from([
        (key("active"), Value::Bool(true)),
        (key("slot"), Value::Int(3)),
        (key("scale"), Value::Float(Float::parse(0.5)?)),
        (key("unit"), Value::Str("kWh".into())),
        (key("tags"), Value::List(vec![Value::Str("roof".into())])),
        (key("meta"), Value::Map(BTreeMap::from([("vendor".into(), Value::Str("acme".into()))]))),
    ]),
};
assert_eq!(sensor.properties.len(), 6);
assert!(Label::parse("has#child").is_err()); // '#' separates key segments
assert!(Float::parse(f64::NAN).is_err()); // NaN and the infinities are refused
assert_ne!(Value::Int(1), Value::Float(Float::parse(1.0)?)); // stored as written
# Ok::<(), ParseError>(())
```

Integers and floats are stored as written (`1` reads back as `Int(1)`, `1.0` as a `Float`), but predicates, indexes and `order` treat them as one number type, by exact value: `has(x, 1)` matches `1.0`, and `2^53 + 1` is above the float `2^53` though it rounds to it.

## Edges and edge properties

An edge is identified by (source, label, target): there are no parallel edges and no edge id. Both vertices must exist. An edge carries its own properties, read together with the edge.

## Update and delete

```rust
use grady_db::domain::{Properties, Value};
use grady_db::graph::Graph;
use grady_db::logic::GraphError;
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), GraphError> {
    let g = Graph::builder().storage(Memory::new().storage()).build();
    g.add_vertex("alice", "person", [("nick", "al".into())]).await?;
    g.add_vertex("bob", "person", Properties::new()).await?;

    // An edge with a property; adding it again is GraphError::EdgeExists.
    g.add_edge("alice", "knows", "bob", [("since", 2019.into())]).await?;
    let again = g.add_edge("alice", "knows", "bob", Properties::new()).await;
    assert!(matches!(again, Err(GraphError::EdgeExists(_))));

    // Edge properties change one by one, with no read: Some sets, None removes.
    g.update_edge("alice", "knows", "bob", [("since", Some(2020.into()))]).await?;
    let since = g.v(["alice"]).out_e("knows").values("since").await?;
    assert_eq!(since, [Value::from(2020)]);

    // Vertex properties: a read, then one conditional write. Label and id never change.
    g.update_vertex("alice", [("nick", None)]).await?;
    assert!(g.get_vertex("alice").await?.unwrap().properties.is_empty());

    // A vertex with edges cannot be deleted (VertexHasEdges): remove the edges first.
    let busy = g.delete_vertex("bob").await;
    assert!(matches!(busy, Err(GraphError::VertexHasEdges(_))));
    g.remove_edge("alice", "knows", "bob").await?;
    g.delete_vertex("bob").await
}
```

- `update_vertex` and `delete_vertex` are optimistic: they read the vertex and write only if its revision and creation stamp are still as read (so a vertex deleted and added again since is told apart). If another writer got there first, the result is `GraphError::Conflict` and nothing was written; call again (it reads again).
- Degree rule: each vertex counts its edges in the same transaction as the edge write, and `delete_vertex` requires that count to be 0.
- `delete_vertex_cascade` removes the edges first, one `remove_edge` after another (edges to tree children before the edge to its own parent), then the vertex. It is not atomic, but every step leaves a valid graph: if it fails, some edges are gone and the vertex is still there; call it again. An edge added meanwhile makes it fail with `VertexHasEdges`.
- Refusals for missing or existing things: `VertexMissing`, `EdgeMissing`, `VertexExists`, `EdgeExists`.


## Split writes

DynamoDB writes at most 100 items in one transaction. By default a vertex write that needs more (over 99 index items, or very many changed properties) is refused, so every write is all or nothing. Build the handle with `.writes(Writes::Split)` to have it split instead:

- `add_vertex`: the vertex with its first 99 index items, then the rest as `reindex_vertex` writes them.
- `update_vertex`: the old values' index items deleted (99 a transaction), then the properties changed (100 a write), then the new values' items put.
- `delete_vertex`: the index items deleted, then the vertex with the last 99.

The order never leaves an index item the vertex's values do not explain: a half-done write can make a lookup miss the vertex, never find it by a wrong value. A write within 100 operations and 100 changed properties is still one transaction. `reindex_vertex` follows the handle's setting too: with `Writes::Atomic` it refuses to give a vertex more than 99 index items (`TransactionTooLarge`), so the vertex stays deletable in one transaction. If a later part fails, the result is `WriteIncomplete`: run `reindex_vertex`, then repeat the write.

## Value indexes

Without an index, a traversal can only start from known ids. To find vertices by a property, declare the key in the handle's `Indexes`: `IndexKind::Equality` (exact value), `IndexKind::Range` (comparisons on integers, floats and strings) or `IndexKind::Both`. Every write through the handle keeps the index items in step, in the vertex's transaction.

```rust
use grady_db::domain::{IndexKind, Indexes, PropertyKey};
use grady_db::graph::{Graph, gte, neq};
use grady_db::logic::GraphError;
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (city, age) = (PropertyKey::parse("city")?, PropertyKey::parse("age")?);
    let indexes = Indexes::from([(city, IndexKind::Equality), (age, IndexKind::Range)]);
    let g = Graph::builder().storage(Memory::new().storage()).indexes(indexes).build();
    g.add_vertex("alice", "person", [("city", "Ghent".into()), ("age", 31.into())]).await?;
    g.add_vertex("bob", "person", [("city", "Ghent".into()), ("age", 12.into())]).await?;

    // Starts from the indexes: one query each, no scan.
    assert_eq!(g.v_has("city", "Ghent").count().await?, 2);
    assert_eq!(g.v_has_where("age", gte(18)).count().await?, 1);

    // A start the declaration cannot answer is refused by the terminal, before any call.
    let by_age = g.v_has("age", 31).count().await;
    assert!(matches!(by_age, Err(GraphError::NotIndexed(_))));
    let not_31 = g.v_has_where("age", neq(31)).count().await;
    assert!(matches!(not_31, Err(GraphError::NotRangeIndexable(_))));
    Ok(())
}
```

- No automatic backfill: a vertex written before a key was declared, or by a writer with another declaration, is not in the index, and a lookup cannot tell. `g.reindex_vertex(id)` rewrites one vertex's index items to the handle's declaration: it puts the items it asks for and deletes the other items the vertex's values could have, in updates of 99 items, one after another. Run it over every vertex the declaration change concerns; you supply the ids, as there is no scan. Not atomic: on an error (`Conflict` if the vertex changed meanwhile) call it again.
- Lists and maps are never indexed (`v_has` refuses them with `NotIndexable`); bools have no range index.
- A popular value, or a busy range-indexed key, is one partition and can throttle. `Indexes::new().sharded(key, kind, Shards::parse(n)?)` spreads the key over n partitions, each vertex in one (a fixed hash of its id); every lookup on the key then queries all n.
- To change a count, name the old one with `.was(key, old)` on every handle (`Shards::ONE` when sharding a key for the first time). Lookups then read the old layout too, so nothing is missed, and writes delete the old layout's items of the values they change or remove (up to 2 more deletes per value and count, counted against the transaction's 100 operations). Run `reindex_vertex` over every vertex with the key, then drop `.was`. `.was` must be on every writer from the moment the count changes: a count that any write went past without it holds items for values vertices no longer have, which nothing can find to delete. Never name such a count, nor return to it.
- Text under a range-declared key may not contain NUL (`NulInRangeText`).

```rust
use grady_db::domain::{IndexKind, Indexes, ParseError, PropertyKey, Shards};

// "city" was one partition per value; spread it over 8 while vertices are reindexed.
let city = PropertyKey::parse("city")?;
let indexes = Indexes::new()
    .sharded(city.clone(), IndexKind::Equality, Shards::parse(8)?)
    .was(city.clone(), Shards::ONE);
assert_eq!(indexes.shards(&city), Shards::parse(8)?);
# Ok::<(), ParseError>(())
```


## Declared trees

When some edges form a hierarchy (site, building, meter, sensor), declare them as a tree in the handle's `Trees`. The library keeps each vertex's ancestor list on the vertex, so "all ancestors" costs one vertex read, and indexes every tree by path ([The path index](#the-path-index)):

| | Every declared tree |
|---|---|
| What is stored | per vertex and tree, a membership item with its path, label and properties, and its entry in each of three GSIs |
| Descendants | one query with the vertices' labels and properties |
| Children | `children`: one query with labels and properties |
| Consistency of those reads | eventually consistent only (GSIs) |
| Attach | 5 operations at any depth plus the parent's count (one UpdateItem); 512 levels of 2-byte components, at worst 204 (the 1,024-byte path) |
| Load, 10,000 vertices* | 15.0 write units a vertex (14.0 measured, plus the parent's count) |
| Subtree of 5,488 vertices* | 240 read units, 19 requests |
| A property write | one transaction: the vertex item and each of its membership items; 7 write units for a vertex in one tree* |
| Several hierarchies over the same vertices | yes, one declaration and one membership item each |

\* Measured on the AWS Emulator on 2026-12-06 with `examples/scale.rs` (small properties, its chain cut to 30 levels for that run; the example now builds 90); see [docs/tree-index-proposal.md](tree-index-proposal.md).

```rust
use grady_db::domain::{Label, Labels, Parent, Properties, Tree, TreeName, Trees};
use grady_db::graph::Graph;
use grady_db::logic::GraphError;
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let has = Labels::prefix(Label::parse("has_")?); // has_meter, has_sensor, ...
    let tree = Tree { edges: has, parent: Parent::Source, partition_depth: 0, edge_labels: Labels::none() };
    let trees = Trees::parse([(TreeName::parse("nodes")?, tree)])?;
    let g = Graph::builder().storage(Memory::new().storage()).trees(trees).build();
    for (id, label) in [("site", "site"), ("meter", "meter"), ("sensor", "sensor")] {
        g.add_vertex(id, label, Properties::new()).await?;
    }
    // Top-down: only a leaf attaches.
    g.add_edge("site", "has_meter", "meter", Properties::new()).await?;
    g.add_edge("meter", "has_sensor", "sensor", Properties::new()).await?;

    assert_eq!(g.v(["sensor"]).ancestors("nodes").count().await?, 2);
    assert_eq!(g.v(["site"]).descendants("nodes", "sensor").count().await?, 1);
    // The nearest of the sensor and its ancestors that is a meter.
    let meter = g.v(["sensor"]).nearest("nodes", |b| b.has_label("meter")).ids().await?;
    assert_eq!(meter[0].as_str(), "meter");

    // A tree edge from a vertex to itself is refused before any storage call.
    let refused = g.add_edge("site", "has_meter", "site", Properties::new()).await;
    assert!(matches!(refused, Err(GraphError::TreeLoop(..))));
    Ok(())
}
```

- The handle passes its `Trees` to every `add_edge` and `remove_edge` (with the core, pass the same ones yourself). An edge added without the declaration is not in the tree until `g.reindex_tree` attaches it ([Backfill](#backfill-after-a-declaration-change)).
- A vertex has at most one parent per tree (`TreeParentExists`), and there are no cycles.
- Only leaves attach and detach (`TreeHasChildren`): build a tree top-down and take it apart bottom-up.
- `g.move_subtree(tree, vertex, parent, label)` moves a vertex with everything under it, a root included. The vertex's tree edge is replaced by one of `label` from `parent` (keeping the old edge's properties), and the vertex gets its new path, in one transaction. Then each vertex below gets its new path, top-down, one transaction each, keeping its place among its siblings.
  - It is refused before any write if `parent` is the vertex or below it (`TreeLoop`), or if `label` is not one of the tree's edges (`NotTreeEdge`). It is also refused if the old or new edge's label is in another tree or an `edge_labels` (`MoveShared`).
  - It is not atomic. While it runs, the vertices not yet rewritten answer tree reads at their old place. If it stops after the first write, you get `MoveIncomplete`: call it again with the same arguments, which finds the vertex under `parent` and finishes the rest. If the error inside is `ReindexIncomplete`, also run `reindex_out_edges` on the vertex it names: the repeat skips vertices already in place.
  - Your part: run one move per tree at a time, and finish a `MoveIncomplete` before starting another move in that tree. The cycle check reads ancestors that are stale below an unfinished move, so two overlapping moves can build a cycle.
- A vertex with no edges but still a parent or children in a tree (its tree edge went without the declaration) is not deleted (`VertexInTree`): add the edge back, then remove it with the tree declared.

## The path index

Every declared tree is indexed by path, with the partition depth and edge labels its `Tree` declares. A vertex attached in a tree gets a membership item there with its path below its root (one component per level: its ordinal among its parent's children, counted when it is attached, in base 36 led by its digit count, 2 to 5 bytes up to about 1.68 million children), its label and a copy of its properties, and the three GSIs answer the tree reads with the vertices' labels and properties, so `descendants` and the `children` step read no vertex afterwards. `ancestors` and `nearest` read the vertex item.

```rust
use grady_db::domain::{Label, Labels, Parent, Properties, Tree, TreeName, Trees};
use grady_db::graph::Graph;
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes = TreeName::parse("nodes")?;
    // One index partition per child of a root; 0 is one per root.
    let tree = Tree { edges: Labels::prefix(Label::parse("has_")?), parent: Parent::Source, partition_depth: 1, edge_labels: Labels::none() };
    let g = Graph::builder()
        .storage(Memory::new().storage())
        .trees(Trees::parse([(nodes, tree)])?)
        .build();
    for (id, label) in [("site", "site"), ("meter", "meter"), ("sensor", "sensor")] {
        g.add_vertex(id, label, Properties::new()).await?;
    }
    g.add_edge("site", "has_meter", "meter", Properties::new()).await?;
    g.add_edge("meter", "has_sensor", "sensor", Properties::new()).await?;

    assert_eq!(g.v(["site"]).descendants("nodes", "sensor").count().await?, 1);
    let meters = g.v(["site"]).children("nodes", None).vertices().await?;
    assert_eq!(meters[0].label.as_str(), "meter");
    assert_eq!(g.v(["sensor"]).ancestors("nodes").count().await?, 2);
    Ok(())
}
```

- The table needs three GSIs with string keys, each projecting every attribute (`ALL`): `subtree` (`sbtr`, `tpth`), `labels` (`lblx`, `tpth`) and `children` (`prnt`, `chld`); the README shows the `create-table` command. An existing table gets them with `update-table`, one GSI per request; with CloudFormation, one per stack update and not through a CDK hotswap deploy, which creates the index without recording it in the stack. See [docs/storage-layout.md](storage-layout.md). [docs/one-graph.html](one-graph.html) draws an example table and its GSIs.
- Tree reads through the indexes are eventually consistent: a read right after a write can miss it. `ancestors` and `nearest` read the vertex item.
- An attach is 5 operations at any depth (two edge items, two vertex updates, the membership item) and, before them, one UpdateItem counting the parent's children (`nxt#<tree>`): one more request, billed on the parent's whole item size (1 write unit per started KB). The depth limit is the path: 1,024 bytes (`PathTooLong`), 2 bytes a level for a parent's first 35 children, at most 5 bytes up to about 1.68 million, so 512 levels down to 204 at worst.
- The vertex item is in no GSI: its counters (`dgr`, `chldn#`) and a vertex outside every tree are written once. A property write updates the vertex and each of its membership items in one transaction.
- `partition_depth` sets how the subtree and label indexes are partitioned: each vertex that many levels below a root heads a partition holding everything under it.
  - From a vertex at that depth, `descendants` is one round trip: the vertex's read and the query of its partition run together.
  - From a vertex below it, one query more; from above it, one query per level down to it and one per partition, in parallel. A start the run has read already (as after `v`) skips the query that guesses it heads a partition.
  - With one root per tenant, 0 gives each tenant its own partition. With one shared root above the tenants, set the depth of the tenant (2 for root, partner, company).
  - A partition is one DynamoDB partition key: a very large subtree under one head can throttle. Changing the depth means rewriting every membership item's keys.
- A table written before membership items (closure items, or paths on the vertex items) is not converted: there is no backfill. Write the tree again, top-down.

## Edges indexed by their source's path

Declare edge labels in `Tree::edge_labels`, and each out-edge of those labels whose source is attached in that tree carries its source's place in the `labels` GSI. `subtree_out_e` then reads the edges of one label from a vertex and its whole subtree in one query, with their properties, instead of one query per source; `edges_with_paths` returns each source's path beside its edge.

```rust
use std::collections::BTreeMap;
use grady_db::domain::{Float, Label, Labels, Parent, Properties, Tree, TreeName, Trees, Value};
use grady_db::graph::Graph;
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes = TreeName::parse("nodes")?;
    let weight = Labels::from(Label::parse("weight")?);
    let tree = Tree { edges: Labels::prefix(Label::parse("has_")?), parent: Parent::Source, partition_depth: 0, edge_labels: weight };
    let g = Graph::builder()
        .storage(Memory::new().storage())
        .trees(Trees::parse([(nodes, tree)])?)
        .build();
    for (id, label) in [("acme", "company"), ("north", "site"), ("hall", "building"), ("m1", "sensor")] {
        g.add_vertex(id, label, Properties::new()).await?;
    }
    g.add_edge("acme", "has_site", "north", Properties::new()).await?;
    g.add_edge("north", "has_building", "hall", Properties::new()).await?;
    let split = BTreeMap::from([("electricity#cooling".to_owned(), Value::Float(Float::parse(0.25)?))]);
    g.add_edge("north", "weight", "m1", [("split", Value::Map(split.clone()))]).await?;
    g.add_edge("hall", "weight", "m1", [("split", Value::Map(split))]).await?;

    // Both weight edges of acme's company, in one query of the labels GSI.
    let mut found = g.v(["acme"]).subtree_out_e("nodes", "weight").edges_with_paths().await?;
    found.sort_by(|a, b| a.1.cmp(&b.1));
    let sources: Vec<(&str, &str)> = found
        .iter()
        .map(|(e, path)| (e.edge.source.as_str(), path.as_ref().map_or("", |p| p.as_str())))
        .collect();
    let [(north, above), (hall, path)] = sources[..] else { panic!("two edges") };
    // One component a level: the ordinal among its parent's children, led by its digit count.
    assert_eq!((north, hall, above, path), ("north", "hall", "11", "1111"));
    Ok(())
}
```

- Only edges of a declared label whose source has a path are indexed: not those of a root, nor of a vertex outside the tree.
- Up to two trees may declare one edge label: the first by name indexes it on the out-edge item, the second on the in-edge item. A third is refused (`EdgeLabelInThreeTrees`). Declaring the label in a tree that sorts before the one already declaring it moves that one to the in-edge item, and dropping it from the first moves the second to the out-edge item: run `g.reindex_out_edges` on the sources. The keys left on the item a tree no longer uses are never read, but stay stored until the edge is removed.
- Adding such an edge reads its source first (strongly consistent) and is a `Conflict` if the source moved since.
- Attaching or detaching a vertex rewrites its declared out-edges: one strong query per declared label prefix, one update per edge. Up to 95 go in the attach's own transaction (fewer when the edge attaches its child in a second tree); the rest follow in transactions of 99 once it is done, and keep their old keys until then. A follow-up never writes keys for a place the vertex has left since. If one fails, the attach or detach is done and returns `ReindexIncomplete`: run `g.reindex_out_edges(vertex)`, not the write again.
- `subtree_out_e` costs what `descendants` costs and is eventually consistent like it. A label not declared is refused (`NotEdgeIndexed`), as is a tree the handle does not declare (`NotPathIndexed`, as for `descendants` and `children`).
- There is no automatic backfill: edges added before their label was declared are not indexed until their source is attached again, or `g.reindex_out_edges(source)` gives them the keys its current place gives them (a strong read of the source, one strong query per declared label prefix, one transaction per 99 edges).


## Traversals

A traversal is a start on the handle, steps and an async terminal. The builder is typed: traversers sit on vertices or on edges, and a step that makes no sense there does not compile (`in_v` on vertices, `vertices()` on edges). Results are a bag (a vertex reached twice comes back twice) and their order is unspecified, except after `order`.

```rust
use grady_db::domain::{Label, Labels, Order};
use grady_db::graph::anon::*;
use grady_db::graph::{Direction, Graph, between, gt};
use grady_db::memory::Memory;

let g = Graph::builder().storage(Memory::new().storage()).build();
let l = |s: &str| Label::parse(s).unwrap();
let site = || g.v(["site-1"]);

// Hops: one label, every label (None), a set, a prefix, minus some labels.
let meters = site().out("has_meter");
let neighbours = site().both(None);
let some = site().out(Labels::any_of([l("has_meter"), l("has_sensor")]));
let children = site().out(Labels::prefix(l("has_")).except([l("has_formula")]));
let grants = site().in_e(Labels::all().only([l("reads"), l("writes")])); // one query
// A direction chosen at run time: out, in_ and both are shorthands for to.
let upwards = true;
let next = site().to(if upwards { Direction::In } else { Direction::Out }, "has_meter");

// Hops to known other ends, read by key: no query, whatever the degree.
let granted = site().in_e_from(["reads", "writes"], ["user-1"]);
let readers = site().in_from(["reads"], ["user-1"]);

// Filters and predicates (Gremlin's P), on vertices and on edges.
let hot = site()
    .out("has_sensor")
    .has_label("sensor")
    .has("temp", gt(80)) // the same as has_where("temp", gt(80))
    .has_not("disabled")
    .not(has_id(["sensor-9"])); // by id, no read
let recent = site().out_e("has_sensor").has("since", between(2020, 2025)).in_v();

// Sub-traversals.
let metered = site().out(None).where_(out("has_sensor"));
let not_sensors = site().out(None).not(has_label("sensor"));
let self_and_children = site().union(|u| u.branch(|b| b).branch(|b| b.out(None)));

// Bounded repeats: times(n) closes the repeat; before it nothing else can follow.
let two_down = site().repeat(|b| b.out(None)).times(2);
let every_round = site().repeat(|b| b.out(None)).emit().times(3);
let reachable = site().emit().repeat(|b| b.out(None)).visit_once().times(50);
let company = site().repeat(|b| b.in_(None)).until(|c| c.has_label("company")).times(20);

// Order, limit, dedup: the first three distinct children by name.
let first = site().out(None).dedup().order("name", Order::Asc).limit(3);

// Declared trees.
let path = site().ancestors("nodes");
let subtree = site().descendants("nodes", None);
```

| Group | Steps |
|---|---|
| Starts | `g.v(ids)`, `g.v_unchecked(ids)`, `g.v_has(key, value)`, `g.v_has_where(key, predicate)` |
| Hops | `out`, `in_`, `both`, `to(direction, labels)` (to vertices); `out_e`, `in_e`, `both_e`, `to_e(direction, labels)` (to edges); `in_v`, `out_v`, `other_v`, `both_v` (edges to vertices) |
| Hops by key | `out_to`, `in_from`, `both_with` (to vertices); `out_e_to`, `in_e_from`, `both_e_with` (to edges): explicit labels, known other ends |
| Filters | `has_label`, `has`, `has_where`, `has_key`, `has_not`, `has_id`, `where_`, `not`, `simple_path`, `dedup`, `limit` |
| Combine | `union` |
| Repeat | `repeat(body)`, then `emit()` or `until(cond)`, `visit_once()`, and always `times(n)`; `emit().repeat(body)` for emit-first |
| Sort | `order(key, Order::Asc)` or `Order::Desc` (not inside bodies) |
| Trees | `ancestors(tree)`, `descendants(tree, label)`, `nearest(tree, body)` |

| Terminal | Returns |
|---|---|
| `.ids()` | `Vec<VertexId>` (vertex traversals) |
| `.vertices()` | `Vec<Vertex>` (vertex traversals) |
| `.edges()` | `Vec<EdgeWithProperties>` (edge traversals) |
| `.paths()` | `Vec<Vec<Element>>` |
| `.count()` | `usize` |
| `.values(key)` | `Vec<Value>` of one key |
| `.value_rows(keys)` | `Vec<Vec<Option<Value>>>` of several keys |
| `.group_count()` | `BTreeMap<Element, usize>` |
| `.group_count_by_label()` | `BTreeMap<Label, usize>` |
| `.group_count_by(key)` | `BTreeMap<Value, usize>` of one key |

The full semantics and the cost of each step are in [docs/traversal.md](traversal.md).

## Plain arguments and their errors

- Ids, labels, property keys and tree names are `&str`, `String` or the parsed type. Values are Rust literals: an integer is `Value::Int`, `&str` and `String` a string, `bool`, `f64` (finite) and `Float`, or a `Value`. A hop's labels are also `None` (all) or a `Labels` value.
- Predicates are Gremlin's `P`: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `between` (lower bound inclusive). `has(key, x)` tests equality for a value and the predicate for a `P`; a value and a predicate never have the same type, so there is no ambiguity.
- An invalid argument does not panic and needs no `?` on the step: the traversal keeps the first one and its terminal returns it as `GraphError::Invalid`, naming the argument, before any storage call. A start the indexes cannot answer is returned the same way.

```rust
use grady_db::domain::ParseError;
use grady_db::graph::Graph;
use grady_db::logic::GraphError;
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let g = Graph::builder().storage(Memory::new().storage()).build();
    let found = g.v(["alice"]).out("kn#ows").has("age", f64::NAN).count().await;
    let label = ParseError::ContainsSeparator("label", "kn#ows".into());
    assert_eq!(found, Err(GraphError::Invalid(label)));
}
```

## The pure core underneath

The handle is a thin layer. Underneath, `logic` (the writes) and `traversal` (the builder and its terminals) are pure functions that take each storage operation as an async closure parameter; the handle parses the arguments and passes its own closures in. Use the core directly to choose the closures per call. Every traversal terminal takes the same six closures, in this order: edge queries, batch vertex reads, batch edge reads, index prefix queries, tree index queries, range queries.

```rust
use grady_db::domain::{Label, VertexId};
use grady_db::keys::Read;
use grady_db::memory::Memory;
use grady_db::traversal::{self, Traversal};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let s = Memory::new().storage();
    let t = Traversal::v([VertexId::parse("alice")?]).out(Label::parse("knows")?);
    let found = traversal::ids(
        &t,
        |prefix| (s.query_edges)((prefix, Read::Eventual)),
        |keys| (s.get_vertices)((keys, Read::Eventual)),
        |keys| (s.get_edges)(keys),
        |prefix| (s.query_prefix)(prefix),
        |query| (s.query_index)(query),
        |range| (s.query_range)(range),
    )
    .await?;
    assert!(found.is_empty());
    Ok(())
}
```

## Sharing the handle between tasks

Every future of the library is `Send` whenever the storage closures and their futures are: all writes and terminals on the handle (whose `Storage` ports always are), and the `logic` and `traversal` functions given `Send` closures. `Graph` is `Send + Sync`, so an `Arc<Graph>` serves every task of a multi-threaded runtime, as in an axum or Lambda handler. A query borrows the handle, so each task holds its own clone of the `Arc`. The library starts no runtime; a multi-threaded tokio runtime needs tokio's `rt-multi-thread` feature.

```rust
use std::sync::Arc;

use grady_db::domain::VertexId;
use grady_db::graph::Graph;
use grady_db::memory::Memory;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let g = Arc::new(Graph::builder().storage(Memory::new().storage()).build());
    for id in ["alice", "bob", "carol"] {
        g.add_vertex(id, "person", [("name", id.into())]).await?;
    }
    g.add_edge("alice", "knows", "bob", [("since", 2019.into())]).await?;
    g.add_edge("bob", "knows", "carol", [("since", 2020.into())]).await?;

    let tasks: Vec<_> = (["alice", "bob"].into_iter())
        .map(|start| {
            let g = Arc::clone(&g);
            tokio::spawn(async move { g.v([start]).out("knows").ids().await })
        })
        .collect();
    let mut found = Vec::new();
    for task in tasks {
        found.push(task.await??);
    }
    assert_eq!(found, [[VertexId::parse("bob")?], [VertexId::parse("carol")?]]);
    Ok(())
}
```

## Backfill after a declaration change

Indexes and trees cover what was written while they were declared. After declaring a new index key, a new shard count or a new tree, bring the existing data in yourself: there is no scan, so you supply the ids (from your own records, or an export).

- `g.reindex_vertex(id)` per vertex rewrites its value index items to the handle's declaration. Run many at once with bounded concurrency, and retry `Conflict` (the vertex changed meanwhile) and `Throttled` (with backoff).
- `g.reindex_tree(tree, root)` per root attaches, top-down, every vertex whose tree edge was added before the tree was declared. It keeps the edges and their properties, gives each vertex its path and membership item, and indexes its declared out-edges; one transaction per vertex. It returns how many it attached; calling it again skips what is done, so after an error just call it again (after `ReindexIncomplete`, also run `reindex_out_edges` on the vertex it names).
  - Start from the tree's roots. A branch attached earlier from a vertex below (a backfill started there) comes along: its paths are rewritten as `move_subtree` rewrites them.
  - A vertex reached from a second parent is refused (`TreeParentExists`), as is a cycle (`TreeLoop`); the walk from that root stops there. Remove the extra edge, then call it again.
  - While it runs, vertices not yet attached are missing from tree reads. Run no `move_subtree` in that tree meanwhile.
- `g.reindex_out_edges(id)` per vertex indexes the declared out-edges of a vertex already in the tree.

```rust
use futures_util::{StreamExt, TryStreamExt, stream};
use grady_db::domain::{IndexKind, Indexes, Label, Labels, Parent, Properties, PropertyKey, Tree, TreeName, Trees, VertexId};
use grady_db::graph::Graph;
use grady_db::logic::GraphError;
use grady_db::memory::Memory;

/// Runs `reindex_vertex` on every id, 8 at a time, each retried on a conflict or throttling.
async fn reindex_all(g: &Graph, ids: Vec<VertexId>) -> Result<(), GraphError> {
    let reindexed = stream::iter(ids).map(|id| async move {
        let mut tries = 0;
        loop {
            match g.reindex_vertex(id.clone()).await {
                // In production, sleep with backoff before retrying Throttled.
                Err(GraphError::Conflict | GraphError::Throttled) if tries < 5 => tries += 1,
                result => return result,
            }
        }
    });
    reindexed.buffer_unordered(8).try_collect::<Vec<()>>().await.map(|_| ())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Written before anything was declared.
    let memory = Memory::new();
    let before = Graph::builder().storage(memory.storage()).build();
    before.add_vertex("site", "site", Properties::new()).await?;
    before.add_vertex("meter", "meter", [("serial", "A1".into())]).await?;
    before.add_edge("site", "has_meter", "meter", Properties::new()).await?;

    // Now declared: an index on "serial" and the tree "nodes" over has_* edges.
    let indexes = Indexes::from([(PropertyKey::parse("serial")?, IndexKind::Equality)]);
    let tree = Tree { edges: Labels::prefix(Label::parse("has_")?), parent: Parent::Source, partition_depth: 0, edge_labels: Labels::none() };
    let trees = Trees::parse([(TreeName::parse("nodes")?, tree)])?;
    let g = Graph::builder().storage(memory.storage()).indexes(indexes).trees(trees).build();
    assert_eq!(g.v_has("serial", "A1").count().await?, 0);
    assert_eq!(g.v(["site"]).descendants("nodes", None).count().await?, 0);

    let ids = ["site", "meter"].map(VertexId::parse).into_iter().collect::<Result<_, _>>()?;
    reindex_all(&g, ids).await?;
    assert_eq!(g.reindex_tree("nodes", "site").await?, 1);

    assert_eq!(g.v_has("serial", "A1").count().await?, 1);
    assert_eq!(g.v(["site"]).descendants("nodes", None).count().await?, 1);
    Ok(())
}
```

## Errors

All operations return `Result<_, GraphError>`. Two variants are retryable. From a single write, nothing was written when either is returned; from `delete_vertex_cascade` and `reindex_vertex`, the steps before it stay done, and calling again finishes:

- `GraphError::Conflict`: another writer changed an item this write depends on (a vertex's revision or creation stamp, a tree position or a child's label, or a DynamoDB transaction conflict). Call the operation again; it reads again.
- `GraphError::Throttled`: DynamoDB refused the request for capacity, after the SDK's own retries. Wait, then call again with backoff.

`GraphError::WriteIncomplete` comes only from a handle built with `Writes::Split`: a vertex write split over several transactions stopped part way. Some of the vertex's index items are missing (a lookup may miss it, but never finds it by a value it does not hold), and an update may not have changed every property. Run `reindex_vertex` on it, then repeat the write: it writes only what still differs.

`GraphError::MoveIncomplete` is from `move_subtree`: the top moved, some vertices below did not yet. Call `move_subtree` again with the same arguments.

`GraphError::ReindexIncomplete` is neither: the write is done, but some declared out-edges of the vertex it names keep stale index keys. Run `reindex_out_edges` on that vertex (it reads again, and is itself retryable); repeating the write is refused.

Every other variant is final for the same input: an argument that does not parse (`Invalid`), a refusal by the graph rules (`VertexMissing`, `EdgeExists`, `VertexHasEdges`, `VertexInTree`, `TreeHasChildren`, `TransactionTooLarge`, ...), invalid stored data (`CorruptVertex`, `CorruptEdge`, `CorruptKey`), or `Storage` for any other DynamoDB error.

```rust
use std::cell::Cell;

use grady_db::logic::GraphError;

/// Runs `attempt` again on a retryable error, at most `tries` times in all.
async fn retrying<T, F, Fut>(tries: usize, mut attempt: F) -> Result<T, GraphError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, GraphError>>,
{
    let mut left = tries;
    loop {
        match attempt().await {
            // Sleep with backoff here before retrying Throttled.
            Err(GraphError::Conflict | GraphError::Throttled) if left > 1 => left -= 1,
            result => return result,
        }
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let calls = Cell::new(0);
    let result = retrying(3, || {
        calls.set(calls.get() + 1);
        let first = calls.get() == 1;
        async move { if first { Err(GraphError::Conflict) } else { Ok("written") } }
    })
    .await;
    assert_eq!((result, calls.get()), (Ok("written"), 2));
}
```

## Cost model

Each operation is a fixed number of DynamoDB requests; nothing scans. Queries read eventually consistently; a strongly consistent read, which a write's read is, costs twice the read units.

| Operation | Requests |
|---|---|
| `add_vertex` | 1 write (a transaction if the vertex has index items) |
| `update_vertex` | 1 strongly consistent read + 1 write (a transaction if index items change; none if no value changes) |
| `delete_vertex` | 1 strongly consistent read + 1 write (a transaction if the vertex has index items) |
| `add_edge`, `remove_edge` | 1 transaction, plus 1 strongly consistent batch read when the edge is in a declared tree or (`add_edge`) of a label a tree's `edge_labels` declares; an attach adds 1 UpdateItem per tree (the parent's count); an attach or detach adds one strongly consistent edge query per declared edge label prefix when the child has edges (a detach: other than the one removed) |
| `update_edge` | 1 transaction, no read |
| `reindex_vertex` | 1 strongly consistent read, then one transaction per 99 index items put or deleted. It deletes every key a property's value could have that the declaration does not ask for, present or not, and each is billed: per property 2 for a string, 4 for a number (2 of them the earlier encoding's), 1 for a bool, less those it puts; a sharded key as many again, and each count named with `.was` as many again. Backfilling one key on a vertex of 50 numeric properties is about 200 writes. |
| `reindex_tree` | per vertex walked, 1 strongly consistent read, 1 strong edge query per tree-edge label prefix and 1 batch read of its children; per vertex attached, its parent's count (UpdateItem) and 1 transaction, plus its declared out-edges' query and re-index, as an attach |
| `move_subtree` | 1 strongly consistent batch read and the new parent's count (UpdateItem), 1 strong edge query (the old edge) and 1 transaction for the top; then per vertex below that has children, 1 strong read, 1 strong edge query per tree-edge label prefix and 1 batch read of its children; per child, 1 transaction. Each vertex with declared out-edges adds their query and re-index, as an attach |
| `v_has`, `v_has_where` (a start) | 1 query (all pages) per shard of the key and of each count named with `.was`, in parallel; none for an empty range |
| `delete_vertex_cascade` | 2 strongly consistent edge queries (out and in), then one `remove_edge` per edge, one after another, then `delete_vertex` |
| `logic::edges` | 1 query (all pages) |

Traversals:

- A hop (`out`, `in_e`, ...) costs one query per distinct vertex and direction, and per label for `Labels::any_of`, however many traversers sit on that vertex. `Labels::all().only(labels)` is one query per vertex and direction for any number of labels.
- A hop by key (`in_e_from`, `out_to`, ...) makes no query: n distinct vertices, L labels and m other ends are n·L·m edge keys (per direction), read in batches of up to 100, whatever the vertices' degrees. Each edge key is read at most once per run.
- `has_id` reads nothing.
- Vertex filters, `order` and the terminals that need properties read vertices in batches of up to 100. Each vertex is read at most once per traversal run.
- Edges arrive with their properties: edge filters and `*_v` steps cost nothing.
- Index starts are one query per shard and read no vertex. `v` reads its ids; `v_unchecked` reads nothing.
- `ancestors` costs the vertex read only.
- `descendants`: see [The path index](#the-path-index); the vertices come with the query.
- `children`: one query per distinct start, with the vertices.
- `subtree_out_e`: as `descendants`, with the edges' properties: from a vertex at the partition depth the start's read and one query.
- At most 16 requests of one traversal are in flight at once, however its steps fan out; two traversals run at once each have their own 16.

Write amplification:

- An edge is two items (one per end) plus an update of each vertex's degree: a transaction of 4 operations.
- Each declared index kind adds one item per vertex and indexed key, written in the vertex's transaction. An update rewrites the index items of changed properties (a delete and a put each).
- A tree edge adds the child's membership item, put or deleted in the edge's transaction, and its entry in each of the three GSIs; a property write of an attached vertex rewrites each of its membership items and their GSI entries; an out-edge of a declared edge label adds one GSI write, and an attach or detach one update per such out-edge of the child.

## Limits and known gaps

- **Key lengths.** DynamoDB caps the partition key at 2,048 bytes and the sort key at 1,024. An edge sort key holds the label and the other vertex's id, so ids near 1,000 bytes fail. The library does not check lengths; an over-long key fails as `GraphError::Storage`. Each `%` or `#` in an id takes 3 bytes.
- **Item size per tree.** A membership item copies the vertex's properties, so a vertex near DynamoDB's 400 KB item limit cannot be attached (the membership put fails as `GraphError::Storage`).
- **Tree depth.** A tree is limited by its 1,024-byte path (`PathTooLong`): a level takes 2 to 5 bytes (the ordinal among its parent's children, led by its digit count) up to about 1.68 million attaches under one parent (every attach counts, a failed one or a child detached since included), so 512 levels at best and 204 at worst; levels attached with ULIDs took 27 bytes and leave less room below them.
- **Transaction size.** By default (`Writes::Atomic`) a vertex holds at most 99 index items, so it can be deleted in one transaction: an add, update or delete needing more is refused (`TransactionTooLarge`), but an update that shrinks a vertex past the limit passes. With `Writes::Split` there is no such limit: see [Split writes](#split-writes). An update is also refused before its read when its changed keys could need more than 100 operations (2 per declared index kind each), even if the values turn out unchanged. `delete_vertex` refuses a vertex with edges; `delete_vertex_cascade` removes them first, in one transaction each.
- **One update expression per write.** All changes of an `update_edge`, and of an `update_vertex` by default, go into one expression, which DynamoDB caps at 4 KB: more than about 270 changed properties in one call fail (about 580 if all are removed; property names are placeholders, so their length does not count). `Writes::Split` changes a vertex's properties 100 at a time.
- **Subtree moves are not atomic.** `move_subtree` writes one vertex at a time, so tree reads see part of the subtree at its old place until it is done. A stop leaves `MoveIncomplete`, which another call finishes. Run one move per tree at a time: overlapping moves can build a cycle. If a vertex attached under the subtree during the move would get a path over 1,024 bytes, the walk stops there with `PathTooLong`: move the subtree somewhere shallower. A tree-edge label that another tree or an `edge_labels` also uses cannot be moved (`MoveShared`, a shortcut).
- **Hot partitions.** All descendants of one partition head and all children of one parent are each one partition; a big subtree or hub can throttle. A value index is one partition per value (equality) or per key and type (range) unless it is sharded (see [Value indexes](#value-indexes)).
- **Not suited to write-heavy systems.** By design the three GSIs copy every attribute of a membership item, so a property write to a vertex in one tree is written five times (the vertex, its membership item, three index entries) and stored as often; each further tree adds four. grady suits graphs that are read far more than written. Keep large or often-changed data on vertices outside the trees: they are in no GSI.
- **Declare before writing.** Indexes and trees cover only what was written while they were declared. `Graph::reindex_vertex` backfills the value indexes and `Graph::reindex_out_edges` the edge index, one vertex per call, and `Graph::reindex_tree` a tree, one root per call ([Backfill](#backfill-after-a-declaration-change)). Pass the same declarations everywhere.
- **Numbers.** Integers and floats compare as one number type, but `group_count_by` counts `1` and `1.0` apart (they are different stored values). Index items written before 2026-12-08 kept them apart: run `reindex_vertex` on such vertices. A `Float` is stored as its 8 bytes (`B`) so every f64 round-trips exactly, so DynamoDB features that need a number cannot use it: a vector index, a numeric GSI sort key, a numeric condition or filter. Store such values as `Int` (a scaled integer where the scale does not matter, as for cosine distance).
- **Eventual consistency.** Queries (traversals and `get_vertex`) read eventually consistently: one may miss a write made a moment ago. Tree reads through the path index cannot be made strongly consistent at all. The read a write is computed from (`update_vertex`, `delete_vertex`, and `add_edge`/`remove_edge` of a tree edge) is strongly consistent, at twice the read units; its conditions catch a change since that read as `Conflict`.
- **Edge index past 95 edges.** An attach or detach re-indexes up to 95 declared out-edges in its own transaction (fewer in a second tree); the rest follow in transactions of 99 afterwards, and until then keep their old index keys. A follow-up that cannot finish (throttling, a crash between the transactions) returns `ReindexIncomplete` or nothing at all; `Graph::reindex_out_edges(vertex)` repairs it.
- **Edge index race.** The attach or detach is guarded by the child's `dgr` as read: a declared edge added and another removed between that read and the write can leave one edge unindexed until the vertex is next re-indexed (`// shortcut:` in `logic.rs`).
- **Value limits.** Maps nested over 32 levels and empty map keys are refused by DynamoDB as a storage error, not checked earlier. A traversal `path` of about 100k elements may overflow the stack when dropped.
- **The traversal language cannot express** a full scan (`V()`), edge starts (`E()`), nested repeats, `until` with a sub-traversal, ordering by several keys or by id or label, aggregation over values (sum, mean, max), a server-side top n, `choose`, `coalesce`, `select`/`as` or side effects. There is no index on edge properties.
