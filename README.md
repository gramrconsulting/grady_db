# graph_ddb

`graph_ddb` is a Rust library that stores a property graph (vertices and edges with labels and properties) in a single DynamoDB table and queries it with a Gremlin-like traversal builder. It is good at neighbourhood questions from known vertices, lookups by declared indexed properties, and tree questions (ancestors, subtree) over declared hierarchies, each at a predictable number of DynamoDB requests. It is not a general graph database: there is no query text language, no full scan, no aggregation over values and no backfill of indexes, and multi-item writes are capped by DynamoDB's 100-operation transactions. It is experimental and not yet used in production.

## Getting started

### Dependencies

The crate is not published on crates.io; depend on it by path or git.

```toml
[dependencies]
graph_ddb = { path = "../graph_ddb" }
aws-config = "1"
aws-sdk-dynamodb = "1"
tokio = { version = "1", features = ["macros", "rt"] }
```

### The table

The library does not create tables. Create one with a string partition key `pk` and a string sort key `sk`, and no secondary index:

```sh
aws dynamodb create-table --table-name graph \
  --attribute-definitions AttributeName=pk,AttributeType=S AttributeName=sk,AttributeType=S \
  --key-schema AttributeName=pk,KeyType=HASH AttributeName=sk,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST
```

### Storage is passed in

The graph operations in `logic` and the traversals in `traversal` never call DynamoDB themselves: each takes the storage operations it needs as async closures. This keeps the graph rules pure and testable with a few lines of in-memory storage; in production the closures simply call the adapter functions in `graph_ddb::dynamodb`, and you can wrap them with your own metrics or table choice.

### A first graph

```rust,no_run
use aws_sdk_dynamodb::Client;
use graph_ddb::domain::{Edge, Indexes, Label, Properties, PropertyKey, Trees, Value, Vertex, VertexId};
use graph_ddb::traversal::Traversal;
use graph_ddb::{dynamodb, logic, traversal};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = aws_config::load_defaults(aws_config::BehaviorVersion::latest()).await;
    let client = &Client::new(&config);
    let table = "graph";
    let (indexes, trees) = (Indexes::new(), Trees::new());

    let name = PropertyKey::parse("name")?;
    for (id, text) in [("alice", "Alice"), ("bob", "Bob")] {
        let vertex = Vertex {
            id: VertexId::parse(id)?,
            label: Label::parse("person")?,
            properties: Properties::from([(name.clone(), Value::Str(text.into()))]),
        };
        logic::add_vertex(&vertex, &indexes, |write| {
            dynamodb::put_vertex(client, table, write)
        })
        .await?;
    }

    let knows = Label::parse("knows")?;
    let edge = Edge {
        source: VertexId::parse("alice")?,
        label: knows.clone(),
        target: VertexId::parse("bob")?,
    };
    logic::add_edge(
        &edge,
        &Properties::new(),
        &trees,
        |keys| dynamodb::get_vertices(client, table, keys),
        |write| dynamodb::put_edge(client, table, write),
    )
    .await?;

    // Whom does Alice know? The names of the vertices one "knows" edge away.
    let friends = Traversal::v([VertexId::parse("alice")?]).out(knows);
    let names = traversal::values(
        &friends,
        &name,
        |prefix| dynamodb::query_edges(client, table, prefix),
        |keys| dynamodb::get_vertices(client, table, keys),
        |keys| dynamodb::get_edges(client, table, keys),
        |prefix| dynamodb::query_prefix(client, table, prefix),
        |range| dynamodb::query_range(client, table, range),
    )
    .await?;
    assert_eq!(names, [Value::Str("Bob".into())]);
    Ok(())
}
```

Every traversal terminal takes the same five closures, in this order: edge queries, batch vertex reads, batch edge reads, index prefix queries, range queries.

### Without DynamoDB

The same calls run against anything that honours the closure signatures. This toy store keeps items in memory. It skips the conditions, degrees and transactions the DynamoDB adapter enforces, so use it to learn the API, not to test write rules.

```rust
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::ready;

use graph_ddb::domain::{Edge, Indexes, Label, Properties, Trees, Vertex, VertexId};
use graph_ddb::keys::{EdgeItem, EdgeWrite, Key, KeyRange, Record, VertexWrite};
use graph_ddb::logic::{self, StoreError};
use graph_ddb::traversal::{self, Traversal};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let vertices = RefCell::new(BTreeMap::<Key, Record>::new());
    let edges = RefCell::new(Vec::<EdgeItem>::new());
    let put_vertex = |w: VertexWrite| {
        vertices.borrow_mut().insert(w.key, w.record);
        ready(Ok::<_, StoreError>(()))
    };
    let put_edge = |w: EdgeWrite| {
        for key in w.put {
            let properties = w.properties.clone();
            edges.borrow_mut().push(EdgeItem { key, properties });
        }
        ready(Ok::<_, StoreError>(()))
    };
    let get_vertices = |keys: Vec<Key>| {
        let found: Vec<(Key, Record)> = (keys.into_iter())
            .filter_map(|k| Some((k.clone(), vertices.borrow().get(&k)?.clone())))
            .collect();
        ready(Ok::<_, StoreError>(found))
    };
    let query_edges = |prefix: Key| {
        let found: Vec<EdgeItem> = (edges.borrow().iter())
            .filter(|e| e.key.pk == prefix.pk && e.key.sk.starts_with(&prefix.sk))
            .cloned()
            .collect();
        ready(Ok::<_, StoreError>(found))
    };
    let get_edges = |keys: Vec<Key>| {
        let found: Vec<EdgeItem> = (edges.borrow().iter())
            .filter(|e| keys.contains(&e.key))
            .cloned()
            .collect();
        ready(Ok::<_, StoreError>(found))
    };
    let no_index = |_: Key| ready(Ok::<Vec<Key>, StoreError>(Vec::new()));
    let no_range = |_: KeyRange| ready(Ok::<Vec<Key>, StoreError>(Vec::new()));

    let id = |s: &str| VertexId::parse(s).unwrap();
    let knows = Label::parse("knows")?;
    for name in ["alice", "bob", "carol"] {
        let vertex = Vertex {
            id: id(name),
            label: Label::parse("person")?,
            properties: Properties::new(),
        };
        logic::add_vertex(&vertex, &Indexes::new(), put_vertex).await?;
    }
    for (source, target) in [("alice", "bob"), ("bob", "carol")] {
        let edge = Edge { source: id(source), label: knows.clone(), target: id(target) };
        logic::add_edge(&edge, &Properties::new(), &Trees::new(), get_vertices, put_edge).await?;
    }

    // Friends of friends: two hops along "knows".
    let t = Traversal::v([id("alice")]).repeat(|b| b.out(knows.clone()), 2);
    let found = traversal::ids(&t, query_edges, get_vertices, get_edges, no_index, no_range).await?;
    assert_eq!(found, [id("carol")]);
    Ok(())
}
```

## Tour

### Vertices, properties and values

A vertex has an id, a label and properties. Ids, labels, property keys and tree names are built through `parse`, so holding one proves it is valid. An id is any non-empty text; labels, property keys and tree names are non-empty and may not contain `#`. A `Value` is a bool, a 64-bit integer, a finite float, a string, a list or a map; lists and maps nest.

```rust
use std::collections::BTreeMap;

use graph_ddb::domain::{Float, Label, ParseError, Properties, PropertyKey, Value, Vertex, VertexId};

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
assert_ne!(Value::Int(1), Value::Float(Float::parse(1.0)?)); // separate types
# Ok::<(), ParseError>(())
```

Integers and floats never compare with each other: `has(x, Value::Int(1))` does not match `1.0`.

### Edges and edge properties

An edge is identified by (source, label, target): there are no parallel edges and no edge id. Both vertices must exist. An edge carries its own properties, read together with the edge.

### Update and delete

```rust,no_run
use std::collections::BTreeMap;

use aws_sdk_dynamodb::Client;
use graph_ddb::domain::{Direction, Edge, Indexes, Label, Properties, PropertyKey, Trees, Value, VertexId};
use graph_ddb::dynamodb;
use graph_ddb::logic::{self, GraphError};

async fn example(client: &Client, table: &str) -> Result<(), GraphError> {
    let (alice, bob) = (VertexId::parse("alice").unwrap(), VertexId::parse("bob").unwrap());
    let knows = Label::parse("knows").unwrap();
    let since = PropertyKey::parse("since").unwrap();
    let (indexes, trees) = (Indexes::new(), Trees::new());
    let edge = Edge { source: alice.clone(), label: knows.clone(), target: bob.clone() };

    // An edge with a property; adding it again is GraphError::EdgeExists.
    let properties = Properties::from([(since.clone(), Value::Int(2019))]);
    logic::add_edge(
        &edge,
        &properties,
        &trees,
        |keys| dynamodb::get_vertices(client, table, keys),
        |write| dynamodb::put_edge(client, table, write),
    )
    .await?;

    // Edge properties change one by one, with no read: Some sets, None removes.
    let changes = BTreeMap::from([(since.clone(), Some(Value::Int(2020)))]);
    logic::update_edge(&edge, &changes, |write| dynamodb::update_edge(client, table, write)).await?;

    // Alice's outgoing "knows" edges, with their properties.
    let out = logic::edges(Direction::Out, &alice, Some(&knows), |prefix| {
        dynamodb::query_edges(client, table, prefix)
    })
    .await?;
    assert_eq!(out[0].properties[&since], Value::Int(2020));

    // Vertex properties: a read, then one conditional write. Label and id never change.
    let nick = PropertyKey::parse("nick").unwrap();
    let changes = BTreeMap::from([(nick, None)]);
    logic::update_vertex(
        &alice,
        &changes,
        &indexes,
        |key| dynamodb::get_vertex(client, table, key),
        |write| dynamodb::update_vertex(client, table, write),
    )
    .await?;

    // A vertex with edges cannot be deleted (VertexHasEdges): remove the edges first.
    logic::remove_edge(
        &edge,
        &trees,
        |keys| dynamodb::get_vertices(client, table, keys),
        |write| dynamodb::delete_edge(client, table, write),
    )
    .await?;
    logic::delete_vertex(
        &bob,
        &indexes,
        |key| dynamodb::get_vertex(client, table, key),
        |write| dynamodb::delete_vertex(client, table, write),
    )
    .await
}
```

- `update_vertex` and `delete_vertex` are optimistic: they read the vertex's revision and write only if it has not moved on. If another writer got there first, the result is `GraphError::Conflict` and nothing was written; call again (it reads again).
- Degree rule: each vertex counts its edges in the same transaction as the edge write, and `delete_vertex` requires that count to be 0. There is no cascade, because a cascade over more than 100 items cannot be atomic.
- Refusals for missing or existing things: `VertexMissing`, `EdgeMissing`, `VertexExists`, `EdgeExists`.

### Value indexes

Without an index, a traversal can only start from known ids. To find vertices by a property, declare the key in an `Indexes` map: `IndexKind::Equality` (exact value), `IndexKind::Range` (comparisons on integers, floats and strings) or `IndexKind::Both`. Pass the same declaration to every `add_vertex`, `update_vertex` and `delete_vertex`, and to the index starts.

```rust
use std::future::ready;

use graph_ddb::domain::{IndexKind, Indexes, Label, Predicate, Properties, PropertyKey, Value, Vertex, VertexId};
use graph_ddb::keys::VertexWrite;
use graph_ddb::logic::{self, GraphError, StoreError};
use graph_ddb::traversal::Traversal;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let (city, age) = (PropertyKey::parse("city")?, PropertyKey::parse("age")?);
    let indexes = Indexes::from([(city.clone(), IndexKind::Equality), (age.clone(), IndexKind::Range)]);

    // Writing the vertex also writes one index item per declared key, in one transaction.
    let alice = Vertex {
        id: VertexId::parse("alice")?,
        label: Label::parse("person")?,
        properties: Properties::from([
            (city.clone(), Value::Str("Ghent".into())),
            (age.clone(), Value::Int(31)),
        ]),
    };
    logic::add_vertex(&alice, &indexes, |write: VertexWrite| {
        assert_eq!(write.index.len(), 2);
        ready(Ok::<_, StoreError>(()))
    })
    .await?;

    // Starts from the indexes: one query each, no scan.
    let in_ghent = Traversal::v_has(&indexes, city.clone(), Value::Str("Ghent".into()))?;
    let adults = Traversal::v_has_where(&indexes, age.clone(), Predicate::Gte(Value::Int(18)))?;

    // A start the declaration cannot answer is refused when it is built.
    let by_age = Traversal::v_has(&indexes, age.clone(), Value::Int(31));
    assert!(matches!(by_age, Err(GraphError::NotIndexed(_))));
    let not_31 = Traversal::v_has_where(&indexes, age, Predicate::Neq(Value::Int(31)));
    assert!(matches!(not_31, Err(GraphError::NotRangeIndexable(_))));
    Ok(())
}
```

- No backfill: a vertex written before a key was declared, or by a writer with another declaration, is not in the index, and a lookup cannot tell.
- Lists and maps are never indexed (`v_has` refuses them with `NotIndexable`); bools have no range index.
- Text under a range-declared key may not contain NUL (`NulInRangeText`).

### Declared trees

When some edges form a hierarchy (site, building, meter, sensor), declare them as a tree. The library then keeps each vertex's ancestor list on the vertex and one closure item per (ancestor, descendant) pair, so "all ancestors" costs one vertex read and "all descendants, of any depth" one query.

```rust
use std::future::ready;

use graph_ddb::domain::{Edge, Label, Parent, Properties, PropertyKey, Tree, TreeName, Trees, VertexId};
use graph_ddb::keys::{EdgeWrite, Key, Record};
use graph_ddb::logic::{self, GraphError, StoreError};
use graph_ddb::traversal::{Labels, Traversal};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let nodes = TreeName::parse("nodes")?;
    let has = Labels::prefix(Label::parse("has_")?); // has_building, has_meter, ...
    let trees = Trees::from([(nodes.clone(), Tree { edges: has, parent: Parent::Source })]);

    // A tree edge from a vertex to itself is refused before any storage call.
    let site = VertexId::parse("site-1")?;
    let edge = Edge { source: site.clone(), label: Label::parse("has_meter")?, target: site.clone() };
    let refused = logic::add_edge(
        &edge,
        &Properties::new(),
        &trees,
        |_: Vec<Key>| ready(Ok::<Vec<(Key, Record)>, StoreError>(Vec::new())),
        |_: EdgeWrite| ready(Ok::<_, StoreError>(())),
    )
    .await;
    assert_eq!(refused, Err(GraphError::TreeLoop(nodes.clone(), site.clone())));

    let path = Traversal::v([site.clone()]).ancestors(nodes.clone());
    let sensors = Traversal::v([site.clone()]).descendants(nodes.clone(), Some(Label::parse("sensor")?));
    let owner = PropertyKey::parse("owner")?;
    let owned_by = Traversal::v([site]).nearest(nodes, |b| b.has_key(owner));
    Ok(())
}
```

- Pass the same `Trees` to every `add_edge` and `remove_edge`. An edge added without the declaration is not in the tree (no backfill).
- A vertex has at most one parent per tree (`TreeParentExists`), and there are no cycles.
- Only leaves attach and detach (`TreeHasChildren`): build a tree top-down and take it apart bottom-up. Moving a subtree is not supported.
- A vertex may be at most 96 levels below its root (`TransactionTooLarge`).

### Traversals

A traversal is a start, steps and a terminal. The builder is typed: traversers sit on vertices or on edges, and a step that makes no sense there does not compile. Results are a bag (a vertex reached twice comes back twice) and their order is unspecified, except after `order`.

```rust
use graph_ddb::domain::{Label, Order, ParseError, Predicate, PropertyKey, TreeName, Value, VertexId};
use graph_ddb::traversal::{Labels, Repeat, Traversal};

let l = |s: &str| Label::parse(s).unwrap();
let k = |s: &str| PropertyKey::parse(s).unwrap();
let site = VertexId::parse("site-1")?;
let start = || Traversal::v([site.clone()]);

// Hops: one label, every label (None), a set, a prefix, minus some labels.
let meters = start().out(l("has_meter"));
let neighbours = start().both(None);
let some = start().out(Labels::any_of([l("has_meter"), l("has_sensor")]));
let children = start().out(Labels::prefix(l("has_")).except([l("has_formula")]));
let grants = start().in_e(Labels::all().only([l("reads"), l("writes")])); // one query

// Hops to known other ends, read by key: no query, whatever the degree.
let user = VertexId::parse("user-1")?;
let granted = start().in_e_from([l("reads"), l("writes")], [user.clone()]);
let readers = start().in_from([l("reads")], [user.clone()]);

// Filters and predicates, on vertices and on edges.
let spare = VertexId::parse("sensor-9")?;
let hot = start()
    .out(l("has_sensor"))
    .has_label(l("sensor"))
    .has_where(k("temp"), Predicate::Gt(Value::Int(80)))
    .has_not(k("disabled"))
    .not(|b| b.has_id([spare.clone()])); // by id, no read
let recent = start()
    .out_e(l("has_sensor"))
    .has_where(k("since"), Predicate::Between(Value::Int(2020), Value::Int(2025)))
    .in_v();

// Sub-traversals.
let metered = start().out(None).where_(|b| b.out(l("has_sensor")));
let not_sensors = start().out(None).not(|b| b.has_label(l("sensor")));
let self_and_children = start().union(|u| u.branch(|b| b).branch(|b| b.out(None)));

// Bounded repeats.
let two_down = start().repeat(|b| b.out(None), 2);
let every_round = start().repeat_emit(|b| b.out(None), 3);
let reachable = start().repeat_with(|b| b.out(None), Repeat::emit_first(50).visit_once());
let company = start().repeat_with(|b| b.in_(None), Repeat::until(|c| c.has_label(l("company")), 20));

// Order, limit, dedup: the first three distinct children by name.
let first = start().out(None).dedup().order(k("name"), Order::Asc).limit(3);

// Declared trees.
let nodes = TreeName::parse("nodes")?;
let path = start().ancestors(nodes.clone());
let subtree = start().descendants(nodes, None);
# Ok::<(), ParseError>(())
```

| Group | Steps |
|---|---|
| Starts | `Traversal::v(ids)`, `v_unchecked(ids)`, `v_has(&indexes, key, value)`, `v_has_where(&indexes, key, predicate)` |
| Hops | `out`, `in_`, `both` (to vertices); `out_e`, `in_e`, `both_e` (to edges); `in_v`, `out_v`, `other_v`, `both_v` (edges to vertices) |
| Hops by key | `out_to`, `in_from`, `both_with` (to vertices); `out_e_to`, `in_e_from`, `both_e_with` (to edges): explicit labels, known other ends |
| Filters | `has_label`, `has`, `has_where`, `has_key`, `has_not`, `has_id`, `where_`, `not`, `simple_path`, `dedup`, `limit` |
| Combine | `union` |
| Repeat | `repeat`, `repeat_emit`, `repeat_with` with `Repeat::times`, `emit`, `emit_first`, `until`, and `.visit_once()` |
| Sort | `order(key, Order::Asc)` or `Order::Desc` (not inside repeats) |
| Trees | `ancestors(tree)`, `descendants(tree, label)`, `nearest(tree, sub)` |

| Terminal | Returns |
|---|---|
| `traversal::ids` | `Vec<VertexId>` (vertex traversals) |
| `traversal::vertices` | `Vec<Vertex>` (vertex traversals) |
| `traversal::edges` | `Vec<EdgeWithProperties>` (edge traversals) |
| `traversal::paths` | `Vec<Vec<Element>>` |
| `traversal::count` | `usize` |
| `traversal::values` | `Vec<Value>` of one key |
| `traversal::value_rows` | `Vec<Vec<Option<Value>>>` of several keys |
| `traversal::group_count` | `BTreeMap<Element, usize>` |
| `traversal::group_count_by_label` | `BTreeMap<Label, usize>` |
| `traversal::group_count_by` | `BTreeMap<Value, usize>` of one key |

The full semantics and the cost of each step are in [docs/traversal.md](docs/traversal.md).

## Error handling

All operations return `Result<_, GraphError>`. Two variants are retryable, and nothing was written when either is returned:

- `GraphError::Conflict`: another writer changed an item this write depends on (a vertex revision, a tree position, or a DynamoDB transaction conflict). Call the operation again; it reads again.
- `GraphError::Throttled`: DynamoDB refused the request for capacity, after the SDK's own retries. Wait, then call again with backoff.

Every other variant is final for the same input: a refusal by the graph rules (`VertexMissing`, `EdgeExists`, `VertexHasEdges`, `TreeHasChildren`, `TransactionTooLarge`, ...), invalid stored data (`CorruptVertex`, `CorruptEdge`, `CorruptKey`), or `Storage` for any other DynamoDB error.

```rust
use std::cell::Cell;

use graph_ddb::logic::GraphError;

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

Each operation is a fixed number of DynamoDB requests; nothing scans.

| Operation | Requests |
|---|---|
| `add_vertex` | 1 write (a transaction if the vertex has index items) |
| `update_vertex`, `delete_vertex` | 1 read + 1 transaction |
| `add_edge`, `remove_edge` | 1 transaction, plus 1 batch read when the edge is in a declared tree |
| `update_edge` | 1 transaction, no read |
| `logic::edges` | 1 query (all pages) |

Traversals:

- A hop (`out`, `in_e`, ...) costs one query per distinct vertex and direction, and per label for `Labels::any_of`, however many traversers sit on that vertex. `Labels::all().only(labels)` is one query per vertex and direction for any number of labels.
- A hop by key (`in_e_from`, `out_to`, ...) makes no query: n distinct vertices, L labels and m other ends are n·L·m edge keys (per direction), read in batches of up to 100, whatever the vertices' degrees. Each edge key is read at most once per run.
- `has_id` reads nothing.
- Vertex filters, `order` and the terminals that need properties read vertices in batches of up to 100. Each vertex is read at most once per traversal run.
- Edges arrive with their properties: edge filters and `*_v` steps cost nothing.
- Index starts are one query and read no vertex. `v` reads its ids; `v_unchecked` reads nothing.
- `ancestors` costs the vertex read only; `descendants` one query per distinct start, at any depth.
- At most 16 requests are in flight at once.

Write amplification:

- An edge is two items (one per end) plus an update of each vertex's degree: a transaction of 4 operations.
- Each declared index kind adds one item per vertex and indexed key, written in the vertex's transaction. An update rewrites the index items of changed properties (a delete and a put each).
- A tree edge adds one closure item per ancestor of the child. On the real hierarchy measured in the hierarchy import test, declaring the trees took about 1.5 times the transaction operations.

## Limits and known gaps

- **Key lengths.** DynamoDB caps the partition key at 2,048 bytes and the sort key at 1,024. An edge sort key holds the label and the other vertex's id, so ids near 1,000 bytes fail. The library does not check lengths; an over-long key fails as `GraphError::Storage`. Each `%` or `#` in an id takes 3 bytes.
- **Transactions.** A DynamoDB transaction holds at most 100 operations. This limits tree depth (96 levels below the root) and the size of one `update_vertex` with many indexed keys (`TransactionTooLarge`), and it rules out cascading deletes.
- **No subtree move.** Only leaves attach and detach in a declared tree.
- **Hot partitions.** All vertices sharing an indexed value, all vertices of one range-indexed key and type, and all descendants of one ancestor are each one partition. A popular value or a big hub can throttle: attaching 1,200 leaves under one hub throttled a new table.
- **No backfill.** Indexes and trees know only what was written while they were declared. Pass the same declarations everywhere.
- **Int vs float.** Integers and floats are separate types: predicates and indexes never match one against the other.
- **Eventual consistency.** All reads are eventually consistent. A traversal may miss a write made a moment ago; conditional writes catch stale reads as `Conflict`.
- **Re-added vertices** restart at revision 0, so a write based on a read made before a delete and re-add can still succeed.
- **The traversal language cannot express** a full scan (`V()`), edge starts (`E()`), nested repeats, `until` with a sub-traversal, ordering by several keys or by id or label, aggregation over values (sum, mean, max), a server-side top n, `choose`, `coalesce`, `select`/`as` or side effects. There is no index on edge properties.

## Development

```sh
cargo test                                   # unit tests and the examples in this README
emulator/start.sh                            # AWS Emulator in Docker on 127.0.0.1:9297
emulator/test.sh                             # every test, including the adapter tests against the emulator
emulator/test-aws.sh <profile> <region>      # the adapter tests against real DynamoDB
emulator/test.sh --test hierarchy            # the hierarchy import test (needs a local snapshot)
```

- [docs/testing.md](docs/testing.md): emulator setup, the shared test table, real DynamoDB runs and the hierarchy import test.
- [docs/design.md](docs/design.md): the design decisions and their reasons.
- [docs/storage-layout.md](docs/storage-layout.md): item kinds, key formats and what each write contains.
- [docs/traversal.md](docs/traversal.md): the traversal language reference.
