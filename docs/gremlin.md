# Gremlin in grady_db

grady_db follows Gremlin's step names and meaning where it has an equivalent. This page maps the Gremlin you use most to grady_db and says what each does. Every example runs (it is a doctest). The full reference is [traversal.md](traversal.md).

Three differences to keep in mind:

- **No scans.** `g.V()` without ids does not exist. Start from ids (`g.v`) or from a declared index (`g.v_has`, `g.v_has_where`).
- **Terminals are async.** End with `.await?` on a terminal such as `.ids()`, `.count()` or `.values(key)`; there is no `toList()`/`next()`.
- **Rust names.** `in` and `where` are keywords, hence `in_` and `where_`. Sub-traversals are the free functions of `graph::anon`, as Gremlin's `__` imported statically: with `use grady_db::graph::anon::*`, `where(out('knows'))` is `where_(out("knows"))` and `union(out('a'), in('b'))` is `union([out("a"), in_("b")])`; `identity()` is the traverser itself.

## Reading

| Gremlin | grady_db | What it does |
|---|---|---|
| `g.V('alice')` | `g.v(["alice"])` | Starts at vertices by id; missing ids are dropped |
| `g.V().has('name', 'Carol')` | `g.v_has("name", "Carol")` | Starts at every vertex with that value; `name` must be declared for equality |
| `g.V().has('age', gt(35))` | `g.v_has_where("age", gt(35))` | Starts at every vertex whose value matches; `age` must be declared for ranges |
| `out('knows')`, `in('knows')`, `both('knows')` | `out("knows")`, `in_("knows")`, `both("knows")` | Hops to neighbours over edges of that label; `None` means every label |
| `outE('knows')`, `inE`, `bothE` | `out_e("knows")`, `in_e`, `both_e` | Hops to the edges themselves (with their properties) |
| `inV()`, `outV()`, `otherV()`, `bothV()` | `in_v()`, `out_v()`, `other_v()`, `both_v()` | From edges back to vertices |
| `hasLabel('person')` | `has_label("person")` | Keeps elements with that label |
| `has('age', 42)` | `has("age", 42)` | Keeps elements whose property equals the value |
| `has('age', gt(30))` | `has("age", gt(30))` | Keeps elements whose property matches a predicate: `eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `between` |
| `has('age')`, `hasNot('age')` | `has_key("age")`, `has_not("age")` | Keeps elements with, or without, the property |
| `hasId('bob')` | `has_id(["bob"])` | Keeps vertices by id, without reading them |
| `where(out('knows'))` | `where_(\|b\| b.out("knows"))` | Keeps traversers for which the sub-traversal finds something |
| `not(out('knows'))` | `not(\|b\| b.out("knows"))` | Keeps traversers for which it finds nothing |
| `union(out('a'), in('b'))` | `union(\|u\| u.branch(\|b\| b.out("a")).branch(\|b\| b.in_("b")))` | All results of every branch |
| `repeat(out()).times(2)` | `repeat(\|b\| b.out(None)).times(2)` | Applies the body twice; `times` is mandatory, so every repeat is bounded |
| `repeat(out()).emit().times(3)` | `repeat(\|b\| b.out(None)).emit().times(3)` | Also keeps what each round reaches |
| `repeat(in()).until(hasLabel('company'))` | `repeat(\|b\| b.in_(None)).until(\|c\| c.has_label("company")).times(20)` | Stops each traverser once it matches (still bounded by `times`) |
| `simplePath()` | `simple_path()` | Drops traversers whose path visits a vertex twice |
| `dedup()`, `limit(3)` | `dedup()`, `limit(3)` | Removes repeats; keeps the first n |
| `order().by('name', asc)` | `order("name", Order::Asc)` | Sorts by one property; results are otherwise unordered |

## Results (terminals)

| Gremlin | grady_db | Returns |
|---|---|---|
| `id()` | `.ids()` | `Vec<VertexId>` |
| `elementMap()` | `.vertices()` / `.edges()` | whole vertices, or edges with their properties |
| `values('name')` | `.values("name")` | `Vec<Value>` of one property (elements without it are skipped) |
| `valueMap('name', 'age')` | `.value_rows(["name", "age"])` | one row per element, `None` where the property is missing |
| `count()` | `.count()` | `usize` |
| `path()` | `.paths()` | each traverser's path |
| `groupCount()` | `.group_count()` | count per element |
| `groupCount().by(label)` | `.group_count_by_label()` | count per label |
| `groupCount().by('city')` | `.group_count_by("city")` | count per value |

## Writing

| Gremlin | grady_db | What it does |
|---|---|---|
| `g.addV('person').property(id, 'alice').property('name', 'Alice')` | `g.add_vertex("alice", "person", [("name", "Alice".into())])` | Adds a vertex; the id is yours and must be new |
| `g.addE('knows').from(V('alice')).to(V('bob')).property('since', 2019)` | `g.add_edge("alice", "knows", "bob", [("since", 2019.into())])` | Adds an edge; one per source, label and target |
| `g.V('alice').property('age', 43)` | `g.update_vertex("alice", [("age", Some(43.into()))])` | Sets (`Some`) or removes (`None`) properties |
| `g.V('alice').outE('knows').where(inV().hasId('bob')).property('since', 2020)` | `g.update_edge("alice", "knows", "bob", [("since", Some(2020.into()))])` | Changes edge properties |
| `g.V('alice').outE('knows').where(inV().hasId('bob')).drop()` | `g.remove_edge("alice", "knows", "bob")` | Removes one edge |
| `g.V('bob').drop()` | `g.delete_vertex_cascade("bob")` | Removes a vertex and its edges; `delete_vertex` refuses one that has edges |

## Not available, and what to do instead

| Gremlin | Instead |
|---|---|
| `g.V()`, `g.E()` (scans) | Declare an index and start with `v_has`; keep ids you need to list |
| `sum()`, `mean()`, `max()`, `min()` | Fetch with `.values(key)` and compute in Rust |
| `order().by(a).by(b)` | Order by one key here, the rest in Rust |
| `choose`, `coalesce`, `optional` | Run two traversals and pick in Rust |
| `as()`/`select()`, `project()` | `.paths()` or `.value_rows(keys)` |
| `sideEffect`, `aggregate`, `store` | Not supported |
| `repeat` without `times`, nested `repeat` | Give a bound; nest by running a second traversal |
| `has` on an edge property as a start | No edge index: start from a vertex |
| Query text (`"g.V()..."` strings) | Build traversals in Rust |

## All of it, run

```rust
use grady_db::domain::{IndexKind, Indexes, Order, PropertyKey, Value};
use grady_db::graph::anon::*;
use grady_db::graph::{Graph, gt};
use grady_db::memory::Memory;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let key = |k: &str| PropertyKey::parse(k);
    let indexes = Indexes::from([(key("name")?, IndexKind::Equality), (key("age")?, IndexKind::Range)]);
    let g = Graph::builder().storage(Memory::new().storage()).indexes(indexes).build();
    for (id, name, age, city) in [("alice", "Alice", 42, "Ghent"), ("bob", "Bob", 30, "Ghent"), ("carol", "Carol", 42, "Paris")] {
        let properties = [("name", name.into()), ("age", age.into()), ("city", city.into())];
        g.add_vertex(id, "person", properties).await?;
    }
    g.add_vertex("dave", "robot", [("name", "Dave".into())]).await?;
    for (source, target, since) in [("alice", "bob", 2019), ("alice", "carol", 2021), ("bob", "carol", 2020)] {
        g.add_edge(source, "knows", target, [("since", since.into())]).await?;
    }
    let sorted = |mut ids: Vec<grady_db::domain::VertexId>| {
        ids.sort();
        ids.iter().map(|id| id.as_str().to_owned()).collect::<Vec<_>>()
    };
    let people = || g.v(["alice", "bob", "carol"]);

    // g.V('alice').out('knows').order().by('age', asc).values('name')
    let names = g.v(["alice"]).out("knows").order("age", Order::Asc).values("name").await?;
    assert_eq!(names, ["Bob", "Carol"].map(Value::from));
    // g.V().has('name', 'Carol').in('knows').id()
    assert_eq!(sorted(g.v_has("name", "Carol").in_("knows").ids().await?), ["alice", "bob"]);
    // g.V().has('age', gt(35)).count()
    assert_eq!(g.v_has_where("age", gt(35)).count().await?, 2);
    // g.V('alice').outE('knows').has('since', gt(2020)).inV().id()
    assert_eq!(sorted(g.v(["alice"]).out_e("knows").has("since", gt(2020)).in_v().ids().await?), ["carol"]);
    // g.V('alice', 'dave').hasLabel('robot').count()
    assert_eq!(g.v(["alice", "dave"]).has_label("robot").count().await?, 1);
    // g.V(...).where(out('knows')) and not(out('knows'))
    assert_eq!(sorted(people().where_(out("knows")).ids().await?), ["alice", "bob"]);
    assert_eq!(sorted(people().not(out("knows")).ids().await?), ["carol"]);
    // g.V('alice').union(out('knows'), in('knows')).count()
    let both_ways = g.v(["alice"]).union([out("knows"), in_("knows")]);
    assert_eq!(both_ways.count().await?, 2);
    // g.V('alice').repeat(out('knows')).times(2): alice, bob, carol
    assert_eq!(sorted(g.v(["alice"]).repeat(out("knows")).times(2).ids().await?), ["carol"]);
    // ... .emit(): bob and carol after one round, carol again after two
    let reach = g.v(["alice"]).repeat(out("knows")).emit().times(2);
    assert_eq!(reach.dedup().count().await?, 2);
    // g.V('alice').out('knows').out('knows').path()
    let paths = g.v(["alice"]).out("knows").out("knows").paths().await?;
    assert_eq!((paths.len(), paths[0].len()), (1, 3));
    // g.V('bob').valueMap('name', 'age')
    let rows = g.v(["bob"]).value_rows(["name", "age"]).await?;
    assert_eq!(rows, [[Some(Value::from("Bob")), Some(Value::from(30))]]);
    // g.V(...).groupCount().by('city')
    let cities = people().group_count_by("city").await?;
    assert_eq!((cities[&Value::from("Ghent")], cities[&Value::from("Paris")]), (2, 1));

    // both, bothE, inE, outV, otherV, bothV
    assert_eq!(sorted(g.v(["bob"]).both("knows").ids().await?), ["alice", "carol"]);
    assert_eq!(g.v(["carol"]).in_e("knows").count().await?, 2);
    assert_eq!(g.v(["bob"]).both_e("knows").count().await?, 2);
    assert_eq!(sorted(g.v(["carol"]).in_e("knows").out_v().ids().await?), ["alice", "bob"]);
    assert_eq!(sorted(g.v(["bob"]).both_e("knows").other_v().ids().await?), ["alice", "carol"]);
    let ends = g.v(["alice"]).out_e("knows").has("since", 2019).both_v();
    assert_eq!(sorted(ends.ids().await?), ["alice", "bob"]);
    // has with a value, has(key), hasNot, hasId, limit
    assert_eq!(sorted(people().has("age", 42).ids().await?), ["alice", "carol"]);
    assert_eq!(sorted(g.v(["alice", "dave"]).has_key("age").ids().await?), ["alice"]);
    assert_eq!(sorted(g.v(["alice", "dave"]).has_not("age").ids().await?), ["dave"]);
    assert_eq!(sorted(people().has_id(["bob"]).ids().await?), ["bob"]);
    assert_eq!(people().limit(2).count().await?, 2);
    // repeat(out('knows')).until(has('city', 'Paris')): carol, reached two ways
    let paris = g.v(["alice"]).repeat(out("knows")).until(|c| c.has("city", "Paris")).times(5);
    assert_eq!(sorted(paris.dedup().ids().await?), ["carol"]);
    // both('knows').both('knows').simplePath(): alice-bob-carol and alice-carol-bob
    assert_eq!(g.v(["alice"]).both("knows").both("knows").simple_path().count().await?, 2);
    // elementMap(): whole vertices and edges
    assert_eq!(g.v(["dave"]).vertices().await?[0].label.as_str(), "robot");
    let edges = g.v(["alice"]).out_e("knows").has("since", 2019).edges().await?;
    assert_eq!(edges[0].edge.target.as_str(), "bob");
    // values skips elements without the key; groupCount() and groupCount().by(label)
    assert_eq!(g.v(["alice", "dave"]).values("age").await?, [Value::from(42)]);
    let reached = people().out("knows").group_count().await?;
    assert_eq!((reached.len(), reached.values().max()), (2, Some(&2)));
    assert_eq!(g.v(["alice", "dave"]).group_count_by_label().await?.len(), 2);

    // Writes: g.V('alice').outE('knows').where(inV().hasId('carol')).property('since', 2022)
    g.update_edge("alice", "knows", "carol", [("since", Some(2022.into()))]).await?;
    assert_eq!(g.v(["alice"]).out_e("knows").has("since", 2022).count().await?, 1);
    // g.V('alice').property('age', 43), then drop an edge and a vertex.
    g.update_vertex("alice", [("age", Some(43.into()))]).await?;
    assert_eq!(g.v(["alice"]).values("age").await?, [Value::from(43)]);
    g.remove_edge("alice", "knows", "bob").await?;
    g.delete_vertex_cascade("bob").await?;
    assert_eq!(sorted(g.v_has("name", "Carol").in_("knows").ids().await?), ["alice"]);
    Ok(())
}
```
