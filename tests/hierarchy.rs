//! One company of the GramrEMS hierarchy table, imported as a graph into the AWS Emulator.
//! Each test checks a traversal against the answer the current single-table design gives,
//! computed from the snapshot's items with that design's access pattern, or by brute force.
//! Export the snapshot first with emulator/export-hierarchy.sh, then run
//! emulator/test.sh --test hierarchy; RUST_TEST_NOCAPTURE=1 in front shows the cost table.

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{LazyLock, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_smithy_json::deserialize::{json_token_iter, token::expect_document};
use aws_smithy_types::Document;
use futures_util::{StreamExt, stream};
use graph_ddb::domain::Order;
use graph_ddb::domain::{
    Edge, IndexKind, Indexes, Label, Parent, Predicate, Properties, PropertyKey, Tree, TreeName,
    Trees, Value, Vertex, VertexId,
};
use graph_ddb::dynamodb::{
    get_vertices, put_edge, put_vertex, query_edges, query_prefix, query_range,
};
use graph_ddb::keys;
use graph_ddb::logic::{GraphError, add_edge, add_vertex};
use graph_ddb::traversal::{self, Element, Labels, OnEdge, OnVertex, Repeat, Traversal, Union};

mod common;
use common::{TABLE, emulator_client, ensure_table};

type Item = HashMap<String, AttributeValue>;

const SNAPSHOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/data/hierarchy/table.json");

/// The company under test, `HN2#<HIERARCHY_COMPANY>` (default 3, the one with the most formulas).
static COMPANY: LazyLock<String> = LazyLock::new(|| {
    let number = std::env::var("HIERARCHY_COMPANY").unwrap_or_else(|_| "3".into());
    format!("HN2#{number}")
});

/// One namespace per test-binary run: the import is shared by all tests and the table is kept
/// between runs, so every vertex id and property key carries it.
static NAMESPACE: LazyLock<String> = LazyLock::new(|| {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("hierarchy-{nanos}")
});

static ITEMS: LazyLock<Vec<Item>> = LazyLock::new(|| {
    let json = std::fs::read(SNAPSHOT).unwrap_or_else(|e| {
        panic!("cannot read {SNAPSHOT} ({e}): run emulator/export-hierarchy.sh <profile> <region>")
    });
    let document = expect_document(&mut json_token_iter(&json).peekable()).unwrap();
    let Document::Object(mut top) = document else {
        panic!("{SNAPSHOT} is not a JSON object")
    };
    let Some(Document::Array(items)) = top.remove("Items") else {
        panic!("{SNAPSHOT} has no Items list")
    };
    let item = |document: &Document| match document {
        Document::Object(item) => item
            .iter()
            .map(|(k, v)| (k.clone(), attribute(v)))
            .collect(),
        other => panic!("an item is not an object: {other:?}"),
    };
    items.iter().map(item).collect()
});

/// An attribute in DynamoDB JSON (`{"S": "x"}`, `{"M": {..}}`, ...) as the SDK's value.
fn attribute(document: &Document) -> AttributeValue {
    let Document::Object(object) = document else {
        panic!("not an attribute: {document:?}")
    };
    let (Some((kind, value)), 1) = (object.iter().next(), object.len()) else {
        panic!("not an attribute: {object:?}")
    };
    match (kind.as_str(), value) {
        ("S", Document::String(s)) => AttributeValue::S(s.clone()),
        ("N", Document::String(n)) => AttributeValue::N(n.clone()),
        ("BOOL", Document::Bool(b)) => AttributeValue::Bool(*b),
        ("NULL", _) => AttributeValue::Null(true),
        ("L", Document::Array(l)) => AttributeValue::L(l.iter().map(attribute).collect()),
        ("M", Document::Object(m)) => {
            AttributeValue::M(m.iter().map(|(k, v)| (k.clone(), attribute(v))).collect())
        }
        _ => panic!("unsupported attribute: {object:?}"),
    }
}

fn items() -> &'static [Item] {
    &ITEMS
}

fn text<'a>(item: &'a Item, attribute: &str) -> Option<&'a str> {
    item.get(attribute)?.as_s().ok().map(String::as_str)
}

/// The part of a source sort key after its verb: `has_site#HN3#1` -> `HN3#1`.
fn target(sk: &str) -> &str {
    sk.split_once('#').map_or("", |(_, rest)| rest)
}

/// A source id as a vertex id in this run's namespace. The library refuses '#' in ids, so it
/// becomes %23 (and % becomes %25, which keeps the mapping injective).
fn vid(source: &str) -> VertexId {
    let escaped = source.replace('%', "%25").replace('#', "%23");
    VertexId::parse(&format!("{}-{escaped}", *NAMESPACE)).unwrap()
}

fn key(k: &str) -> PropertyKey {
    PropertyKey::parse(&format!("{}-{k}", *NAMESPACE)).unwrap()
}

fn label(l: &str) -> Label {
    Label::parse(l).unwrap()
}

fn tree_name(name: &str) -> TreeName {
    TreeName::parse(name).unwrap()
}

/// The node tree: the hierarchy's `has_<type>` edges, sensors included; formulas hang off a
/// node but are no part of the hierarchy, so `has_formula` is left out.
fn nodes() -> TreeName {
    tree_name("nodes")
}

/// The sub-meter forest: `sub_meter_of` runs from the sub-meter to its main meter.
fn meters() -> TreeName {
    tree_name("meters")
}

fn trees() -> Trees {
    let has = Labels::prefix(label("has_")).except([label("has_formula")]);
    Trees::from([
        (
            nodes(),
            Tree {
                edges: has,
                parent: Parent::Source,
            },
        ),
        (
            meters(),
            Tree {
                edges: Labels::from(label("sub_meter_of")),
                parent: Parent::Target,
            },
        ),
    ])
}

/// `name` for lookups by equality, `level` for level ranges.
fn indexes() -> Indexes {
    Indexes::from([
        (key("name"), IndexKind::Equality),
        (key("level"), IndexKind::Range),
    ])
}

/// The level in a node id: `HN3#1` -> 3.
fn level(node: &str) -> i64 {
    node[2..node.find('#').unwrap()].parse().unwrap()
}

// ---- The import: source items to vertices and edges ----

/// What the company becomes: its vertices and edges, and the snapshot items left out, by kind.
struct Graph {
    vertices: Vec<Vertex>,
    edges: Vec<(Edge, Properties)>,
    /// Source items imported.
    sources: usize,
    skipped: BTreeMap<String, usize>,
}

/// A scalar attribute as a value. The library has no float, so a non-integer number is kept as
/// its text.
fn scalar(value: &AttributeValue) -> Option<Value> {
    match value {
        AttributeValue::S(s) => Some(Value::Str(s.clone())),
        AttributeValue::N(n) => Some(n.parse().map_or_else(|_| Value::Str(n.clone()), Value::Int)),
        AttributeValue::Bool(b) => Some(Value::Bool(*b)),
        _ => None,
    }
}

/// The item's scalar attributes, the `metadata` map flattened as `metadata.<key>`; storage keys
/// and `type` are layout, not data. Other lists and maps are left out.
fn properties(item: &Item, leave_out: &[&str]) -> Properties {
    let layout = ["pk", "sk", "gsi1pk", "gsi1sk", "type"];
    let mut found = Properties::new();
    for (k, v) in item {
        if layout.contains(&k.as_str()) || leave_out.contains(&k.as_str()) {
            continue;
        }
        if let (AttributeValue::M(metadata), "metadata") = (v, k.as_str()) {
            for (mk, mv) in metadata {
                if let Some(value) = scalar(mv) {
                    found.insert(key(&format!("metadata.{mk}")), value);
                }
            }
        } else if let Some(value) = scalar(v) {
            found.insert(key(k), value);
        }
    }
    found
}

fn edge(source: &str, verb: &str, target: &str) -> Edge {
    Edge {
        source: vid(source),
        label: label(verb),
        target: vid(target),
    }
}

/// A node row as a vertex labelled with its `label`, its id's level added.
fn node_vertex(node: &str, item: &Item) -> Vertex {
    let mut props = properties(item, &["label"]);
    props.insert(key("level"), Value::Int(level(node)));
    Vertex {
        id: vid(node),
        label: label(text(item, "label").unwrap_or("node")),
        properties: props,
    }
}

/// A tree edge row's `name`, if any, as the edge's properties.
fn named(item: &Item) -> Properties {
    let name = item.get("name").and_then(scalar);
    name.map(|n| (key("name"), n)).into_iter().collect()
}

const ACCESS: [&str; 4] = ["administrates", "reads", "writes", "blocked"];

/// Maps the company and its ancestor chain: walks the source's own edge rows up and down from the
/// company node, so it shares no logic with the path-based answers the tests compare against.
fn mapped(items: &[Item], company: &str) -> Graph {
    let mut partitions: HashMap<&str, Vec<&Item>> = HashMap::new();
    for item in items {
        partitions
            .entry(text(item, "pk").unwrap())
            .or_default()
            .push(item);
    }
    let partition = |pk: &str| partitions.get(pk).cloned().unwrap_or_default();
    let sk = |item: &Item| text(item, "sk").unwrap().to_owned();
    let mut used: HashSet<(String, String)> = HashSet::new();
    let mut use_item = |item: &Item| used.insert((text(item, "pk").unwrap().into(), sk(item)));
    let mut graph = Graph {
        vertices: Vec::new(),
        edges: Vec::new(),
        sources: 0,
        skipped: BTreeMap::new(),
    };

    // Up the parents' tree edge rows to the root: grants on an ancestor apply to the company.
    let mut ancestors = Vec::new();
    let mut child = company.to_owned();
    let parent_edge = |child: &str| {
        items.iter().find(|i| {
            let s = sk(i);
            s.starts_with("has_") && !s.starts_with("has_sensor#") && target(&s) == child
        })
    };
    while let Some(row) = parent_edge(&child) {
        let parent = text(row, "pk").unwrap().to_owned();
        let verb = sk(row).split('#').next().unwrap().to_owned();
        graph.edges.push((edge(&parent, &verb, &child), named(row)));
        use_item(row);
        let node_row = partition(&parent).into_iter().find(|i| sk(i) == parent);
        let node_row = node_row.unwrap();
        graph.vertices.push(node_vertex(&parent, node_row));
        use_item(node_row);
        ancestors.push(parent.clone());
        child = parent;
    }

    let mut nodes = vec![company.to_owned()];
    let mut sensors = Vec::new();
    let mut next = 0;
    while next < nodes.len() {
        let node = nodes[next].clone();
        next += 1;
        for item in partition(&node) {
            let item_sk = sk(item);
            let (verb, _) = item_sk.split_once('#').unwrap_or((&item_sk, ""));
            let child = target(&item_sk).to_owned();
            if item_sk == node {
                graph.vertices.push(node_vertex(&node, item));
            } else if verb == "has_sensor" {
                let slot = item.get("slot").and_then(scalar);
                let props = slot.map(|s| (key("slot"), s)).into_iter().collect();
                graph.edges.push((edge(&node, verb, &child), props));
                sensors.push(child);
            } else if verb.starts_with("has_") {
                graph.edges.push((edge(&node, verb, &child), named(item)));
                nodes.push(child);
            } else if verb == "formula" {
                let formula = format!("{node}#{item_sk}");
                let props = ["energy_type", "purpose"]
                    .map(|k| (key(k), item.get(k).and_then(scalar).unwrap()));
                graph.vertices.push(Vertex {
                    id: vid(&formula),
                    label: label("formula"),
                    properties: props.into_iter().collect(),
                });
                graph
                    .edges
                    .push((edge(&node, "has_formula", &formula), Properties::new()));
                for term in item["terms"].as_l().unwrap() {
                    let reference = term.as_m().unwrap()["ref"].as_s().unwrap();
                    graph
                        .edges
                        .push((edge(&formula, "references", reference), Properties::new()));
                }
            } else {
                continue;
            }
            use_item(item);
        }
    }

    let in_company: HashSet<&str> = sensors.iter().map(String::as_str).collect();
    for sensor in &sensors {
        let active = partition(sensor);
        let active: Vec<_> = active
            .iter()
            .filter(|i| sk(i).starts_with("active#"))
            .collect();
        let [row] = active[..] else {
            panic!("sensor {sensor} has {} active rows", active.len())
        };
        use_item(row);
        graph.vertices.push(Vertex {
            id: vid(sensor),
            label: label("sensor"),
            properties: properties(row, &[]),
        });
        if let Some(main) = text(row, "sub_meter_of").filter(|m| in_company.contains(m)) {
            graph
                .edges
                .push((edge(sensor, "sub_meter_of", main), Properties::new()));
        }
    }

    let nodes: HashSet<&str> = nodes.iter().chain(&ancestors).map(String::as_str).collect();
    let mut users = BTreeSet::new();
    for item in items
        .iter()
        .filter(|i| text(i, "pk").unwrap().starts_with("U#"))
    {
        let item_sk = sk(item);
        let verb = item_sk.split('#').next().unwrap();
        if ACCESS.contains(&verb) && nodes.contains(target(&item_sk)) {
            let user = text(item, "pk").unwrap();
            graph
                .edges
                .push((edge(user, verb, target(&item_sk)), Properties::new()));
            users.insert(user.to_owned());
            use_item(item);
        }
    }
    for user in &users {
        let row = partition(user)
            .into_iter()
            .find(|i| sk(i) == *user)
            .unwrap();
        use_item(row);
        graph.vertices.push(Vertex {
            id: vid(user),
            label: label("user"),
            properties: properties(row, &[]),
        });
    }

    graph.sources = used.len();
    for item in items {
        if !used.contains(&(text(item, "pk").unwrap().into(), sk(item))) {
            let kind = text(item, "type").map_or_else(|| sk(item), str::to_owned);
            let kind = kind.split('#').next().unwrap().to_owned();
            *graph.skipped.entry(kind).or_default() += 1;
        }
    }
    graph
}

// ---- The import, once per test-binary run ----

/// What the import wrote, for the cost table.
struct Imported {
    vertices: usize,
    edges: usize,
}

static IMPORTED: OnceLock<Imported> = OnceLock::new();

/// Imports the company once; the first test to ask does it and the others wait. It runs on a
/// thread and runtime of its own, since each test's runtime ends with its test.
fn imported() -> &'static Imported {
    IMPORTED.get_or_init(|| {
        let import = std::thread::spawn(|| {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(import())
        });
        import
            .join()
            .unwrap_or_else(|e| std::panic::resume_unwind(e))
    })
}

/// The depth of each tree edge's child in its tree (1 below a root), from the mapped edges;
/// 0 for an edge of no tree. A child is attached only as a leaf, so the import goes by depth.
fn depths(edges: &[(Edge, Properties)]) -> Vec<usize> {
    let tree_of = |e: &Edge| {
        trees()
            .into_iter()
            .find(|(_, t)| t.edges.contains(&e.label))
    };
    let mut parent: HashMap<(TreeName, VertexId), VertexId> = HashMap::new();
    for (e, _) in edges {
        if let Some((name, tree)) = tree_of(e) {
            let (up, child) = match tree.parent {
                Parent::Source => (&e.source, &e.target),
                Parent::Target => (&e.target, &e.source),
            };
            parent.insert((name, child.clone()), up.clone());
        }
    }
    let depth = |name: &TreeName, child: &VertexId| {
        let up = |c: &VertexId| parent.get(&(name.clone(), c.clone()));
        std::iter::successors(Some(child), |c| up(c)).count() - 1
    };
    let child = |e: &Edge, tree: &Tree| match tree.parent {
        Parent::Source => e.target.clone(),
        Parent::Target => e.source.clone(),
    };
    (edges.iter())
        .map(|(e, _)| tree_of(e).map_or(0, |(name, tree)| depth(&name, &child(e, &tree))))
        .collect()
}

/// What the import's writes cost: storage calls, transaction operations and items put.
#[derive(Default)]
struct Writes {
    calls: Cell<usize>,
    reads: Cell<usize>,
    operations: Cell<usize>,
    items: Cell<usize>,
    closure: Cell<usize>,
}

fn add(count: &Cell<usize>, n: usize) {
    count.set(count.get() + n);
}

/// Writes the company through the library's public API only, 16 writes in flight, edges
/// with the trees declared, wave by wave down the trees.
async fn import() -> Imported {
    let client = &emulator_client().await;
    ensure_table(client).await;
    let graph = mapped(items(), &COMPANY);
    let (writes, conflicts, indexes) = (&Writes::default(), &Cell::new(0), &indexes());
    let added: Vec<_> = stream::iter(&graph.vertices)
        .map(|vertex| async move {
            bump(&writes.calls);
            let size = Cell::new(0);
            let write = |w: keys::VertexWrite| {
                size.set(1 + w.index.len());
                put_vertex(client, TABLE, w)
            };
            add_vertex(vertex, indexes, write).await?;
            add(&writes.operations, size.get());
            add(&writes.items, size.get());
            Ok::<_, GraphError>(())
        })
        .buffer_unordered(16)
        .collect()
        .await;
    added.into_iter().collect::<Result<(), _>>().unwrap();
    let depths = depths(&graph.edges);
    for wave in 0..=depths.iter().copied().max().unwrap_or(0) {
        let edges = (graph.edges.iter().zip(&depths)).filter(|(_, d)| **d == wave);
        // Edges on one vertex all update its item, so concurrent ones get cancelled.
        let added: Vec<_> = stream::iter(edges)
            .map(|((edge, props), _)| async move {
                loop {
                    bump(&writes.calls);
                    let read = |keys| {
                        bump(&writes.reads);
                        get_vertices(client, TABLE, keys)
                    };
                    let size = Cell::new((0, 0, 0));
                    let write = |w: keys::EdgeWrite| {
                        let closure: usize = w.attach.iter().map(|a| a.closure.len()).sum();
                        size.set((2 + w.degree.len() + closure, 2 + closure, closure));
                        put_edge(client, TABLE, w)
                    };
                    match add_edge(edge, props, &trees(), read, write).await {
                        Err(GraphError::Conflict) => bump(conflicts),
                        Err(e) => return Err(e),
                        Ok(()) => {
                            let (operations, items, closure) = size.get();
                            add(&writes.operations, operations);
                            add(&writes.items, items);
                            add(&writes.closure, closure);
                            return Ok(());
                        }
                    }
                }
            })
            .buffer_unordered(16)
            .collect()
            .await;
        added.into_iter().collect::<Result<(), _>>().unwrap();
    }
    let (operations, items, closure) = (
        writes.operations.get(),
        writes.items.get(),
        writes.closure.get(),
    );
    let per = |n: usize| n as f64 / graph.sources as f64;
    println!(
        "import of {}: {} source items as {} vertices and {} edges; {} storage calls ({} of them \
         tree reads; {} edge writes cancelled by a conflict and retried); {operations} \
         transaction operations ({:.2} per source item), {items} items written ({:.2} per \
         source item), {closure} of them closure items; without trees {} operations ({:.2}) \
         and {} items ({:.2}); skipped items by kind: {:?}",
        *COMPANY,
        graph.sources,
        graph.vertices.len(),
        graph.edges.len(),
        writes.calls.get() + writes.reads.get(),
        writes.reads.get(),
        conflicts.get(),
        per(operations),
        per(items),
        operations - closure,
        per(operations - closure),
        items - closure,
        per(items - closure),
        graph.skipped
    );
    Imported {
        vertices: graph.vertices.len(),
        edges: graph.edges.len(),
    }
}

// ---- Running traversals, counting storage calls ----

#[derive(Default)]
struct Calls {
    edges: Cell<usize>,
    gets: Cell<usize>,
    starts: Cell<usize>,
}

fn bump(count: &Cell<usize>) {
    count.set(count.get() + 1);
}

/// Runs a traversal terminal against the emulator, counting its storage calls in `calls`; a
/// terminal that takes a property key gets it after the traversal and a `;`.
macro_rules! run {
    ($terminal:path, $traversal:expr $(; $key:expr)?, $client:expr, $calls:expr) => {{
        let (client, calls): (&Client, &Calls) = ($client, $calls);
        $terminal(
            $traversal,
            $($key,)?
            |k| {
                bump(&calls.edges);
                query_edges(client, TABLE, k)
            },
            |keys| {
                bump(&calls.gets);
                get_vertices(client, TABLE, keys)
            },
            |k| {
                bump(&calls.starts);
                query_prefix(client, TABLE, k)
            },
            |r| {
                bump(&calls.starts);
                query_range(client, TABLE, r)
            },
        )
        .await
        .unwrap()
    }};
}

/// One row of the cost table (shown with --nocapture): the query, the library's storage calls,
/// the items it returned, and the DynamoDB requests the current design needs.
fn cost(query: &str, calls: &Calls, items: usize, current: &str) {
    let (e, g, s) = (calls.edges.get(), calls.gets.get(), calls.starts.get());
    let total = e + g + s;
    println!(
        "cost | {query} | {total} ({e} edge queries, {g} vertex batches, {s} index starts) \
         | {items} | {current}"
    );
}

/// The tree edges down from a node: every `has_<type>` but sensors and formulas. One query per
/// node, as the labels share a sort-key prefix; no vertex read.
fn tree() -> Labels {
    Labels::prefix(label("has_")).except([label("has_sensor"), label("has_formula")])
}

fn sorted<T: Ord>(mut values: Vec<T>) -> Vec<T> {
    values.sort();
    values
}

/// Source ids as this run's vertex ids, sorted.
fn vids<S: AsRef<str>>(sources: impl IntoIterator<Item = S>) -> Vec<VertexId> {
    sorted(sources.into_iter().map(|s| vid(s.as_ref())).collect())
}

fn tally(kinds: impl IntoIterator<Item = String>) -> BTreeMap<String, usize> {
    let mut counts = BTreeMap::new();
    for kind in kinds {
        *counts.entry(kind).or_default() += 1;
    }
    counts
}

// ---- The current design's access patterns, over the snapshot's items ----

/// `Query pk = :pk AND begins_with(sk, :prefix)` on the base table.
fn query(pk: &str, prefix: &str) -> Vec<&'static Item> {
    let matches = |i: &&Item| text(i, "pk") == Some(pk) && sk(i).starts_with(prefix);
    items().iter().filter(matches).collect()
}

/// `Query gsi1 gsi1pk = :pk AND begins_with(gsi1sk, :prefix)`.
fn query_gsi(pk: &str, prefix: &str) -> Vec<&'static Item> {
    let matches = |i: &&Item| {
        text(i, "gsi1pk") == Some(pk) && text(i, "gsi1sk").is_some_and(|s| s.starts_with(prefix))
    };
    items().iter().filter(matches).collect()
}

/// `GetItem pk = sk = id`.
fn get_item(id: &str) -> &'static Item {
    let matches = |i: &&Item| text(i, "pk") == Some(id) && sk(i) == id;
    items().iter().find(matches).unwrap()
}

fn sk(item: &Item) -> &str {
    text(item, "sk").unwrap()
}

fn pk(item: &Item) -> String {
    text(item, "pk").unwrap().to_owned()
}

/// The materialized path the current design keeps in a node's or active sensor's gsi1sk.
fn path(item: &Item) -> &str {
    text(item, "gsi1sk").unwrap()
}

/// Whether `path` lies strictly below `ancestor`: the segment-aware filter the current design
/// applies after `begins_with`, which alone lets `HN3#9` match `HN3#90`.
fn below(path: &str, ancestor: &str) -> bool {
    path.strip_prefix(ancestor)
        .is_some_and(|rest| rest.starts_with('|'))
}

/// The nodes below `node`: one GSI query per deeper level, keeping node rows (tree edges share
/// the partition and the path).
fn subtree(node: &str) -> Vec<String> {
    let top = path(get_item(node));
    let rows = (level(node) + 1..=9).flat_map(|d| query_gsi(&format!("HN{d}"), top));
    let rows = rows.filter(|i| text(i, "type") == Some("node") && below(path(i), top));
    rows.map(pk).collect()
}

/// The company's active sensors below `node`, from the company's sensor partition.
fn sensors_under(node: &str) -> Vec<&'static Item> {
    let top = path(get_item(node));
    let rows = query_gsi(&format!("S#{}", *COMPANY), top);
    rows.into_iter().filter(|i| below(path(i), top)).collect()
}

/// The company's formulas, from its formula partition.
fn formulas() -> Vec<&'static Item> {
    query_gsi(&format!("F#{}", *COMPANY), "")
}

/// The source ids a formula's terms reference.
fn references(formula: &Item) -> Vec<String> {
    let terms = formula["terms"].as_l().unwrap();
    let reference = |t: &AttributeValue| t.as_m().unwrap()["ref"].as_s().unwrap().clone();
    terms.iter().map(reference).collect()
}

/// Each access verb with the reverse verb its GSI sort key starts with.
const REVERSE: [(&str, &str); 4] = [
    ("administrates", "administrators"),
    ("reads", "readers"),
    ("writes", "writers"),
    ("blocked", "blocks"),
];

/// The users with one kind of access to `node`, from the reverse user-edge keys.
fn with_access(node: &str, reverse: &str) -> Vec<String> {
    let rows = query_gsi(node, &format!("{reverse}#"));
    rows.iter()
        .map(|i| path(i)[reverse.len() + 1..].to_owned())
        .collect()
}

/// The nodes above `node`, root first, off its materialized path.
fn ancestors(node: &str) -> Vec<String> {
    let segments: Vec<&str> = path(get_item(node)).split('|').collect();
    let above = &segments[..segments.len() - 1];
    above.iter().map(|s| s.to_string()).collect()
}

/// The company node and every node below it.
fn company_nodes() -> Vec<String> {
    let company = COMPANY.as_str();
    [company.to_owned()]
        .into_iter()
        .chain(subtree(company))
        .collect()
}

/// The direct children of \`node\` by an edge sort-key prefix (\`has_\` or \`has_<label>#\`);
/// \`has_sensor\` edges share the prefix and are dropped.
fn children(node: &str, prefix: &str) -> Vec<String> {
    let rows = query(node, prefix).into_iter().map(sk);
    let rows = rows.filter(|s| !s.starts_with("has_sensor#"));
    rows.map(|s| target(s).to_owned()).collect()
}

/// The candidate with the largest measure, ties to the smallest id: subjects are picked by
/// structure, never by name.
fn most<T: Ord>(candidates: &[String], measure: impl Fn(&str) -> T) -> String {
    let key = |c: &&String| (measure(c), Reverse((*c).clone()));
    candidates.iter().max_by_key(key).unwrap().clone()
}

// ---- Comparison with the current design ----

/// Given the company and its ancestor chain imported, when everything connected to it is walked,
/// then every vertex label and edge label occurs as often as the current design's queries find
/// that kind in the source.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn imported_counts_match_the_source_per_kind() {
    let imported = imported();
    let client = &emulator_client().await;
    let company = COMPANY.as_str();
    let nodes: Vec<String> = [company.to_owned()]
        .into_iter()
        .chain(subtree(company))
        .collect();
    let above = ancestors(company);
    let node_label = |n: &String| text(get_item(n), "label").unwrap_or("node").to_owned();
    let mut expected_vertices = tally(nodes.iter().chain(&above).map(node_label));
    let mut expected_edges = BTreeMap::new();
    let mut users = BTreeSet::new();
    let verb = |row: &Item| sk(row).split('#').next().unwrap().to_owned();
    for node in &nodes {
        for row in query(node, "has_") {
            *expected_edges.entry(verb(row)).or_default() += 1;
        }
    }
    // Of an ancestor's tree edges, only the one down the company's path.
    let chain: Vec<&String> = above.iter().chain([&nodes[0]]).collect();
    for pair in chain.windows(2) {
        let down = query(pair[0], "has_")
            .into_iter()
            .filter(|r| target(sk(r)) == pair[1]);
        for row in down {
            *expected_edges.entry(verb(row)).or_default() += 1;
        }
    }
    for node in nodes.iter().chain(&above) {
        for (verb, reverse) in REVERSE {
            for user in with_access(node, reverse) {
                *expected_edges.entry(verb.to_owned()).or_default() += 1;
                users.insert(user);
            }
        }
    }
    let sensors = sensors_under(company);
    let sensor_ids: HashSet<String> = sensors.iter().map(|s| pk(s)).collect();
    let sub_meters = sensors.iter().filter_map(|s| text(s, "sub_meter_of"));
    let sub_meters = sub_meters.filter(|m| sensor_ids.contains(*m)).count();
    let formulas = formulas();
    let terms = formulas.iter().map(|f| references(f).len()).sum();
    for (kind, count) in [
        ("sensor", sensors.len()),
        ("formula", formulas.len()),
        ("user", users.len()),
    ] {
        expected_vertices.extend((count > 0).then(|| (kind.to_owned(), count)));
    }
    for (kind, count) in [
        ("has_formula", formulas.len()),
        ("references", terms),
        ("sub_meter_of", sub_meters),
    ] {
        expected_edges.extend((count > 0).then(|| (kind.to_owned(), count)));
    }

    let calls = Calls::default();
    // Visit once: each vertex is queried once in all; the walk ends when nothing new is reached.
    let once = Repeat::emit_first(50).visit_once();
    let all = Traversal::v_unchecked([vid(company)]).repeat_with(|b| b.both(None), once);
    let ids = run!(traversal::ids, &all, client, &calls);
    let walked = Traversal::v_unchecked(ids.clone());
    let vertices = run!(traversal::group_count_by_label, &walked, client, &calls);
    let edges = run!(
        traversal::group_count_by_label,
        &walked.out_e(None),
        client,
        &calls
    );

    let by_kind = |counts: BTreeMap<Label, usize>| {
        let kinds = counts.into_iter().map(|(l, n)| (l.as_str().to_owned(), n));
        kinds.collect::<BTreeMap<_, _>>()
    };
    let (vertex_count, edge_count) = (vertices.values().sum(), edges.values().sum());
    assert_eq!(by_kind(vertices), expected_vertices);
    assert_eq!(by_kind(edges), expected_edges);
    assert_eq!(
        (ids.len(), vertex_count, edge_count),
        (imported.vertices, imported.vertices, imported.edges)
    );
    let current = "per kind: level partitions, sensor, formula and reverse user-edge queries";
    cost(
        "all vertices and edges",
        &calls,
        vertex_count + edge_count,
        current,
    );
}

/// Given the company, when the node with the most children is asked for its children, and for
/// those of its most common child type, then the graph returns what the current design's edge
/// sort-key prefix query returns.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn children_match_the_edge_prefix_query() {
    imported();
    let client = &emulator_client().await;
    let parent = most(&company_nodes(), |n| children(n, "has_").len());
    let verbs = children(&parent, "has_").into_iter().map(|child| {
        let row = query(&parent, "has_")
            .into_iter()
            .find(|r| target(sk(r)) == child);
        sk(row.unwrap()).split('#').next().unwrap().to_owned()
    });
    let verbs: Vec<String> = tally(verbs).into_keys().collect();
    let verb = most(&verbs, |v| children(&parent, &format!("{v}#")).len());

    let (all, typed) = (Calls::default(), Calls::default());
    let every = Traversal::v_unchecked([vid(&parent)]).out(tree());
    let every = sorted(run!(traversal::ids, &every, client, &all));
    let of_type = Traversal::v_unchecked([vid(&parent)]).out(label(&verb));
    let of_type = sorted(run!(traversal::ids, &of_type, client, &typed));

    assert_eq!(every, vids(children(&parent, "has_")));
    assert_eq!(of_type, vids(children(&parent, &format!("{verb}#"))));
    assert!(!of_type.is_empty());
    cost(
        "children of a node",
        &all,
        every.len(),
        "1 Query (sk prefix has_)",
    );
    cost(
        "children of one type",
        &typed,
        of_type.len(),
        "1 Query (sk prefix has_<label>#)",
    );
}

/// Given the company, when the subtree of the company and of the inner node with the most
/// descendants are walked down the tree edges, then they hold the nodes the current design's
/// per-level GSI queries on the path prefix find; with emit-first, the inner node comes too.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn subtrees_match_the_level_partition_queries() {
    imported();
    let client = &emulator_client().await;
    let company = COMPANY.clone();
    let inner: Vec<String> = subtree(&company);
    let inner = most(&inner, |n| subtree(n).len());
    for (what, node) in [
        ("subtree of the company", company),
        ("subtree of an inner node", inner.clone()),
    ] {
        let calls = Calls::default();
        let walk = Traversal::v_unchecked([vid(&node)]).repeat_emit(|b| b.out(tree()), 9);
        let found = sorted(run!(traversal::ids, &walk, client, &calls));
        assert_eq!(found, vids(subtree(&node)), "{what}");
        let current = format!("{} GSI Queries, one per level below", 9 - level(&node));
        cost(what, &calls, found.len(), &current);
    }

    // Emit-first returns the start too: the node and its subtree in one traversal.
    let calls = Calls::default();
    let walk =
        Traversal::v_unchecked([vid(&inner)]).repeat_with(|b| b.out(tree()), Repeat::emit_first(9));
    let found = sorted(run!(traversal::ids, &walk, client, &calls));
    let with_itself = [inner.clone()].into_iter().chain(subtree(&inner));
    assert_eq!(found, vids(with_itself));
    let current = format!("1 GetItem + {} GSI Queries", 9 - level(&inner));
    cost(
        "an inner node with its subtree",
        &calls,
        found.len(),
        &current,
    );
}

/// Given the company and its ancestor chain, when the deepest node is walked up the tree edges
/// until level 0, then its one path holds the ancestors the current design reads off the node's
/// materialized path, from its parent up to the root.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn ancestors_match_the_materialized_path() {
    imported();
    let client = &emulator_client().await;
    let deepest = most(&company_nodes(), level);
    let above = ancestors(&deepest).into_iter().rev();
    let expected: Vec<Element> = [deepest.clone()]
        .into_iter()
        .chain(above)
        .map(|n| Element::Vertex(vid(&n)))
        .collect();

    let calls = Calls::default();
    let root = Repeat::until(|c| c.has(key("level"), Value::Int(0)), 9);
    let walk = Traversal::v_unchecked([vid(&deepest)]).repeat_with(up, root);
    let found = run!(traversal::paths, &walk, client, &calls);

    assert_eq!(found, vec![expected]);
    assert!(found[0].len() > 1);
    cost(
        "ancestors of the deepest node",
        &calls,
        found[0].len() - 1,
        "1 GetItem (path on the row)",
    );
}

/// Given the company, when the active sensors under the inner node with the most of them are
/// gathered through the tree, then they are those the current design's company sensor
/// partition holds under the node's path.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn sensors_under_a_subtree_match_the_sensor_partition() {
    imported();
    let client = &emulator_client().await;
    if sensors_under(&COMPANY).is_empty() {
        println!("note: {} has no active sensor", *COMPANY);
        return;
    }
    let node = most(&subtree(&COMPANY), |n| sensors_under(n).len());
    let expected = vids(sensors_under(&node).into_iter().map(pk));

    let calls = Calls::default();
    let below = Traversal::v_unchecked([vid(&node)])
        .repeat_with(|b| b.out(tree()), Repeat::emit_first(9))
        .out(label("has_sensor"));
    let found = sorted(run!(traversal::ids, &below, client, &calls));

    assert_eq!(found, expected);
    assert!(!found.is_empty());
    let current = "1 GSI Query (company sensor partition, path prefix)";
    cost(
        "active sensors under a subtree",
        &calls,
        found.len(),
        current,
    );
}

/// Given the access edges onto the company and its ancestors, when the incoming access edges of
/// the company and of every node above it are gathered in one walk and told apart by kind, then they come from the users
/// the current design's reverse user-edge keys list for a node on the company's path, as a grant
/// on an ancestor applies to everything below it.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn users_per_access_kind_match_the_reverse_keys() {
    imported();
    let client = &emulator_client().await;
    let company = COMPANY.as_str();
    let on_path: Vec<String> = ancestors(company)
        .into_iter()
        .chain([company.into()])
        .collect();
    let calls = Calls::default();
    let grants = Traversal::v_unchecked([vid(company)])
        .repeat_with(up, Repeat::emit_first(9))
        .in_e(Labels::any_of(ACCESS.map(label)));
    let grants = run!(traversal::edges, &grants, client, &calls);
    let mut users = 0;
    for (verb, reverse) in REVERSE {
        let expected = on_path.iter().flat_map(|n| with_access(n, reverse));
        let expected = vids(expected.collect::<BTreeSet<_>>());
        let found = grants.iter().filter(|g| g.edge.label == label(verb));
        let found = found
            .map(|g| g.edge.source.clone())
            .collect::<BTreeSet<_>>();
        let found: Vec<VertexId> = found.into_iter().collect();
        assert_eq!(found, expected, "{verb}");
        if found.is_empty() {
            println!("note: no {verb} edge onto {company} or a node above it");
        }
        users += found.len();
    }
    let current = "1 GetItem (path) + 1 GSI Query per kind per node on the path";
    cost("users per access kind", &calls, users, current);
}

/// Given name equality-indexed and level range-indexed, when the deepest node's name is looked
/// up and levels 3 and 4 are asked for, then the index starts find what loading the company's
/// level and sensor partitions and filtering finds.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn index_lookups_match_the_level_partitions() {
    imported();
    let client = &emulator_client().await;
    let company = COMPANY.as_str();
    let name = text(get_item(&most(&company_nodes(), level)), "name").unwrap();
    let nodes = ancestors(company).into_iter().chain(company_nodes());
    let users = nodes
        .clone()
        .flat_map(|n| REVERSE.map(|(_, r)| with_access(&n, r)).concat());
    let rows = nodes.chain(users).map(|n| get_item(&n));
    let rows = rows.chain(sensors_under(company));
    let named = vids(rows.filter(|r| text(r, "name") == Some(name)).map(pk));
    let top = path(get_item(company));
    let levels = [3, 4]
        .into_iter()
        .flat_map(|d| query_gsi(&format!("HN{d}"), top));
    let levels = levels.filter(|i| text(i, "type") == Some("node") && below(path(i), top));
    let levels = vids(levels.map(pk));

    let (by_name, by_level) = (Calls::default(), Calls::default());
    let lookup = Traversal::v_has(&indexes(), key("name"), Value::Str(name.into())).unwrap();
    let found_named = sorted(run!(traversal::ids, &lookup, client, &by_name));
    let between = Predicate::Between(Value::Int(3), Value::Int(5));
    let range = Traversal::v_has_where(&indexes(), key("level"), between).unwrap();
    let found_levels = sorted(run!(traversal::ids, &range, client, &by_level));

    assert_eq!(found_named, named);
    assert_eq!(found_levels, levels);
    assert!(!found_named.is_empty() && !found_levels.is_empty());
    let scan = "no name index: search items, or load the company and filter";
    cost("a node by name", &by_name, found_named.len(), scan);
    cost(
        "nodes of levels 3 and 4",
        &by_level,
        found_levels.len(),
        "2 GSI Queries",
    );
}

// ---- Queries the current design has no index for, against brute force ----

/// The node walk up from a vertex: its owning node (for a sensor) and every ancestor. Only the
/// parent's edge into a node or sensor starts with `has_`, so no vertex is read to tell.
fn up(b: traversal::Body) -> traversal::Body {
    b.in_(Labels::prefix(label("has_")))
}

/// Given the company's formulas, when the sensor referenced by the most formulas is walked back
/// along references and on to the formulas' nodes, then it finds the formulas whose terms name it
/// and the nodes that own them.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn formulas_referencing_a_sensor_are_found() {
    imported();
    let client = &emulator_client().await;
    let formulas = formulas();
    let referencing = |s: &str| -> Vec<&Item> {
        let names = |f: &&&Item| references(f).iter().any(|r| r == s);
        formulas.iter().filter(names).copied().collect()
    };
    let referenced: Vec<String> = formulas.iter().flat_map(|f| references(f)).collect();
    let referenced: Vec<String> = referenced
        .into_iter()
        .filter(|r| r.starts_with("S#"))
        .collect();
    if referenced.is_empty() {
        println!("note: no formula of {} references a sensor", *COMPANY);
        return;
    }
    let sensor = most(&referenced, |s| referencing(s).len());
    let expected_formulas = vids(
        referencing(&sensor)
            .iter()
            .map(|f| format!("{}#{}", pk(f), sk(f))),
    );
    let expected_nodes = vids(referencing(&sensor).iter().map(|f| pk(f)));

    let (by_formula, by_node) = (Calls::default(), Calls::default());
    let back = Traversal::v_unchecked([vid(&sensor)]).in_(label("references"));
    let found_formulas = sorted(run!(traversal::ids, &back, client, &by_formula));
    let owners = back.in_(label("has_formula"));
    let found_nodes = sorted(run!(traversal::ids, &owners, client, &by_node));

    assert_eq!(found_formulas, expected_formulas);
    assert_eq!(found_nodes, expected_nodes);
    let current = "no index: 1 GSI Query for the company's formulas, terms scanned in memory";
    cost(
        "formulas referencing a sensor",
        &by_formula,
        found_formulas.len(),
        current,
    );
    cost(
        "nodes owning those formulas",
        &by_node,
        found_nodes.len(),
        current,
    );
}

const GRANTS: [&str; 3] = ["administrates", "reads", "writes"];

/// Given the access edges onto the company and its ancestors, when the sensor reachable by the
/// most users is walked up to its node and every ancestor, then the incoming grants there come
/// from exactly the users whose administrates, reads or writes edge targets a node on the
/// sensor's path up to the root, as a grant on an ancestor applies to everything below it.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn users_who_reach_a_sensor_are_found() {
    imported();
    let client = &emulator_client().await;
    if sensors_under(&COMPANY).is_empty() {
        println!("note: {} has no active sensor", *COMPANY);
        return;
    }
    let sensors = sensors_under(&COMPANY);
    let reaching = |sensor: &str| {
        let row = sensors.iter().find(|s| pk(s) == sensor).unwrap();
        let segments: Vec<&str> = path(row).split('|').collect();
        let on_path = &segments[..segments.len() - 1];
        let grants = items().iter().filter(|i| {
            let (verb, node) = sk(i).split_once('#').unwrap_or_default();
            pk(i).starts_with("U#") && GRANTS.contains(&verb) && on_path.contains(&node)
        });
        grants.map(pk).collect::<BTreeSet<_>>()
    };
    let ids: Vec<String> = sensors.iter().map(|s| pk(s)).collect();
    let sensor = most(&ids, |s| reaching(s).len());
    let expected = vids(reaching(&sensor));

    let calls = Calls::default();
    let users = Traversal::v_unchecked([vid(&sensor)])
        .repeat_emit(up, 9)
        .in_(Labels::any_of(GRANTS.map(label)));
    let found = run!(traversal::ids, &users, client, &calls);
    let found: Vec<VertexId> = found
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();

    assert_eq!(found, expected);
    if found.is_empty() {
        println!(
            "note: no user has a grant on a path from a sensor of {}",
            *COMPANY
        );
    }
    let current = "1 Query (sensor row, path) + 3 GSI Queries per node on the path";
    cost("users who reach a sensor", &calls, found.len(), current);
}

/// Given the deepest sensor, when it is walked up until the company's level, then its one path
/// lists the sensor, its node and each ancestor up to the company, as its materialized path does
/// in reverse.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn the_path_from_a_sensor_to_the_company_is_found() {
    imported();
    let client = &emulator_client().await;
    if sensors_under(&COMPANY).is_empty() {
        println!("note: {} has no active sensor", *COMPANY);
        return;
    }
    let sensors = sensors_under(&COMPANY);
    let ids: Vec<String> = sensors.iter().map(|s| pk(s)).collect();
    let depth = |s: &str| {
        path(sensors.iter().find(|r| pk(r) == s).unwrap())
            .split('|')
            .count()
    };
    let sensor = most(&ids, depth);
    let segments: Vec<&str> = path(sensors.iter().find(|r| pk(r) == sensor).unwrap())
        .split('|')
        .collect();
    let from = segments
        .iter()
        .position(|s| *s == COMPANY.as_str())
        .unwrap();
    let expected: Vec<Element> = segments[from..]
        .iter()
        .rev()
        .map(|s| Element::Vertex(vid(s)))
        .collect();

    let calls = Calls::default();
    let company_level = Value::Int(level(&COMPANY));
    let to_company = Repeat::until(|c| c.has(key("level"), company_level), 9);
    let walk = Traversal::v_unchecked([vid(&sensor)]).repeat_with(up, to_company);
    let found = run!(traversal::paths, &walk, client, &calls);

    assert_eq!(found, vec![expected]);
    cost(
        "path from a sensor to the company",
        &calls,
        found[0].len(),
        "1 Query (path on the sensor row)",
    );
}

/// Given the company's sub-meter links, when the main meter with the most direct sub-meters is
/// walked back along sub_meter_of, then it reaches every sensor whose chain of sub_meter_of leads
/// to it.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn sub_meter_chains_are_followed() {
    imported();
    let client = &emulator_client().await;
    let sensors = sensors_under(&COMPANY);
    let main_of: HashMap<String, String> = sensors
        .iter()
        .filter_map(|s| Some((pk(s), text(s, "sub_meter_of")?.to_owned())))
        .collect();
    if main_of.is_empty() {
        println!("note: no sensor of {} is a sub-meter", *COMPANY);
        return;
    }
    let chain = |s: &str| {
        std::iter::successors(main_of.get(s), |m| main_of.get(m.as_str()))
            .take(10)
            .count()
    };
    let mains: Vec<String> = main_of.values().cloned().collect();
    let main = most(&mains, |m| main_of.values().filter(|v| *v == m).count());
    let under = main_of.keys().filter(|s| {
        std::iter::successors(main_of.get(s.as_str()), |m| main_of.get(m.as_str()))
            .take(10)
            .any(|m| *m == main)
    });
    let expected = vids(under);

    let calls = Calls::default();
    let walk =
        Traversal::v_unchecked([vid(&main)]).repeat_emit(|b| b.in_(label("sub_meter_of")), 9);
    let found = sorted(run!(traversal::ids, &walk, client, &calls));

    assert_eq!(found, expected);
    let longest = main_of.keys().map(|s| chain(s)).max().unwrap();
    println!(
        "note: the longest sub-meter chain of {} has {longest} link(s)",
        *COMPANY
    );
    let current =
        "no reverse index: 1 GSI Query for the company's sensors, links followed in memory";
    cost("sub-meters of a main meter", &calls, found.len(), current);
}

/// Given the node with the most sensors, when its sensors are ordered by name and limited to 3,
/// then the names are the first 3 of its sensors' names in byte order.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn sensors_of_a_node_ordered_by_name_are_limited() {
    imported();
    let client = &emulator_client().await;
    if sensors_under(&COMPANY).is_empty() {
        println!("note: {} has no active sensor", *COMPANY);
        return;
    }
    let sensors_of = |n: &str| query(n, "has_sensor#");
    let node = most(&company_nodes(), |n| sensors_of(n).len());
    let rows = sensors_under(&COMPANY);
    let name = |s: &str| {
        text(rows.iter().find(|r| pk(r) == s).unwrap(), "name")
            .unwrap()
            .to_owned()
    };
    let names = sorted(
        sensors_of(&node)
            .iter()
            .map(|e| name(target(sk(e))))
            .collect(),
    );
    let expected: Vec<Value> = names.into_iter().take(3).map(Value::Str).collect();

    let calls = Calls::default();
    let first = Traversal::v_unchecked([vid(&node)])
        .out(label("has_sensor"))
        .order(key("name"), Order::Asc)
        .limit(3);
    let found = run!(traversal::values, &first; &key("name"), client, &calls);

    // After order, the result order is specified: no sorting here.
    assert_eq!(found, expected);
    let current = "1 Query + 1 Query per sensor, sorted in memory";
    cost(
        "first 3 sensors of a node by name",
        &calls,
        found.len(),
        current,
    );
}

/// Given the company, when every node's sensor edges lead back to the node and the arrivals are
/// counted per node, then the 3 nodes with the most sensors (ties to the smaller id) are those
/// owning the most of the company's sensor partition by their materialized paths.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn nodes_with_the_most_sensors_are_counted() {
    imported();
    let client = &emulator_client().await;
    if sensors_under(&COMPANY).is_empty() {
        println!("note: {} has no active sensor", *COMPANY);
        return;
    }
    let top = |mut counts: Vec<(VertexId, usize)>| {
        counts.sort_by(|(a, m), (b, n)| n.cmp(m).then(a.cmp(b)));
        counts.truncate(3);
        counts
    };
    // A sensor's node is the segment before it on its materialized path.
    let owners = sensors_under(&COMPANY).into_iter().map(|s| {
        let segments: Vec<&str> = path(s).split('|').collect();
        segments[segments.len() - 2].to_owned()
    });
    let expected = top(tally(owners)
        .into_iter()
        .map(|(n, c)| (vid(&n), c))
        .collect());

    let calls = Calls::default();
    let arrivals = Traversal::v_unchecked([vid(&COMPANY)])
        .repeat_with(|b| b.out(tree()), Repeat::emit_first(9))
        .out_e(label("has_sensor"))
        .out_v();
    let counts = run!(traversal::group_count, &arrivals, client, &calls);
    let counts = counts.into_iter().map(|(element, n)| match element {
        Element::Vertex(id) => (id, n),
        Element::Edge(edge) => panic!("arrivals end on vertices, not {edge:?}"),
    });
    let found = top(counts.collect());

    assert_eq!(found, expected);
    let current = "1 GSI Query (company sensor partition), counted by path in memory";
    cost(
        "3 nodes with the most sensors",
        &calls,
        found.len(),
        current,
    );
}

/// The access kinds of `user` on `node` in the current design, as GramrEMS decides them: none
/// if the user is blocked on the node or any ancestor, else the grants on the nearest node of
/// that chain that has any. Read off the materialized path and the reverse user-edge keys.
fn effective_access(user: &str, node: &str) -> BTreeSet<String> {
    let chain: Vec<String> = [node.to_owned()]
        .into_iter()
        .chain(ancestors(node).into_iter().rev())
        .collect();
    let has = |n: &str, reverse: &str| with_access(n, reverse).iter().any(|u| u == user);
    if chain.iter().any(|n| has(n, "blocks")) {
        return BTreeSet::new();
    }
    let kinds = |n: &String| -> BTreeSet<String> {
        let granted = REVERSE
            .iter()
            .filter(|(verb, reverse)| GRANTS.contains(verb) && has(n, reverse));
        granted.map(|(verb, _)| verb.to_string()).collect()
    };
    chain
        .iter()
        .map(kinds)
        .find(|k| !k.is_empty())
        .unwrap_or_default()
}

/// Levels run from the root (0) to at most 9.
const DEEPEST: usize = 9;

/// Given the users with access edges onto the company or its ancestors, when for each of them
/// and each company node a block from the user on the node or above it is ruled out by not over
/// a union of every walk up of 0..=9 hops, and the user's grants on the node and above it are
/// gathered with their paths, then the grants on the shortest path, picked here, are the access
/// kinds the current design's effective-permission rule gives.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn effective_permissions_match_the_nearest_grant_rule() {
    imported();
    let client = &emulator_client().await;
    let nodes = ancestors(&COMPANY).into_iter().chain(company_nodes());
    let users: BTreeSet<String> = nodes
        .flat_map(|n| REVERSE.map(|(_, r)| with_access(&n, r)).concat())
        .collect();
    let name = |u: &str| text(get_item(u), "name").unwrap_or_default().to_owned();
    // The language has no id filter, so a user is told apart by name; a shared name is skipped.
    let named = tally(users.iter().map(|u| name(u)));
    let deepest = most(&company_nodes(), level);
    let (mut pairs, mut granted, mut measured) = (0, 0, false);
    for user in users.iter().filter(|u| named[&name(u)] == 1) {
        let who = Value::Str(name(user));
        let theirs = |e: traversal::Body<OnEdge>| e.out_v().has(key("name"), who.clone());
        let chain = |u: Union<OnVertex, OnVertex>| {
            (0..=DEEPEST).fold(u, |u, hops| {
                u.branch(move |b| (0..hops).fold(b, |b, _| up(b)))
            })
        };
        for node in company_nodes() {
            let calls = Calls::default();
            let access = Traversal::v_unchecked([vid(&node)])
                .not(|b| b.union(chain).in_e(label("blocked")).where_(theirs))
                .repeat_with(up, Repeat::emit_first(DEEPEST))
                .in_e(Labels::any_of(GRANTS.map(label)))
                .where_(theirs);
            let found = run!(traversal::paths, &access, client, &calls);
            // The nearest grant: the language cannot pick the shortest path itself.
            let nearest = found.iter().map(Vec::len).min();
            let kinds = found.iter().filter(|p| Some(p.len()) == nearest);
            let kinds: BTreeSet<String> = kinds
                .map(|p| match p.last() {
                    Some(Element::Edge(edge)) => edge.label.as_str().to_owned(),
                    other => panic!("a grant path ends on its edge, not {other:?}"),
                })
                .collect();

            assert_eq!(kinds, effective_access(user, &node), "{user} on {node}");
            pairs += 1;
            granted += usize::from(!kinds.is_empty());
            if node == deepest && !measured {
                measured = true;
                let current = "2 GetItems (user, node path) + 2 Queries (user's blocks, grants)";
                cost(
                    "effective permission on the deepest node",
                    &calls,
                    kinds.len(),
                    current,
                );
            }
        }
    }
    println!(
        "note: {pairs} user and node pairs of {}, {granted} with access; no blocked edge in the snapshot",
        *COMPANY
    );
    assert!(pairs > 0);
}
