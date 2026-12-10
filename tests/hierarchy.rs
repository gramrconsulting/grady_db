//! One company of the GramrEMS hierarchy table, imported as a graph into the AWS Emulator.
//! Each test checks a traversal against the answer the current single-table design gives,
//! computed from the snapshot's items with that design's access pattern, or by brute force.
//! Export the snapshot first with emulator/export-hierarchy.sh, then run
//! emulator/test.sh --test hierarchy; RUST_TEST_NOCAPTURE=1 in front shows the cost table.

use std::cell::Cell;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::types::AttributeValue;
use aws_smithy_json::deserialize::{json_token_iter, token::expect_document};
use aws_smithy_types::Document;
use futures_util::{StreamExt, stream};
use grady_db::domain::Order;
use grady_db::domain::{
    Edge, Float, IndexKind, Indexes, Label, Parent, Properties, PropertyKey, Tree, TreeName, Trees,
    Value, Vertex, VertexId,
};
use grady_db::dynamodb::{
    self, get_vertices, next_ordinal, put_edge, put_vertex, query_edges, reindex_edges,
};
use grady_db::graph::anon::*;
use grady_db::graph::{Branches, Graph as Handle, Port, Storage, Sub, between, gte};
use grady_db::keys;
use grady_db::logic::{GraphError, add_edge_indexed, add_vertex};
use grady_db::traversal::{Element, Labels, OnVertex};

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

/// A source id as a vertex id in this run's namespace, as it is: the library's keys escape it.
fn vid(source: &str) -> VertexId {
    VertexId::parse(&format!("{}-{source}", *NAMESPACE)).unwrap()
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
    Trees::parse([
        (
            nodes(),
            Tree {
                edges: has,
                parent: Parent::Source,
                partition_depth: 0,
                edge_labels: Labels::none(),
            },
        ),
        (
            meters(),
            Tree {
                edges: Labels::from(label("sub_meter_of")),
                parent: Parent::Target,
                partition_depth: 0,
                edge_labels: Labels::none(),
            },
        ),
    ])
    .unwrap()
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

/// An attribute as a value: a number as an integer when its text is one, else as a float
/// (DynamoDB numbers carry no type, and store 1.0 as 1), lists and maps throughout; `None` for
/// a null, which has no value kind, so a null map entry is left out (the snapshot's only nulls).
fn value(attribute: &AttributeValue) -> Option<Value> {
    match attribute {
        AttributeValue::S(s) => Some(Value::Str(s.clone())),
        AttributeValue::N(n) => match n.parse() {
            Ok(i) => Some(Value::Int(i)),
            Err(_) => Some(Value::Float(Float::parse(n.parse().ok()?).ok()?)),
        },
        AttributeValue::Bool(b) => Some(Value::Bool(*b)),
        AttributeValue::L(items) => items
            .iter()
            .map(value)
            .collect::<Option<_>>()
            .map(Value::List),
        AttributeValue::M(entries) => (entries.iter())
            .filter(|(_, v)| !v.is_null())
            .map(|(k, v)| Some((k.clone(), value(v)?)))
            .collect::<Option<_>>()
            .map(Value::Map),
        _ => None,
    }
}

/// Layout attributes of a source row: storage keys and `type`, not data.
const LAYOUT: [&str; 5] = ["pk", "sk", "gsi1pk", "gsi1sk", "type"];

/// The item's attributes as they are, layout and `leave_out` aside.
fn properties(item: &Item, leave_out: &[&str]) -> Properties {
    (item.iter())
        .filter(|(k, _)| !LAYOUT.contains(&k.as_str()) && !leave_out.contains(&k.as_str()))
        .filter_map(|(k, v)| Some((key(k), value(v)?)))
        .collect()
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
    let name = item.get("name").and_then(value);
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
                let slot = item.get("slot").and_then(value);
                let props = slot.map(|s| (key("slot"), s)).into_iter().collect();
                graph.edges.push((edge(&node, verb, &child), props));
                sensors.push(child);
            } else if verb.starts_with("has_") {
                graph.edges.push((edge(&node, verb, &child), named(item)));
                nodes.push(child);
            } else if verb == "formula" {
                let formula = format!("{node}#{item_sk}");
                graph.vertices.push(Vertex {
                    id: vid(&formula),
                    label: label("formula"),
                    properties: properties(item, &[]),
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
        let trees = trees();
        let found = trees.iter().find(|(_, t)| t.edges.contains(&e.label));
        found.map(|(name, tree)| (name.clone(), tree.clone()))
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
    members: Cell<usize>,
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
    let trees = &trees();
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
                        get_vertices(client, TABLE, keys, keys::Read::Strong)
                    };
                    let size = Cell::new((0, 0, 0));
                    let write = |w: keys::EdgeWrite| {
                        let members = w.attach.len();
                        size.set((2 + w.degree.len() + members, 2 + members, members));
                        put_edge(client, TABLE, w)
                    };
                    let edges = |k| query_edges(client, TABLE, k, keys::Read::Strong);
                    let reindex = |w| reindex_edges(client, TABLE, w);
                    let next = |k| {
                        bump(&writes.calls);
                        next_ordinal(client, TABLE, k)
                    };
                    let added =
                        add_edge_indexed(edge, props, trees, read, edges, write, reindex, next);
                    match added.await {
                        Err(GraphError::Conflict) => bump(conflicts),
                        Err(e) => return Err(e),
                        Ok(()) => {
                            let (operations, items, members) = size.get();
                            add(&writes.operations, operations);
                            add(&writes.items, items);
                            add(&writes.members, members);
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
    let (operations, items, members) = (
        writes.operations.get(),
        writes.items.get(),
        writes.members.get(),
    );
    let per = |n: usize| n as f64 / graph.sources as f64;
    println!(
        "import of {}: {} source items as {} vertices and {} edges; {} storage calls ({} of them \
         tree reads; {} edge writes cancelled by a conflict and retried); {operations} \
         transaction operations ({:.2} per source item), {items} items written ({:.2} per \
         source item), {members} of them membership items; without trees {} operations ({:.2}) \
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
        operations - members,
        per(operations - members),
        items - members,
        per(items - members),
        graph.skipped
    );
    Imported {
        vertices: graph.vertices.len(),
        edges: graph.edges.len(),
    }
}

// ---- Running traversals, counting storage calls ----

/// A storage call count, shared with the storage closures.
#[derive(Default)]
struct Count(AtomicUsize);

impl Count {
    fn get(&self) -> usize {
        self.0.load(SeqCst)
    }

    fn bump(&self) {
        self.0.fetch_add(1, SeqCst);
    }
}

#[derive(Default)]
struct Calls {
    edges: Count,
    gets: Count,
    edge_gets: Count,
    starts: Count,
}

fn bump(count: &Cell<usize>) {
    count.set(count.get() + 1);
}

/// `port`, counting each call in `count`.
fn counted<In: 'static, Out: 'static>(
    port: Port<In, Out>,
    count: Arc<Calls>,
    which: fn(&Calls) -> &Count,
) -> Port<In, Out> {
    Box::new(move |input| {
        which(&count).bump();
        port(input)
    })
}

/// A graph handle on the emulator table with the import's declarations, counting the reads of
/// its traversals in `calls`.
fn graph(client: &Client, calls: &Arc<Calls>) -> Handle {
    let s = dynamodb::storage(client.clone(), TABLE);
    let storage = Storage {
        query_edges: counted(s.query_edges, calls.clone(), |c| &c.edges),
        get_vertices: counted(s.get_vertices, calls.clone(), |c| &c.gets),
        get_edges: counted(s.get_edges, calls.clone(), |c| &c.edge_gets),
        query_prefix: counted(s.query_prefix, calls.clone(), |c| &c.starts),
        query_range: counted(s.query_range, calls.clone(), |c| &c.starts),
        query_index: counted(s.query_index, calls.clone(), |c| &c.starts),
        ..s
    };
    let g = Handle::builder().storage(storage);
    g.indexes(indexes()).trees(trees()).build()
}

/// One row of the cost table (shown with --nocapture): the query, the library's storage calls,
/// the items it returned, and the DynamoDB requests the current design needs.
fn cost(query: &str, calls: &Calls, items: usize, current: &str) {
    let (e, g, s) = (calls.edges.get(), calls.gets.get(), calls.starts.get());
    let b = calls.edge_gets.get();
    let total = e + g + b + s;
    println!(
        "cost | {query} | {total} ({e} edge queries, {g} vertex batches, {b} edge batches, \
         {s} index queries) | {items} | {current}"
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

    let calls = Arc::default();
    let g = graph(client, &calls);
    // Visit once: each vertex is queried once in all; the walk ends when nothing new is reached.
    let all = g
        .v_unchecked([vid(company)])
        .emit()
        .repeat(|b| b.both(None));
    let ids = all.visit_once().times(50).ids().await.unwrap();
    let walked = || g.v_unchecked(ids.clone());
    let vertices = walked().group_count_by_label().await.unwrap();
    let edges = walked().out_e(None).group_count_by_label().await.unwrap();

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

    let (all, typed) = (Arc::default(), Arc::default());
    let g = graph(client, &all);
    let every = g.v_unchecked([vid(&parent)]).out(tree());
    let every = sorted(every.ids().await.unwrap());
    let g = graph(client, &typed);
    let of_type = g.v_unchecked([vid(&parent)]).out(verb.as_str());
    let of_type = sorted(of_type.ids().await.unwrap());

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
/// descendants are taken from the node tree, sensors left out, then they hold the nodes the
/// current design's per-level GSI queries on the path prefix find; with the node itself in a
/// union, the inner node comes too.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn subtrees_match_the_level_partition_queries() {
    imported();
    let client = &emulator_client().await;
    let company = COMPANY.clone();
    let sensor = || has_label("sensor");
    let inner: Vec<String> = subtree(&company);
    let inner = most(&inner, |n| subtree(n).len());
    for (what, node) in [
        ("subtree of the company", company),
        ("subtree of an inner node", inner.clone()),
    ] {
        let calls = Arc::default();
        let g = graph(client, &calls);
        let walk = g.v_unchecked([vid(&node)]);
        let found = walk.descendants(nodes(), None).not(sensor()).ids().await;
        let found = sorted(found.unwrap());
        assert_eq!(found, vids(subtree(&node)), "{what}");
        let current = format!("{} GSI Queries, one per level below", 9 - level(&node));
        cost(what, &calls, found.len(), &current);
    }

    // The identity branch returns the start too: the node and its subtree in one traversal.
    let calls = Arc::default();
    let g = graph(client, &calls);
    let walk = g
        .v_unchecked([vid(&inner)])
        .union(|u| u.branch(|b| b).branch(|b| b.descendants(nodes(), None)))
        .not(sensor());
    let found = sorted(walk.ids().await.unwrap());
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

/// Given the company and its ancestor chain imported with the node tree, when the deepest node's
/// ancestors in it are taken, then they are the nodes the current design reads off the node's
/// materialized path, from its parent up to the root.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn ancestors_match_the_materialized_path() {
    imported();
    let client = &emulator_client().await;
    let deepest = most(&company_nodes(), level);
    let expected = vids(ancestors(&deepest));

    let calls = Arc::default();
    let g = graph(client, &calls);
    let walk = g.v_unchecked([vid(&deepest)]);
    let found = sorted(walk.ancestors(nodes()).ids().await.unwrap());

    assert_eq!(found, expected);
    assert!(!found.is_empty());
    cost(
        "ancestors of the deepest node",
        &calls,
        found.len(),
        "1 GetItem (path on the row)",
    );
}

/// Given the company, when the active sensors under the inner node with the most of them are
/// taken as its sensor descendants in the node tree, then they are those the current design's
/// company sensor partition holds under the node's path.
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

    let calls = Arc::default();
    let g = graph(client, &calls);
    let below = g.v_unchecked([vid(&node)]);
    let found = sorted(below.descendants(nodes(), "sensor").ids().await.unwrap());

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
/// the company and of its ancestors in the node tree are gathered and told apart by kind, then
/// they come from the users the current design's reverse user-edge keys list for a node on the
/// company's path, as a grant on an ancestor applies to everything below it.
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
    let calls = Arc::default();
    let g = graph(client, &calls);
    let grants = g
        .v_unchecked([vid(company)])
        .union(|u| u.branch(|b| b).branch(|b| b.ancestors(nodes())))
        .in_e(Labels::all().only(ACCESS.map(label)));
    let grants = grants.edges().await.unwrap();
    // The company's read (its ancestors), then one query per node on the path.
    let spent = (calls.edges.get(), calls.gets.get(), calls.edge_gets.get());
    assert_eq!(spent, (on_path.len(), 1, 0));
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

    let (by_name, by_level) = (Arc::default(), Arc::default());
    let g = graph(client, &by_name);
    let lookup = g.v_has(key("name"), name);
    let found_named = sorted(lookup.ids().await.unwrap());
    let g = graph(client, &by_level);
    let range = g.v_has_where(key("level"), between(3, 5));
    let found_levels = sorted(range.ids().await.unwrap());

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

    let (by_formula, by_node) = (Arc::default(), Arc::default());
    let g = graph(client, &by_formula);
    let back = g.v_unchecked([vid(&sensor)]).in_("references");
    let found_formulas = sorted(back.ids().await.unwrap());
    let g = graph(client, &by_node);
    let owners = g
        .v_unchecked([vid(&sensor)])
        .in_("references")
        .in_("has_formula");
    let found_nodes = sorted(owners.ids().await.unwrap());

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
/// most users moves to its ancestors in the node tree, then the incoming grants there come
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

    let calls = Arc::default();
    let g = graph(client, &calls);
    let users = g
        .v_unchecked([vid(&sensor)])
        .ancestors(nodes())
        .in_(Labels::all().only(GRANTS.map(label)));
    let found = users.ids().await.unwrap();
    // The sensor's read (its ancestors), then one query per node on its path.
    let above = sensors
        .iter()
        .find(|s| pk(s) == sensor)
        .map(|s| path(s))
        .unwrap();
    let spent = (calls.edges.get(), calls.gets.get(), calls.edge_gets.get());
    assert_eq!(spent, (above.split('|').count() - 1, 1, 0));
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

/// Given the deepest sensor, when its ancestors in the node tree from the company's level down
/// are ordered by level, deepest first, then they are its node and each ancestor up to the
/// company, as its materialized path lists them in reverse.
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
    // The last segment is the sensor itself.
    let above = &segments[from..segments.len() - 1];
    let expected: Vec<VertexId> = above.iter().rev().map(|s| vid(s)).collect();

    let calls = Arc::default();
    let g = graph(client, &calls);
    let walk = g
        .v_unchecked([vid(&sensor)])
        .ancestors(nodes())
        .has(key("level"), gte(level(&COMPANY)))
        .order(key("level"), Order::Desc);
    let found = walk.ids().await.unwrap();

    // After order, the result order is specified: no sorting here.
    assert_eq!(found, expected);
    cost(
        "path from a sensor to the company",
        &calls,
        found.len() + 1,
        "1 Query (path on the sensor row)",
    );
}

/// Given the company's sub-meter links, when the main meter with the most direct sub-meters
/// takes its descendants in the meters tree, then they are every sensor whose chain of
/// sub_meter_of leads to it.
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

    let calls = Arc::default();
    let g = graph(client, &calls);
    let walk = g.v_unchecked([vid(&main)]);
    let found = sorted(walk.descendants(meters(), None).ids().await.unwrap());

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

    let calls = Arc::default();
    let g = graph(client, &calls);
    let first = g
        .v_unchecked([vid(&node)])
        .out("has_sensor")
        .order(key("name"), Order::Asc)
        .limit(3);
    let found = first.values(key("name")).await.unwrap();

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

/// Given the company, when each of its sensors in the node tree moves to its nearest ancestor
/// that is no sensor, its node, and the arrivals are counted per node, then the 3 nodes with the
/// most sensors (ties to the smaller id) are those owning the most of the company's sensor
/// partition by their materialized paths.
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

    let calls = Arc::default();
    let node = |b: Sub| b.not(has_label("sensor"));
    let g = graph(client, &calls);
    let arrivals = g
        .v_unchecked([vid(&COMPANY)])
        .descendants(nodes(), "sensor")
        .nearest(nodes(), node);
    let counts = arrivals.group_count().await.unwrap();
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

/// Given the users with access edges onto the company or its ancestors, when for each of them
/// and each company node a block from the user on the node or an ancestor is ruled out by not
/// over the node and its ancestors in the node tree, and the user's grants are taken on the
/// nearest of the node and its ancestors holding any, all read by key, then their kinds are
/// the access kinds the current design's effective-permission rule gives, with no choice left
/// to the client, in 3 storage calls (the snapshot has no blocked edge, which would end it
/// after 2).
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn effective_permissions_match_the_nearest_grant_rule() {
    imported();
    let client = &emulator_client().await;
    let nodes_above = ancestors(&COMPANY).into_iter().chain(company_nodes());
    let users: BTreeSet<String> = nodes_above
        .flat_map(|n| REVERSE.map(|(_, r)| with_access(&n, r)).concat())
        .collect();
    let deepest = most(&company_nodes(), level);
    let (mut pairs, mut granted, mut measured) = (0, 0, false);
    for user in &users {
        let who = || [vid(user)];
        let chain =
            |u: Branches<OnVertex, OnVertex>| u.branch(|b| b).branch(|b| b.ancestors(nodes()));
        for node in company_nodes() {
            let calls = Arc::default();
            let g = graph(client, &calls);
            let access = g
                .v_unchecked([vid(&node)])
                .not(union(chain).in_e_from(["blocked"], who()))
                .nearest(nodes(), |b| b.in_e_from(GRANTS, who()))
                .in_e_from(GRANTS, who());
            let found = access.edges().await.unwrap();
            // The node's read (its ancestors), the blocks and the grants on its whole path:
            // two batches, as a path holds far fewer than 100 keys; the last hop was read.
            let spent = (calls.edges.get(), calls.gets.get(), calls.edge_gets.get());
            assert_eq!(spent, (0, 1, 2), "{user} on {node}");
            let kinds: BTreeSet<String> = (found.iter())
                .map(|grant| grant.edge.label.as_str().to_owned())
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

/// Whether a value read back equals a source attribute: numbers by value (an integral text as
/// an integer, any other as a float), lists and maps throughout, a null map entry as no entry.
fn same(attribute: &AttributeValue, value: &Value) -> bool {
    match (attribute, value) {
        (AttributeValue::S(s), Value::Str(v)) => s == v,
        (AttributeValue::Bool(b), Value::Bool(v)) => b == v,
        (AttributeValue::N(n), Value::Int(i)) => n.parse::<i64>() == Ok(*i),
        (AttributeValue::N(n), Value::Float(f)) => {
            n.parse::<i64>().is_err() && n.parse::<f64>() == Ok(f.get())
        }
        (AttributeValue::L(l), Value::List(v)) => {
            l.len() == v.len() && l.iter().zip(v).all(|(a, b)| same(a, b))
        }
        (AttributeValue::M(m), Value::Map(v)) => {
            let m: Vec<_> = m.iter().filter(|(_, a)| !a.is_null()).collect();
            m.len() == v.len() && m.iter().all(|(k, a)| v.get(*k).is_some_and(|b| same(a, b)))
        }
        _ => false,
    }
}

/// How many null map entries an attribute holds, nested ones included.
fn nulls(attribute: &AttributeValue) -> usize {
    match attribute {
        AttributeValue::Null(_) => 1,
        AttributeValue::L(items) => items.iter().map(nulls).sum(),
        AttributeValue::M(entries) => entries.values().map(nulls).sum(),
        _ => 0,
    }
}

/// How many floats a value holds, nested ones included.
fn floats(value: &Value) -> usize {
    match value {
        Value::Float(_) => 1,
        Value::List(items) => items.iter().map(floats).sum(),
        Value::Map(entries) => entries.values().map(floats).sum(),
        _ => 0,
    }
}

/// Given the company imported, when every imported node, sensor, formula and user is read back,
/// then it carries each attribute of its source row, layout aside, with an equal value (numbers
/// by value, lists and maps throughout, null map entries left out), and nothing more but a
/// node's `level`; a node's `label` is its vertex label.
#[tokio::test]
#[ignore = "needs the AWS Emulator and the snapshot: run emulator/test.sh --test hierarchy"]
async fn imported_vertices_carry_their_source_attributes() {
    imported();
    let client = &emulator_client().await;
    let nodes: Vec<String> = ancestors(&COMPANY)
        .into_iter()
        .chain(company_nodes())
        .collect();
    let mut rows: Vec<(String, &Item, bool)> = (nodes.iter())
        .map(|n| (n.clone(), get_item(n), true))
        .collect();
    rows.extend(
        sensors_under(&COMPANY)
            .into_iter()
            .map(|s| (pk(s), s, false)),
    );
    let formula_id = |f: &Item| format!("{}#{}", pk(f), sk(f));
    rows.extend(formulas().into_iter().map(|f| (formula_id(f), f, false)));
    let users: BTreeSet<String> = (nodes.iter())
        .flat_map(|n| REVERSE.map(|(_, r)| with_access(n, r)).concat())
        .collect();
    rows.extend(users.iter().map(|u| (u.clone(), get_item(u), false)));

    let calls = Arc::default();
    let g = graph(client, &calls);
    let read = g.v_unchecked(rows.iter().map(|(id, ..)| vid(id)));
    let found = read.vertices().await.unwrap();
    let found: HashMap<VertexId, Vertex> = found.into_iter().map(|v| (v.id.clone(), v)).collect();
    let (mut attributes, mut nested, mut floating, mut left_out) = (0, 0, 0, 0);
    for (id, row, node) in &rows {
        let vertex = &found[&vid(id)];
        let unspaced = |k: &PropertyKey| k.as_str()[NAMESPACE.len() + 1..].to_owned();
        let mut stored: BTreeMap<String, &Value> = (vertex.properties.iter())
            .map(|(k, v)| (unspaced(k), v))
            .collect();
        let mut source: BTreeMap<&str, &AttributeValue> = (row.iter())
            .filter(|(k, _)| !LAYOUT.contains(&k.as_str()))
            .map(|(k, v)| (k.as_str(), v))
            .collect();
        if *node {
            assert_eq!(stored.remove("level"), Some(&Value::Int(level(id))), "{id}");
            let named = source.remove("label").map(|l| l.as_s().unwrap().as_str());
            assert_eq!(vertex.label.as_str(), named.unwrap_or("node"), "{id}");
        }
        let keys = |m: Vec<&str>| m.into_iter().map(str::to_owned).collect::<Vec<_>>();
        assert_eq!(
            keys(stored.keys().map(String::as_str).collect()),
            keys(source.keys().copied().collect()),
            "{id}"
        );
        for (k, attribute) in source {
            let value = stored[k];
            assert!(
                same(attribute, value),
                "{id} {k}: {attribute:?} read back as {value:?}"
            );
            attributes += 1;
            nested += usize::from(matches!(value, Value::List(_) | Value::Map(_)));
            floating += floats(value);
            left_out += nulls(attribute);
        }
    }
    println!(
        "note: {} vertices of {} carry their {attributes} source attributes, {nested} of them \
         lists or maps, holding {floating} floats; {left_out} null map entries left out",
        rows.len(),
        *COMPANY
    );
    assert_eq!(found.len(), rows.len());
    let current = "per kind: level partitions, sensor and formula queries, a GetItem per user";
    cost(
        "every imported vertex with its attributes",
        &calls,
        found.len(),
        current,
    );
}
