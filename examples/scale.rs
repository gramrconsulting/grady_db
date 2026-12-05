//! Loads one seeded synthetic tree into a local store with the tree indexed one of two ways,
//! closure items or path (docs/tree-index-proposal.md), and measures what loading and reading
//! it costs through the library.
//!
//! AWS_ENDPOINT_URL=... cargo run --release --example scale -- <closure|path> <load|read> <vertices>
//! Local only: the AWS Emulator (https://127.0.0.1) or DynamoDB Local (http://127.0.0.1); any
//! other endpoint is refused. Wall-clock times are the local store's, not DynamoDB's.

#[allow(dead_code)]
#[path = "../tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::time::Instant;

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::interceptors::{
    AfterDeserializationInterceptorContextRef, BeforeSerializationInterceptorContextMut,
};
use aws_sdk_dynamodb::config::{ConfigBag, Intercept, RuntimeComponents};
use aws_sdk_dynamodb::error::BoxError;
use aws_sdk_dynamodb::operation::batch_get_item::{BatchGetItemInput, BatchGetItemOutput};
use aws_sdk_dynamodb::operation::get_item::{GetItemInput, GetItemOutput};
use aws_sdk_dynamodb::operation::put_item::{PutItemInput, PutItemOutput};
use aws_sdk_dynamodb::operation::query::{QueryInput, QueryOutput};
use aws_sdk_dynamodb::operation::scan::{ScanInput, ScanOutput};
use aws_sdk_dynamodb::operation::transact_write_items::{
    TransactWriteItemsInput, TransactWriteItemsOutput,
};
use aws_sdk_dynamodb::operation::update_item::{UpdateItemInput, UpdateItemOutput};
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, ConsumedCapacity, GlobalSecondaryIndex, KeySchemaElement,
    KeyType, Projection, ProjectionType, ReturnConsumedCapacity, ScalarAttributeType, Select,
};
use grady_db::domain::{Label, Labels, Parent, PathIndex, Tree, TreeName, Trees, Value};
use grady_db::graph::Graph;
use grady_db::logic::GraphError;

// ---- Metering: every request asks for its consumed capacity; units are kept in halves ----

static REQUESTS: AtomicU64 = AtomicU64::new(0);
static READ_HALVES: AtomicU64 = AtomicU64::new(0);
static WRITE_HALVES: AtomicU64 = AtomicU64::new(0);
static PAGES: AtomicU64 = AtomicU64::new(0);
static CONFLICTS: AtomicU64 = AtomicU64::new(0);
/// DynamoDB Local misreports the table units of writes (transactions above all), so there they
/// are computed from the request: 1 per item written, 2 in a transaction, every item being
/// under 1 KB but for the ~90 chain vertices. Index units are taken as reported in both stores.
static COMPUTED_WRITES: AtomicBool = AtomicBool::new(false);

#[derive(Debug)]
struct Meter;

fn halves(c: Option<&ConsumedCapacity>) -> u64 {
    (c.and_then(|c| c.capacity_units).unwrap_or(0.0) * 2.0).round() as u64
}

impl Intercept for Meter {
    fn name(&self) -> &'static str {
        "meter"
    }

    fn modify_before_serialization(
        &self,
        context: &mut BeforeSerializationInterceptorContextMut<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        let want = Some(ReturnConsumedCapacity::Indexes);
        let input = context.input_mut();
        macro_rules! ask {
            ($($t:ty),*) => {$(
                if let Some(i) = input.downcast_mut::<$t>() {
                    i.return_consumed_capacity = want.clone();
                }
            )*};
        }
        ask!(
            QueryInput,
            GetItemInput,
            BatchGetItemInput,
            ScanInput,
            PutItemInput,
            UpdateItemInput,
            TransactWriteItemsInput
        );
        if COMPUTED_WRITES.load(Relaxed) {
            let units = if let Some(t) = input.downcast_ref::<TransactWriteItemsInput>() {
                2 * t.transact_items.as_ref().map_or(0, Vec::len) as u64
            } else if input.downcast_ref::<PutItemInput>().is_some()
                || input.downcast_ref::<UpdateItemInput>().is_some()
            {
                1
            } else {
                0
            };
            WRITE_HALVES.fetch_add(units * 2, Relaxed);
        }
        Ok(())
    }

    fn read_after_deserialization(
        &self,
        context: &AfterDeserializationInterceptorContextRef<'_>,
        _: &RuntimeComponents,
        _: &mut ConfigBag,
    ) -> Result<(), BoxError> {
        REQUESTS.fetch_add(1, Relaxed);
        let Ok(out) = context.output_or_error() else {
            return Ok(());
        };
        let sum = |all: Option<&Vec<ConsumedCapacity>>| {
            all.into_iter()
                .flatten()
                .map(|c| halves(Some(c)))
                .sum::<u64>()
        };
        if let Some(o) = out.downcast_ref::<QueryOutput>() {
            PAGES.fetch_add(1, Relaxed);
            READ_HALVES.fetch_add(halves(o.consumed_capacity.as_ref()), Relaxed);
        } else if let Some(o) = out.downcast_ref::<ScanOutput>() {
            READ_HALVES.fetch_add(halves(o.consumed_capacity.as_ref()), Relaxed);
        } else if let Some(o) = out.downcast_ref::<GetItemOutput>() {
            READ_HALVES.fetch_add(halves(o.consumed_capacity.as_ref()), Relaxed);
        } else if let Some(o) = out.downcast_ref::<BatchGetItemOutput>() {
            READ_HALVES.fetch_add(sum(o.consumed_capacity.as_ref()), Relaxed);
        } else {
            let written: Vec<&ConsumedCapacity> =
                if let Some(o) = out.downcast_ref::<PutItemOutput>() {
                    o.consumed_capacity.iter().collect()
                } else if let Some(o) = out.downcast_ref::<UpdateItemOutput>() {
                    o.consumed_capacity.iter().collect()
                } else if let Some(o) = out.downcast_ref::<TransactWriteItemsOutput>() {
                    o.consumed_capacity.iter().flatten().collect()
                } else {
                    Vec::new()
                };
            let indexes = |c: &&ConsumedCapacity| {
                let all = c.global_secondary_indexes.iter().flat_map(|m| m.values());
                (all.filter_map(|i| i.capacity_units).sum::<f64>() * 2.0).round() as u64
            };
            let spent: u64 = match COMPUTED_WRITES.load(Relaxed) {
                true => written.iter().map(indexes).sum(),
                false => written.iter().map(|c| halves(Some(c))).sum(),
            };
            WRITE_HALVES.fetch_add(spent, Relaxed);
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
struct Spent {
    requests: u64,
    read: u64,
    write: u64,
    pages: u64,
    at: Instant,
}

fn now() -> Spent {
    Spent {
        requests: REQUESTS.load(Relaxed),
        read: READ_HALVES.load(Relaxed),
        write: WRITE_HALVES.load(Relaxed),
        pages: PAGES.load(Relaxed),
        at: Instant::now(),
    }
}

fn row(layout: &str, what: &str, items: usize, from: Spent) {
    let to = now();
    println!(
        "row | {layout} | {what} | {items} items | {} requests | {} query pages | {:.1} RCU | {:.1} WCU | {} ms",
        to.requests - from.requests,
        to.pages - from.pages,
        (to.read - from.read) as f64 / 2.0,
        (to.write - from.write) as f64 / 2.0,
        from.at.elapsed().as_millis()
    );
}

// ---- The tree: seeded, the same for both layouts ----

struct Node {
    id: String,
    parent: usize,
    depth: usize,
}

const LABELS: [&str; 3] = ["site", "area", "unit"];
const CHAIN: usize = 90;

fn label(n: &Node) -> &'static str {
    LABELS[n.depth % 3]
}

/// Parents come before their children. Index 0 is the root, then the tenants (skewed in size),
/// one chain 90 deep under the first tenant and one parent with n/20 children under the second.
fn tree(n: usize) -> Vec<Node> {
    let mut seed = 0x9E37_79B9_7F4A_7C15_u64;
    let mut random = move || {
        seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = seed;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    };
    let mut nodes: Vec<Node> = Vec::with_capacity(n);
    let add = |nodes: &mut Vec<Node>, parent: usize| {
        let depth = if nodes.is_empty() {
            0
        } else {
            nodes[parent].depth + 1
        };
        nodes.push(Node {
            id: format!("v-{:08}", nodes.len()),
            parent,
            depth,
        });
        nodes.len() - 1
    };
    add(&mut nodes, 0);
    let tenants = (n / 10_000).max(3);
    let mut members: Vec<Vec<usize>> = (0..tenants).map(|_| vec![add(&mut nodes, 0)]).collect();
    let mut tip = members[0][0];
    for _ in 0..CHAIN.min(n / 10) {
        tip = add(&mut nodes, tip);
    }
    let hub = add(&mut nodes, members[1][0]);
    for _ in 0..(n / 20).max(50) {
        add(&mut nodes, hub);
    }
    while nodes.len() < n {
        let u = (random() % 1_000_000) as f64 / 1_000_000.0;
        let tenant = ((u * u) * tenants as f64) as usize;
        let parent = members[tenant][(random() % members[tenant].len() as u64) as usize];
        let child = add(&mut nodes, parent);
        if nodes[child].depth < 9 {
            members[tenant].push(child);
        }
    }
    nodes
}

fn descendants_of(nodes: &[Node], top: usize, only: Option<&str>) -> Vec<String> {
    let mut under = vec![false; nodes.len()];
    under[top] = true;
    let mut found = Vec::new();
    for (i, n) in nodes.iter().enumerate().skip(top + 1) {
        if under[n.parent] {
            under[i] = true;
            if only.is_none_or(|l| l == label(n)) {
                found.push(n.id.clone());
            }
        }
    }
    found.sort();
    found
}

fn children_of(nodes: &[Node], top: usize) -> Vec<String> {
    let mut found: Vec<String> = (nodes.iter().enumerate())
        .filter(|(i, n)| *i != 0 && n.parent == top)
        .map(|(_, n)| n.id.clone())
        .collect();
    found.sort();
    found
}

/// Runs the jobs 0..jobs on that many worker tasks.
async fn pool<F, Fut>(jobs: usize, workers: usize, f: F)
where
    F: Fn(usize) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    let (next, f) = (Arc::new(AtomicUsize::new(0)), Arc::new(f));
    let handles: Vec<_> = (0..workers)
        .map(|_| {
            let (next, f) = (next.clone(), f.clone());
            tokio::spawn(async move {
                loop {
                    let i = next.fetch_add(1, Relaxed);
                    if i >= jobs {
                        break;
                    }
                    f(i).await;
                    if (i + 1) % 100_000 == 0 {
                        println!("  .. {} done", i + 1);
                    }
                }
            })
        })
        .collect();
    for h in handles {
        h.await.unwrap();
    }
}

/// The children of each parent, level by level: a child attaches only under an attached parent,
/// and the children of one parent go one after another (they all update the parent).
fn waves(nodes: &[Node]) -> Vec<Vec<Vec<usize>>> {
    let mut by_parent: BTreeMap<(usize, usize), Vec<usize>> = BTreeMap::new();
    for (i, n) in nodes.iter().enumerate().skip(1) {
        by_parent.entry((n.depth, n.parent)).or_default().push(i);
    }
    let mut levels: Vec<Vec<Vec<usize>>> = Vec::new();
    for ((depth, _), kids) in by_parent {
        if levels.len() < depth {
            levels.push(Vec::new());
        }
        levels[depth - 1].push(kids);
    }
    levels
}

const WORKERS: usize = 64;
const EDGE: &str = "has";
const TREE: &str = "t";

// ---- The two layouts: the tree as closure items, or indexed by path ----

/// Path layout: one index partition per grandchild of the root.
const PARTITION_DEPTH: usize = 2;
const INDEXES: [(&str, &str, &str); 3] = [
    ("subtree", "#sub", "#path"),
    ("labels", "#lab", "#path"),
    ("children", "#kid", "#sib"),
];

fn graph(client: &Client, table: &str, layout: &str) -> Graph {
    let tree = Tree {
        edges: Labels::any_of([Label::parse(EDGE).unwrap()]),
        parent: Parent::Source,
    };
    let name = || TreeName::parse(TREE).unwrap();
    let graph = Graph::builder()
        .storage(grady_db::dynamodb::storage(client.clone(), table))
        .trees(Trees::from([(name(), tree)]));
    match layout {
        "path" => graph
            .path_index(PathIndex {
                tree: name(),
                partition_depth: PARTITION_DEPTH,
            })
            .build(),
        _ => graph.build(),
    }
}

/// Filler text of SCALE_PAD bytes for every vertex (default none), to size the properties.
fn pad() -> String {
    let bytes = std::env::var("SCALE_PAD").map_or(0, |b| b.parse().unwrap());
    "x".repeat(bytes)
}

fn properties(n: &Node, i: usize) -> [(&'static str, Value); 4] {
    [
        ("name", Value::Str(format!("name of {}", n.id))),
        ("kind", Value::Str(label(n).to_owned())),
        ("n", Value::Int(i as i64)),
        ("pad", Value::Str(pad())),
    ]
}

async fn load(g: Arc<Graph>, nodes: Arc<Vec<Node>>) {
    let (g1, n1) = (g.clone(), nodes.clone());
    pool(nodes.len(), WORKERS, move |i| {
        let (g, nodes) = (g1.clone(), n1.clone());
        async move {
            let n = &nodes[i];
            g.add_vertex(n.id.as_str(), label(n), properties(n, i))
                .await
                .unwrap();
        }
    })
    .await;
    for level in waves(&nodes) {
        let level = Arc::new(level);
        let (g, nodes, l) = (g.clone(), nodes.clone(), level.clone());
        pool(level.len(), WORKERS, move |p| {
            let (g, nodes, l) = (g.clone(), nodes.clone(), l.clone());
            async move {
                for &c in &l[p] {
                    let (parent, child) =
                        (nodes[nodes[c].parent].id.as_str(), nodes[c].id.as_str());
                    loop {
                        match g
                            .add_edge(parent, EDGE, child, [] as [(&str, Value); 0])
                            .await
                        {
                            Ok(()) => break,
                            Err(GraphError::Conflict) => CONFLICTS.fetch_add(1, Relaxed),
                            Err(e) => panic!("{parent} -> {child}: {e}"),
                        };
                    }
                }
            }
        })
        .await;
    }
}

fn ids(vertices: Vec<grady_db::domain::Vertex>) -> Vec<String> {
    let mut ids: Vec<String> = vertices.iter().map(|v| v.id.as_str().to_owned()).collect();
    ids.sort();
    ids
}

/// The table the library expects, with the three indexes of a path tree.
async fn create_table(client: &Client, table: &str) {
    let key = |name: &str, key_type| {
        KeySchemaElement::builder()
            .attribute_name(name)
            .key_type(key_type)
            .build()
            .unwrap()
    };
    let mut request = client
        .create_table()
        .table_name(table)
        .billing_mode(BillingMode::PayPerRequest)
        .key_schema(key("#pk", KeyType::Hash))
        .key_schema(key("#sk", KeyType::Range));
    for name in ["#pk", "#sk", "#sub", "#lab", "#kid", "#sib", "#path"] {
        request = request.attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name(name)
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        );
    }
    for (index, hash, range) in INDEXES {
        // The path is the sort key of the other two, so only children projects it.
        let mut include = vec!["#label".to_owned(), "props".to_owned()];
        if index == "children" {
            include.push("#path".to_owned());
        }
        let projection = Projection::builder()
            .projection_type(ProjectionType::Include)
            .set_non_key_attributes(Some(include))
            .build();
        request = request.global_secondary_indexes(
            GlobalSecondaryIndex::builder()
                .index_name(index)
                .key_schema(key(hash, KeyType::Hash))
                .key_schema(key(range, KeyType::Range))
                .projection(projection)
                .build()
                .unwrap(),
        );
    }
    request
        .send()
        .await
        .expect("create the table (drop it first if it exists)");
    loop {
        let described = client
            .describe_table()
            .table_name(table)
            .send()
            .await
            .unwrap();
        let t = described.table.unwrap();
        let indexes = t.global_secondary_indexes.unwrap_or_default();
        let table_active = t.table_status.is_some_and(|s| s.as_str() == "ACTIVE");
        let indexes_active = (indexes.iter()).all(|i| {
            i.index_status
                .as_ref()
                .is_some_and(|s| s.as_str() == "ACTIVE")
        });
        if table_active && indexes_active {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

// ---- Running ----

async fn count(client: &Client, table: &str, index: Option<&str>) {
    let from = now();
    let (mut items, mut key) = (0_i64, None);
    loop {
        let page = client
            .scan()
            .table_name(table)
            .set_index_name(index.map(str::to_owned))
            .select(Select::Count)
            .set_exclusive_start_key(key)
            .send()
            .await
            .unwrap();
        items += i64::from(page.count);
        key = page.last_evaluated_key;
        if key.is_none() {
            break;
        }
    }
    // No byte size: the emulator bills a counting scan per item, not per 4 KB as DynamoDB does.
    println!(
        "size | {table} {} | {items} items | counted in {} ms",
        index.unwrap_or("table"),
        from.at.elapsed().as_millis()
    );
}

/// The AWS Emulator (https, at most 1,000,000 items a table) or DynamoDB Local (http, no such
/// limit), on this machine only.
async fn local_client() -> Client {
    let endpoint = std::env::var("AWS_ENDPOINT_URL").expect("AWS_ENDPOINT_URL is not set");
    if endpoint.starts_with("https://") {
        return common::emulator_client().await;
    }
    assert!(
        endpoint.starts_with("http://127.0.0.1:"),
        "refusing to run against {endpoint}"
    );
    COMPUTED_WRITES.store(true, Relaxed);
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .load()
        .await;
    Client::new(&config)
}

#[tokio::main(flavor = "multi_thread")]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let [layout, phase, n] = [0, 1, 2].map(|i| {
        args.get(i)
            .expect("<closure|path> <load|read> <vertices>")
            .as_str()
    });
    let n: usize = n.parse().unwrap();
    let base = local_client().await;
    let client = Client::from_conf(base.config().to_builder().interceptor(Meter).build());
    let table = format!("scale-{layout}-{n}");
    let nodes = Arc::new(tree(n));
    let deepest = nodes.iter().map(|n| n.depth).max().unwrap();
    let tenants = (n / 10_000).max(3);
    println!("tree | {n} vertices, deepest {deepest}, {tenants} tenants");
    let g = Arc::new(graph(&client, &table, layout));

    if phase == "load" {
        create_table(&client, &table).await;
        let from = now();
        load(g, nodes.clone()).await;
        row(layout, "load", n, from);
        println!("conflicts | {} retried", CONFLICTS.load(Relaxed));
        if std::env::var("SCALE_COUNT").is_ok() {
            count(&client, &table, None).await;
            for (index, ..) in INDEXES {
                count(&client, &table, Some(index)).await;
            }
        }
        return;
    }

    let chain_top = 1 + tenants;
    let hub = chain_top + CHAIN.min(n / 10);
    let middle = (nodes.iter().position(|v| v.depth == 4 && v.parent > hub)).unwrap_or(1);
    let tops = [
        ("the root", 0),
        ("the largest tenant", 1),
        ("the second tenant", 2),
        ("a parent with n/20 children", hub),
        ("a vertex at depth 4", middle),
        ("the top of the 90-deep chain", chain_top),
    ];
    for (what, top) in tops {
        let id = nodes[top].id.as_str();
        for only in [None, Some("unit")] {
            let wanted = descendants_of(&nodes, top, only);
            let name = format!(
                "descendants of {what}{}",
                only.map_or(String::new(), |l| format!(", label {l}"))
            );
            let from = now();
            let l = only.map(|l| Label::parse(l).unwrap());
            let found = ids(g
                .v_unchecked([id])
                .descendants(TREE, l)
                .vertices()
                .await
                .unwrap());
            row(layout, &name, found.len(), from);
            assert!(
                found == wanted,
                "{name}: {} found, {} wanted",
                found.len(),
                wanted.len()
            );
        }
        let wanted = children_of(&nodes, top);
        let from = now();
        let found = match layout {
            "path" => g.v_unchecked([id]).children(TREE, None).vertices().await,
            _ => g.v_unchecked([id]).out(EDGE).vertices().await,
        };
        let found = ids(found.unwrap());
        row(layout, &format!("children of {what}"), found.len(), from);
        assert!(
            found == wanted,
            "children of {what}: {} found, {} wanted",
            found.len(),
            wanted.len()
        );
    }

    let deep = nodes
        .iter()
        .rposition(|v| v.depth == deepest.min(9))
        .unwrap();
    let from = now();
    let renamed = [("name", Some(Value::Str("renamed".into())))];
    g.update_vertex(nodes[deep].id.as_str(), renamed)
        .await
        .unwrap();
    row(
        layout,
        &format!("rename a vertex at depth {}", nodes[deep].depth),
        1,
        from,
    );
}
