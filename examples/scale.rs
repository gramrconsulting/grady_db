//! Loads one seeded synthetic tree into the local emulator in one of two layouts and measures
//! what loading and reading it costs: today's closure index (through the library) or an
//! ordinal-path key on two GSIs (a raw-SDK prototype, see docs/tree-index-proposal.md).
//!
//! AWS_ENDPOINT_URL=... cargo run --release --example scale -- <closure|path> <load|read> <vertices>
//! Local only: the AWS Emulator (https://127.0.0.1) or DynamoDB Local (http://127.0.0.1); any
//! other endpoint is refused. Wall-clock times are the local store's, not DynamoDB's.

#[allow(dead_code)]
#[path = "../tests/common/mod.rs"]
mod common;

use std::collections::{BTreeMap, HashMap};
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
    AttributeDefinition, AttributeValue, BillingMode, ConsumedCapacity, GlobalSecondaryIndex,
    KeySchemaElement, KeyType, KeysAndAttributes, Projection, ProjectionType, Put,
    ReturnConsumedCapacity, ScalarAttributeType, Select, TransactWriteItem, Update,
};
use grady_db::domain::{Label, Labels, Parent, Tree, TreeName, Trees, Value};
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

// ---- Layout 1: the library as it is (closure items) ----

fn graph(client: &Client, table: &str) -> Graph {
    let tree = Tree {
        edges: Labels::any_of([Label::parse(EDGE).unwrap()]),
        parent: Parent::Source,
    };
    Graph::builder()
        .storage(grady_db::dynamodb::storage(client.clone(), table))
        .trees(Trees::from([(TreeName::parse(TREE).unwrap(), tree)]))
        .build()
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

async fn load_closure(client: &Client, table: &str, nodes: Arc<Vec<Node>>) {
    let g = Arc::new(graph(client, table));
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

// ---- Layout 2: ordinal paths on two GSIs (prototype) ----
//
// Vertex item as today plus: up (ancestor ids), kids, nxt (the next child ordinal, never reused),
// g1pk = T#<path of its ancestor at PARTITION_DEPTH, or its own above that>, g1sk = its path,
// g2pk = K#<parent>, g2sk = <label>#<id>. A path is one component per level: the child's
// ordinal in base 36, led by its digit count, so no path is a prefix of a sibling's.

const PARTITION_DEPTH: usize = 2;
const SUBTREE: &str = "subtree";
const CHILDREN: &str = "children";

fn s(text: impl Into<String>) -> AttributeValue {
    AttributeValue::S(text.into())
}

fn component(mut ordinal: u64) -> String {
    let mut digits = Vec::new();
    loop {
        digits.push(std::char::from_digit((ordinal % 36) as u32, 36).unwrap());
        ordinal /= 36;
        if ordinal == 0 {
            break;
        }
    }
    let digits: String = digits.iter().rev().collect();
    format!("{}{digits}", digits.len())
}

fn depth_of(path: &str) -> usize {
    let (mut depth, mut rest) = (0, path);
    while let Some(len) = rest.chars().next().and_then(|c| c.to_digit(10)) {
        rest = &rest[1 + len as usize..];
        depth += 1;
    }
    depth
}

type Item = HashMap<String, AttributeValue>;

fn text<'a>(item: &'a Item, name: &str) -> &'a str {
    item.get(name)
        .and_then(|v| v.as_s().ok())
        .map_or("", String::as_str)
}

fn vertex_key(id: &str) -> Item {
    HashMap::from([
        ("pk".to_owned(), s(format!("V#{id}"))),
        ("sk".to_owned(), s("V")),
    ])
}

async fn create_table(client: &Client, table: &str, indexed: bool) {
    let attribute = |name: &str| {
        AttributeDefinition::builder()
            .attribute_name(name)
            .attribute_type(ScalarAttributeType::S)
            .build()
            .unwrap()
    };
    let schema = |hash: &str, range: &str| {
        [(hash, KeyType::Hash), (range, KeyType::Range)]
            .map(|(n, t)| {
                KeySchemaElement::builder()
                    .attribute_name(n)
                    .key_type(t)
                    .build()
                    .unwrap()
            })
            .to_vec()
    };
    let mut request = client
        .create_table()
        .table_name(table)
        .billing_mode(BillingMode::PayPerRequest)
        .attribute_definitions(attribute("pk"))
        .attribute_definitions(attribute("sk"))
        .set_key_schema(Some(schema("pk", "sk")));
    if indexed {
        for (name, hash, range) in [(SUBTREE, "g1pk", "g1sk"), (CHILDREN, "g2pk", "g2sk")] {
            let mut include = vec!["label".to_owned(), "props".to_owned()];
            if name == CHILDREN {
                include.push("g1sk".to_owned());
            }
            let projection = Projection::builder()
                .projection_type(ProjectionType::Include)
                .set_non_key_attributes(Some(include))
                .build();
            request = request
                .attribute_definitions(attribute(hash))
                .attribute_definitions(attribute(range))
                .global_secondary_indexes(
                    GlobalSecondaryIndex::builder()
                        .index_name(name)
                        .set_key_schema(Some(schema(hash, range)))
                        .projection(projection)
                        .build()
                        .unwrap(),
                );
        }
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

/// Attaches the child under the parent, paying what the library's add_edge pays (a strong read
/// of both, both edge items, both degrees, the guards) but no closure item.
async fn attach_path(client: &Client, table: &str, parent: &str, child: &str) {
    loop {
        let keys = KeysAndAttributes::builder()
            .keys(vertex_key(parent))
            .keys(vertex_key(child))
            .consistent_read(true)
            .build()
            .unwrap();
        let read = (client
            .batch_get_item()
            .request_items(table, keys)
            .send()
            .await
            .unwrap())
        .responses
        .and_then(|mut r| r.remove(table))
        .unwrap();
        let of = |id: &str| {
            read.iter()
                .find(|i| text(i, "pk") == format!("V#{id}"))
                .unwrap()
        };
        let (p, c) = (of(parent), of(child));
        let ordinal: u64 =
            (p.get("nxt").and_then(|n| n.as_n().ok())).map_or(0, |n| n.parse().unwrap());
        let path = format!("{}{}", text(p, "g1sk"), component(ordinal));
        let partition = match depth_of(&path) <= PARTITION_DEPTH {
            true => format!("T#{path}"),
            false => text(p, "g1pk").to_owned(),
        };
        let up = match text(p, "up") {
            "" => parent.to_owned(),
            above => format!("{above}#{parent}"),
        };
        let child_update = Update::builder()
            .table_name(table)
            .set_key(Some(vertex_key(child)))
            .update_expression("SET up = :up, g1pk = :g1pk, g1sk = :g1sk, g2pk = :g2pk, g2sk = :g2sk ADD degree :one")
            .condition_expression("attribute_not_exists(up) AND attribute_not_exists(kids) AND label = :label")
            .expression_attribute_values(":up", s(up))
            .expression_attribute_values(":g1pk", s(partition))
            .expression_attribute_values(":g1sk", s(path))
            .expression_attribute_values(":g2pk", s(format!("K#{parent}")))
            .expression_attribute_values(":g2sk", s(format!("{}#{child}", text(c, "label"))))
            .expression_attribute_values(":label", s(text(c, "label")))
            .expression_attribute_values(":one", AttributeValue::N("1".into()))
            .build()
            .unwrap();
        let mut parent_update = Update::builder()
            .table_name(table)
            .set_key(Some(vertex_key(parent)))
            .update_expression("ADD degree :one, kids :one, nxt :one")
            .expression_attribute_values(":one", AttributeValue::N("1".into()));
        parent_update = match ordinal {
            0 => parent_update
                .condition_expression("attribute_exists(pk) AND attribute_not_exists(nxt)"),
            n => parent_update
                .condition_expression("nxt = :read")
                .expression_attribute_values(":read", AttributeValue::N(n.to_string())),
        };
        let edge = |pk: String, sk: String| {
            let put = Put::builder()
                .table_name(table)
                .item("pk", s(pk))
                .item("sk", s(sk))
                .item("props", AttributeValue::M(HashMap::new()))
                .condition_expression("attribute_not_exists(pk)")
                .build()
                .unwrap();
            TransactWriteItem::builder().put(put).build()
        };
        let written = client
            .transact_write_items()
            .transact_items(TransactWriteItem::builder().update(child_update).build())
            .transact_items(
                TransactWriteItem::builder()
                    .update(parent_update.build().unwrap())
                    .build(),
            )
            .transact_items(edge(format!("V#{parent}"), format!("O#{EDGE}#{child}")))
            .transact_items(edge(format!("V#{child}"), format!("I#{EDGE}#{parent}")))
            .send()
            .await;
        match written {
            Ok(_) => return,
            Err(e)
                if e.as_service_error()
                    .is_some_and(|e| e.is_transaction_canceled_exception()) =>
            {
                CONFLICTS.fetch_add(1, Relaxed);
            }
            Err(e) => panic!("{parent} -> {child}: {e:?}"),
        }
    }
}

async fn load_path(client: &Client, table: &str, nodes: Arc<Vec<Node>>) {
    let (c, t, n1) = (client.clone(), table.to_owned(), nodes.clone());
    pool(nodes.len(), WORKERS, move |i| {
        let (c, t, nodes) = (c.clone(), t.clone(), n1.clone());
        async move {
            let n = &nodes[i];
            let props = HashMap::from([
                ("name".to_owned(), s(format!("name of {}", n.id))),
                ("kind".to_owned(), s(label(n))),
                ("n".to_owned(), AttributeValue::N(i.to_string())),
                ("pad".to_owned(), s(pad())),
            ]);
            c.put_item()
                .table_name(&*t)
                .set_item(Some(vertex_key(&n.id)))
                .item("label", s(label(n)))
                .item("props", AttributeValue::M(props))
                .item("degree", AttributeValue::N("0".into()))
                .item("revision", AttributeValue::N("0".into()))
                .condition_expression("attribute_not_exists(pk)")
                .send()
                .await
                .unwrap();
        }
    })
    .await;
    for level in waves(&nodes) {
        let level = Arc::new(level);
        let (c, t, nodes, l) = (
            client.clone(),
            table.to_owned(),
            nodes.clone(),
            level.clone(),
        );
        pool(level.len(), WORKERS, move |p| {
            let (c, t, nodes, l) = (c.clone(), t.clone(), nodes.clone(), l.clone());
            async move {
                for &child in &l[p] {
                    attach_path(&c, &t, &nodes[nodes[child].parent].id, &nodes[child].id).await;
                }
            }
        })
        .await;
    }
}

/// Every page of an index query, as items.
async fn query_index(
    client: &Client,
    table: &str,
    index: &str,
    pk: String,
    prefix: Option<String>,
    only: Option<&str>,
) -> Vec<Item> {
    let (hash, range) = if index == SUBTREE {
        ("g1pk", "g1sk")
    } else {
        ("g2pk", "g2sk")
    };
    let mut query = client
        .query()
        .table_name(table)
        .index_name(index)
        .expression_attribute_values(":pk", s(pk));
    query = match prefix {
        Some(p) => query
            .key_condition_expression(format!("{hash} = :pk AND begins_with({range}, :p)"))
            .expression_attribute_values(":p", s(p)),
        None => query.key_condition_expression(format!("{hash} = :pk")),
    };
    if let Some(l) = only {
        query = query
            .filter_expression("label = :l")
            .expression_attribute_values(":l", s(l));
    }
    let pages: Vec<_> = query.into_paginator().items().send().collect().await;
    pages.into_iter().map(Result::unwrap).collect()
}

fn id_of(item: &Item) -> String {
    text(item, "pk")["V#".len()..].to_owned()
}

/// The descendants with label and properties: one range query at or below the partition depth;
/// above it, the children index down to that depth, then each partition whole.
async fn descendants_path(
    client: &Client,
    table: &str,
    top: &str,
    only: Option<&str>,
) -> Vec<String> {
    let got = client
        .get_item()
        .table_name(table)
        .set_key(Some(vertex_key(top)))
        .send()
        .await;
    let start = got.unwrap().item.unwrap();
    let path = text(&start, "g1sk").to_owned();
    let mut found: Vec<String> = Vec::new();
    if depth_of(&path) >= PARTITION_DEPTH {
        let pk = text(&start, "g1pk").to_owned();
        let items = query_index(client, table, SUBTREE, pk, Some(path.clone()), only).await;
        found.extend(items.iter().filter(|i| text(i, "g1sk") != path).map(id_of));
    } else {
        let mut frontier = vec![(top.to_owned(), path)];
        while !frontier.is_empty() {
            let queries = frontier.iter().map(|(id, path)| async move {
                match depth_of(path) < PARTITION_DEPTH {
                    true => {
                        let pk = format!("K#{id}");
                        (
                            true,
                            query_index(client, table, CHILDREN, pk, None, None).await,
                        )
                    }
                    false => {
                        let pk = format!("T#{path}");
                        (
                            false,
                            query_index(client, table, SUBTREE, pk, None, only).await,
                        )
                    }
                }
            });
            let answers: Vec<(bool, Vec<Item>)> = futures_util::future::join_all(queries).await;
            let mut next = Vec::new();
            for ((_, from), (children, items)) in frontier.iter().zip(answers) {
                for item in items {
                    if children {
                        next.push((id_of(&item), text(&item, "g1sk").to_owned()));
                        if only.is_none_or(|l| l == text(&item, "label")) {
                            found.push(id_of(&item));
                        }
                    } else if text(&item, "g1sk") != from {
                        found.push(id_of(&item));
                    }
                }
            }
            frontier = next;
        }
    }
    found.sort();
    found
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

    if phase == "load" {
        create_table(&client, &table, layout == "path").await;
        let from = now();
        match layout {
            "closure" => load_closure(&client, &table, nodes.clone()).await,
            _ => load_path(&client, &table, nodes.clone()).await,
        }
        row(layout, "load", n, from);
        println!("conflicts | {} retried", CONFLICTS.load(Relaxed));
        count(&client, &table, None).await;
        if layout == "path" {
            count(&client, &table, Some(SUBTREE)).await;
            count(&client, &table, Some(CHILDREN)).await;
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
    let g = graph(&client, &table);
    for (what, top) in tops {
        let id = nodes[top].id.as_str();
        for only in [None, Some("unit")] {
            let wanted = descendants_of(&nodes, top, only);
            let name = format!(
                "descendants of {what}{}",
                only.map_or(String::new(), |l| format!(", label {l}"))
            );
            let from = now();
            let found = match layout {
                "closure" => {
                    let l = only.map(|l| Label::parse(l).unwrap());
                    ids(g
                        .v_unchecked([id])
                        .descendants(TREE, l)
                        .vertices()
                        .await
                        .unwrap())
                }
                _ => descendants_path(&client, &table, id, only).await,
            };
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
            "closure" => ids(g.v_unchecked([id]).out(EDGE).vertices().await.unwrap()),
            _ => {
                let items =
                    query_index(&client, &table, CHILDREN, format!("K#{id}"), None, None).await;
                let mut found: Vec<String> = items.iter().map(id_of).collect();
                found.sort();
                found
            }
        };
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
    let id = nodes[deep].id.as_str();
    let from = now();
    match layout {
        "closure" => g
            .update_vertex(id, [("name", Some(Value::Str("renamed".into())))])
            .await
            .unwrap(),
        _ => {
            let read = (client
                .get_item()
                .table_name(&table)
                .set_key(Some(vertex_key(id))))
            .consistent_read(true)
            .send()
            .await;
            let revision = read.unwrap().item.unwrap()["revision"]
                .as_n()
                .unwrap()
                .clone();
            client
                .update_item()
                .table_name(&table)
                .set_key(Some(vertex_key(id)))
                .update_expression("SET props.#name = :name ADD revision :one")
                .condition_expression("revision = :read")
                .expression_attribute_names("#name", "name")
                .expression_attribute_values(":name", s("renamed"))
                .expression_attribute_values(":one", AttributeValue::N("1".into()))
                .expression_attribute_values(":read", AttributeValue::N(revision))
                .send()
                .await
                .unwrap();
        }
    }
    row(
        layout,
        &format!("rename a vertex at depth {}", nodes[deep].depth),
        1,
        from,
    );
}
