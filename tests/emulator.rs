//! Adapter tests against the AWS Emulator. Run with `emulator/test.sh`.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::operation::batch_write_item::BatchWriteItemError;
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{AttributeValue, PutRequest, WriteRequest};
use futures_util::{StreamExt, stream};
use grady_db::domain::{
    Direction, Edge, EdgeWithProperties, Float, IndexKind, Indexes, Label, Order, Parent,
    Predicate, Properties, PropertyKey, Tree, TreeName, Trees, Value, Vertex, VertexId, Writes,
};
use grady_db::dynamodb::{
    self, delete_edge, delete_vertex as db_delete_vertex, get_edges, get_vertex as db_get_vertex,
    get_vertices, put_edge, put_vertex, query_edges, query_index, query_prefix, query_range,
    reindex_edges, update_edge as db_update_edge, update_vertex as db_update_vertex,
};
use grady_db::graph::anon::*;
use grady_db::graph::{Graph, Query, between, gt, gte};
use grady_db::keys::{
    EdgeIndexKeys, EdgeItem, EdgeReindex, EdgeWrite, IndexKeys, IndexQuery, Key, Place, Read,
    TreeIndex, TreePath, VertexDelete, VertexUpdate, children_partition, edge_key, edge_partition,
    edge_prefix, escape, label_partition, membership_key, range_key, subtree_partition, vertex_key,
};
use grady_db::logic::{
    GraphError, StoreError, add_edge_indexed, add_vertex, delete_vertex, edges, get_vertex,
    reindex_vertex, remove_edge_indexed, update_edge, update_vertex,
};
use grady_db::traversal::{self, Element, Labels, Repeat, Traversal, ids, vertices};

mod common;
use common::{TABLE, emulator_client, ensure_table};

/// A client and the shared table, with a namespace for this test and run. The client can only
/// reach a local emulator, unless `emulator/test-aws.sh` asked for real DynamoDB.
async fn shared_table(test: &str) -> (Client, String) {
    let client = if std::env::var("GRADY_DB_REAL_AWS").as_deref() == Ok("1") {
        assert!(
            std::env::var("AWS_ENDPOINT_URL").is_err(),
            "GRADY_DB_REAL_AWS and AWS_ENDPOINT_URL are both set"
        );
        // Credentials and region come from AWS_PROFILE and AWS_REGION.
        Client::new(
            &aws_config::defaults(aws_config::BehaviorVersion::latest())
                .load()
                .await,
        )
    } else {
        emulator_client().await
    };
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    // The timestamp keeps this run apart from items earlier runs left in the table.
    NAMESPACE.set(format!("{test}-{nanos}"));
    ensure_table(&client).await;
    (client, TABLE.to_owned())
}

/// Writes raw items in one batch. Real DynamoDB throttles a new table, refusing a batch or
/// handing part of it back, so what is left is sent again until none is.
async fn write_all(client: &Client, table: &str, writes: Vec<WriteRequest>) {
    let mut pending = HashMap::from([(table.to_owned(), writes)]);
    while !pending.is_empty() {
        let sent = client
            .batch_write_item()
            .set_request_items(Some(pending.clone()))
            .send()
            .await;
        let throttled = |e: &BatchWriteItemError| {
            e.is_throttling_exception() || e.is_provisioned_throughput_exceeded_exception()
        };
        let out = match sent {
            Err(e) if e.as_service_error().is_some_and(throttled) => {
                tokio::time::sleep(Duration::from_millis(200)).await;
                continue;
            }
            sent => sent.unwrap(),
        };
        pending = out.unprocessed_items().cloned().unwrap_or_default();
        pending.retain(|_, writes| !writes.is_empty());
        if !pending.is_empty() {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

/// Runs a write again while it is refused for capacity, as a caller would: real DynamoDB
/// throttles a new table while the tests fill it in parallel.
async fn unthrottled<T>(write: impl AsyncFn() -> Result<T, GraphError>) -> Result<T, GraphError> {
    loop {
        match write().await {
            Err(GraphError::Throttled) => tokio::time::sleep(Duration::from_millis(200)).await,
            result => return result,
        }
    }
}

/// Asserts that `read` comes to return `expected`, read at most 10 times 200 ms apart: the
/// handle's queries read eventually consistently, so on real DynamoDB they may lag a write.
async fn assert_eventually<T: PartialEq + std::fmt::Debug>(read: impl AsyncFn() -> T, expected: T) {
    let mut found = read().await;
    for _ in 1..10 {
        if found == expected {
            return;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        found = read().await;
    }
    assert_eq!(found, expected);
}

thread_local! {
    // Each test runs on its own thread, so the namespace set at its start stays its own.
    static NAMESPACE: RefCell<String> = const { RefCell::new(String::new()) };
}

/// `name` in the current test's namespace, so tests sharing a table never touch each other's
/// vertex partitions or index partitions.
fn ns(name: &str) -> String {
    NAMESPACE.with_borrow(|namespace| {
        assert!(
            !namespace.is_empty(),
            "no namespace: call shared_table first"
        );
        format!("{namespace}-{name}")
    })
}

fn v(id: &str) -> VertexId {
    VertexId::parse(&ns(id)).unwrap()
}

fn key(k: &str) -> PropertyKey {
    PropertyKey::parse(&ns(k)).unwrap()
}

// Labels need no namespace: they are only in edge sort keys (`O#<label>#<id>`, `I#<label>#<id>`)
// under a namespaced `V#<id>` partition, and in the vertex item's `label` attribute.

fn edge(source: &str, label: &str, target: &str) -> Edge {
    Edge {
        source: v(source),
        label: Label::parse(label).unwrap(),
        target: v(target),
    }
}

async fn add(client: &Client, table: &str, e: &Edge) -> Result<(), GraphError> {
    add_with(client, table, e, &Properties::new()).await
}

async fn add_with(
    client: &Client,
    table: &str,
    e: &Edge,
    properties: &Properties,
) -> Result<(), GraphError> {
    let trees = Trees::new();
    unthrottled(async || {
        let get = |keys| get_vertices(client, table, keys, Read::Strong);
        let edges = |k| query_edges(client, table, k, Read::Strong);
        let put = |w| put_edge(client, table, w);
        let reindex = |w| reindex_edges(client, table, w);
        let next = |k| dynamodb::next_ordinal(client, table, k);
        add_edge_indexed(e, properties, &trees, get, edges, put, reindex, next).await
    })
    .await
}

/// Removes `e` with no tree declared.
async fn remove_plain(client: &Client, table: &str, e: &Edge) -> Result<(), GraphError> {
    let get = |keys| get_vertices(client, table, keys, Read::Strong);
    let edges = |k| query_edges(client, table, k, Read::Strong);
    let delete = |w| delete_edge(client, table, w);
    let reindex = |w| reindex_edges(client, table, w);
    remove_edge_indexed(e, &Trees::new(), get, edges, delete, reindex).await
}

/// A vertex's edges, sorted: result order is unspecified.
async fn read(
    client: &Client,
    table: &str,
    direction: Direction,
    vertex: &str,
    label: Option<&str>,
) -> Vec<Edge> {
    let found = read_props(client, table, direction, vertex, label).await;
    found.into_iter().map(|e| e.edge).collect()
}

/// A vertex's edges with their properties, sorted by edge: result order is unspecified.
async fn read_props(
    client: &Client,
    table: &str,
    direction: Direction,
    vertex: &str,
    label: Option<&str>,
) -> Vec<EdgeWithProperties> {
    let label = label.map(|l| Label::parse(l).unwrap());
    let mut found = edges(direction, &v(vertex), label.as_ref(), |p| {
        query_edges(client, table, p, Read::Strong)
    })
    .await
    .unwrap();
    found.sort_by(|a, b| a.edge.cmp(&b.edge));
    found
}

fn props(properties: &[(&str, Value)]) -> Properties {
    properties
        .iter()
        .map(|(k, value)| (key(k), value.clone()))
        .collect()
}

/// The ids a traversal ends on, sorted: result order is unspecified.
async fn run_ids(client: &Client, table: &str, traversal: &Traversal) -> Vec<VertexId> {
    let edges = |k| query_edges(client, table, k, Read::Strong);
    let get = |keys| get_vertices(client, table, keys, Read::Strong);
    let query = |k| query_prefix(client, table, k, Read::Strong);
    let range = |r| query_range(client, table, r, Read::Strong);
    let edge_items = |keys| get_edges(client, table, keys, Read::Strong);
    let index = |q| query_index(client, table, q);
    let traversal = traversal.clone().indexed(&org_tree());
    let mut found = ids(&traversal, edges, get, edge_items, query, index, range)
        .await
        .unwrap();
    found.sort();
    found
}

fn vertex(id: &str, label: &str, properties: &[(&str, Value)]) -> Vertex {
    Vertex {
        id: v(id),
        label: Label::parse(label).unwrap(),
        properties: properties
            .iter()
            .map(|(k, value)| (key(k), value.clone()))
            .collect(),
    }
}

async fn add_v(client: &Client, table: &str, vertex: &Vertex) -> Result<(), GraphError> {
    add_indexed(client, table, vertex, &[]).await
}

async fn add_indexed(
    client: &Client,
    table: &str,
    vertex: &Vertex,
    indexed: &[&str],
) -> Result<(), GraphError> {
    let indexed = indexed
        .iter()
        .map(|k| (key(k), IndexKind::Equality))
        .collect();
    unthrottled(async || add_vertex(vertex, &indexed, |w| put_vertex(client, table, w)).await).await
}

/// The shared table, holding this test's vertices alice, bob and carol.
async fn people(test: &str) -> (Client, String) {
    let (client, table) = shared_table(test).await;
    for id in ["alice", "bob", "carol"] {
        add_v(&client, &table, &vertex(id, "person", &[]))
            .await
            .unwrap();
    }
    (client, table)
}

async fn read_v(client: &Client, table: &str, id: &str) -> Option<Vertex> {
    get_vertex(&v(id), |k| db_get_vertex(client, table, k, Read::Strong))
        .await
        .unwrap()
}

/// Given a person alice with a string, a number and a flag in DynamoDB, when she is read,
/// then she comes back unchanged; a second alice is refused; nobody else is there.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_is_stored_once_and_read_back() {
    let (client, table) = shared_table("vertex").await;
    let alice = vertex(
        "alice",
        "person",
        &[
            ("name", Value::Str("Alice".into())),
            ("age", Value::Int(-42)),
            ("admin", Value::Bool(true)),
        ],
    );
    add_v(&client, &table, &alice).await.unwrap();

    assert_eq!(
        add_v(&client, &table, &vertex("alice", "robot", &[])).await,
        Err(GraphError::VertexExists(v("alice")))
    );
    assert_eq!(read_v(&client, &table, "alice").await, Some(alice));
    assert_eq!(read_v(&client, &table, "nobody").await, None);
}

/// Given alice knows bob and alice knowsx carol in DynamoDB, when each end is asked,
/// then edges come back from both ends, by direction and by whole label.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn edges_are_stored_and_read_from_both_ends() {
    let (client, table) = people("both-ends").await;
    let knows = edge("alice", "knows", "bob");
    let knowsx = edge("alice", "knowsx", "carol");
    add(&client, &table, &knows).await.unwrap();
    add(&client, &table, &knowsx).await.unwrap();

    assert_eq!(
        read(&client, &table, Direction::Out, "alice", None).await,
        vec![knows.clone(), knowsx.clone()]
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "alice", Some("knows")).await,
        vec![knows.clone()]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "bob", None).await,
        vec![knows]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "carol", Some("knowsx")).await,
        vec![knowsx]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "alice", None).await,
        vec![]
    );
}

/// Given alice knows bob (since 2020, close, note "a#b") and likes carol with no properties in
/// DynamoDB, when each end is asked, then both ends return the properties from the one query.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn edge_properties_are_read_from_both_ends() {
    let (client, table) = people("edge-props").await;
    let knows = EdgeWithProperties {
        edge: edge("alice", "knows", "bob"),
        properties: props(&[
            ("since", Value::Int(2020)),
            ("close", Value::Bool(true)),
            ("note", Value::Str("a#b".into())),
        ]),
    };
    let likes = EdgeWithProperties {
        edge: edge("alice", "likes", "carol"),
        properties: Properties::new(),
    };
    add_with(&client, &table, &knows.edge, &knows.properties)
        .await
        .unwrap();
    add(&client, &table, &likes.edge).await.unwrap();

    assert_eq!(
        read_props(&client, &table, Direction::Out, "alice", None).await,
        vec![knows.clone(), likes.clone()]
    );
    assert_eq!(
        read_props(&client, &table, Direction::In, "bob", None).await,
        vec![knows]
    );
    assert_eq!(
        read_props(&client, &table, Direction::In, "carol", None).await,
        vec![likes]
    );
}

/// Given alice knows bob (since 2020, close true) in DynamoDB, when since becomes 2021, weight 3
/// is set and close removed, then both ends see since 2021 and weight 3, the vertices' degrees
/// and revisions stay; an empty update passes, and updating a missing edge is refused.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_edge_update_sets_overwrites_and_removes_on_both_ends() {
    let (client, table) = people("update-edge").await;
    let knows = edge("alice", "knows", "bob");
    let given = props(&[("since", Value::Int(2020)), ("close", Value::Bool(true))]);
    add_with(&client, &table, &knows, &given).await.unwrap();
    let update = async |e: &Edge, changes: &[(&str, Option<Value>)]| {
        let changes: BTreeMap<_, _> = changes
            .iter()
            .map(|(k, value)| (key(k), value.clone()))
            .collect();
        update_edge(e, &changes, |w| db_update_edge(&client, &table, w)).await
    };
    let records = async || {
        let mut found = Vec::new();
        for id in ["alice", "bob"] {
            let record = db_get_vertex(&client, &table, vertex_key(&v(id)), Read::Strong).await;
            let record = record.unwrap().unwrap();
            found.push((record.degree, record.revision));
        }
        found
    };
    let before = records().await;

    let changes = [
        ("since", Some(Value::Int(2021))),
        ("weight", Some(Value::Int(3))),
        ("close", None),
    ];
    update(&knows, &changes).await.unwrap();
    update(&knows, &[]).await.unwrap();

    let expected = vec![EdgeWithProperties {
        edge: knows.clone(),
        properties: props(&[("since", Value::Int(2021)), ("weight", Value::Int(3))]),
    }];
    assert_eq!(
        read_props(&client, &table, Direction::Out, "alice", None).await,
        expected
    );
    assert_eq!(
        read_props(&client, &table, Direction::In, "bob", None).await,
        expected
    );
    assert_eq!(records().await, before);
    let missing = edge("bob", "knows", "alice");
    assert_eq!(
        update(&missing, &[("weight", Some(Value::Int(1)))]).await,
        Err(GraphError::EdgeMissing(missing.clone()))
    );
    assert_eq!(
        update(&missing, &[]).await,
        Err(GraphError::EdgeMissing(missing))
    );
    assert_eq!(
        read_props(&client, &table, Direction::Out, "bob", None).await,
        vec![]
    );
}

/// Given alice knows bob (since 2020, close true) in DynamoDB, when only close is removed,
/// then both ends see since 2020 alone: an update without values is accepted.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_edge_update_that_only_removes_is_applied_on_both_ends() {
    let (client, table) = people("update-edge-remove").await;
    let knows = edge("alice", "knows", "bob");
    let given = props(&[("since", Value::Int(2020)), ("close", Value::Bool(true))]);
    add_with(&client, &table, &knows, &given).await.unwrap();

    let changes = BTreeMap::from([(key("close"), None)]);
    update_edge(&knows, &changes, |w| db_update_edge(&client, &table, w))
        .await
        .unwrap();

    let expected = vec![EdgeWithProperties {
        edge: knows,
        properties: props(&[("since", Value::Int(2020))]),
    }];
    assert_eq!(
        read_props(&client, &table, Direction::Out, "alice", None).await,
        expected
    );
    assert_eq!(
        read_props(&client, &table, Direction::In, "bob", None).await,
        expected
    );
}

/// Given alice knows bob, when it is added again, then it is refused.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_existing_edge_is_refused() {
    let (client, table) = people("duplicate").await;
    let e = edge("alice", "knows", "bob");
    add(&client, &table, &e).await.unwrap();

    assert_eq!(
        add(&client, &table, &e).await,
        Err(GraphError::EdgeExists(e))
    );
}

/// Given only the in-edge item of alice knows bob exists, when the pair is written,
/// then the write is refused and the out-edge item is not written either.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_refused_pair_writes_neither_item() {
    let (client, table) = shared_table("atomic").await;
    let e = edge("alice", "knows", "bob");
    let in_key = edge_key(Direction::In, &e);
    let other = Key {
        pk: format!("V#{}", v("unrelated").as_str()),
        sk: "O#x#y".into(),
    };
    let write = |put| EdgeWrite {
        indexed: Vec::new(),
        put,
        properties: BTreeMap::new(),
        degree: vec![],
        attach: vec![],
    };
    put_edge(&client, &table, write([other, in_key]))
        .await
        .unwrap();

    let pair = [edge_key(Direction::Out, &e), edge_key(Direction::In, &e)];
    assert_eq!(
        put_edge(&client, &table, write(pair)).await,
        Err(StoreError::AlreadyExists)
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "alice", None).await,
        vec![]
    );
}

/// Given bob exists and zed does not, when an edge from or to zed is added,
/// then it is refused naming zed, and neither edge item is written.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_edge_needs_both_its_vertices() {
    let (client, table) = people("needs-vertices").await;

    assert_eq!(
        add(&client, &table, &edge("zed", "knows", "bob")).await,
        Err(GraphError::VertexMissing(v("zed")))
    );
    assert_eq!(
        add(&client, &table, &edge("bob", "knows", "zed")).await,
        Err(GraphError::VertexMissing(v("zed")))
    );
    assert_eq!(
        read(&client, &table, Direction::In, "bob", None).await,
        vec![]
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "bob", None).await,
        vec![]
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "zed", None).await,
        vec![]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "zed", None).await,
        vec![]
    );
}

/// Given alice exists, when alice knows alice is added, then it is readable in both directions.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_may_have_an_edge_to_itself() {
    let (client, table) = people("self-loop").await;
    let e = edge("alice", "knows", "alice");
    add(&client, &table, &e).await.unwrap();

    assert_eq!(
        read(&client, &table, Direction::Out, "alice", None).await,
        vec![e.clone()]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "alice", None).await,
        vec![e]
    );
}

/// Given alice knows bob and alice knows alice in DynamoDB, then alice counts 1 + 2 edge items
/// and bob 1; the counter is not among her properties.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_counts_its_edge_items() {
    let (client, table) = people("degree").await;
    add(&client, &table, &edge("alice", "knows", "bob"))
        .await
        .unwrap();
    add(&client, &table, &edge("alice", "knows", "alice"))
        .await
        .unwrap();

    let degree = async |id| {
        let record = db_get_vertex(&client, &table, vertex_key(&v(id)), Read::Strong).await;
        record.unwrap().unwrap().degree
    };
    assert_eq!([degree("alice").await, degree("bob").await], [3, 1]);
    assert_eq!(
        read_v(&client, &table, "alice").await,
        Some(vertex("alice", "person", &[]))
    );
}

/// Given alice knows bob and alice knows alice in DynamoDB, when both are removed, then
/// neither end sees them, both degrees are back to 0, and removing one again is refused.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_removed_edge_is_gone_from_both_ends() {
    let (client, table) = people("remove-edge").await;
    let knows = edge("alice", "knows", "bob");
    let selfie = edge("alice", "knows", "alice");
    let remove = async |e: &Edge| remove_plain(&client, &table, e).await;
    for e in [&knows, &selfie] {
        add(&client, &table, e).await.unwrap();
    }

    remove(&knows).await.unwrap();
    remove(&selfie).await.unwrap();

    assert_eq!(
        read(&client, &table, Direction::Out, "alice", None).await,
        vec![]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "bob", None).await,
        vec![]
    );
    let degree = async |id| {
        let record = db_get_vertex(&client, &table, vertex_key(&v(id)), Read::Strong).await;
        record.unwrap().unwrap().degree
    };
    assert_eq!([degree("alice").await, degree("bob").await], [0, 0]);
    assert_eq!(remove(&knows).await, Err(GraphError::EdgeMissing(knows)));
}

/// Sets or removes properties of vertex `id` through the adapter.
async fn update(
    client: &Client,
    table: &str,
    id: &str,
    changes: &[(&str, Option<Value>)],
    indexes: &Indexes,
) -> Result<(), GraphError> {
    let changes: BTreeMap<_, _> = changes
        .iter()
        .map(|(k, value)| (key(k), value.clone()))
        .collect();
    unthrottled(async || {
        let get = |k| db_get_vertex(client, table, k, Read::Strong);
        let write = |w| db_update_vertex(client, table, w);
        update_vertex(&v(id), &changes, indexes, &Trees::new(), get, write).await
    })
    .await
}

/// Given alice (age 42, name Al, nick A) knows bob in DynamoDB, with age range-indexed, name
/// both and nick equality, when she becomes 50 and Alice and loses her nick, then index
/// Given alice aged 20 and bob aged 2^53 + 1 in DynamoDB (both-indexed), when alice's age
/// becomes the float 20.0, then the update is accepted (her index items stay), 20 and 20.0 both
/// find her, and a range on floats finds bob above the float 2^53 though he rounds to it.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn integers_and_floats_index_as_one_number_in_dynamodb() {
    let (client, table) = shared_table("numbers").await;
    let age = ns("age");
    let indexes: Indexes = [(key("age"), IndexKind::Both)].into();
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .indexes(indexes)
        .build();
    let (alice, bob) = (ns("alice"), ns("bob"));
    let big = Value::Int((1 << 53) + 1);
    for (id, value) in [(&alice, Value::Int(20)), (&bob, big)] {
        let props = [(age.clone(), value.clone())];
        unthrottled(async || g.add_vertex(id.as_str(), "person", props.clone()).await)
            .await
            .unwrap();
    }

    let twenty = Value::Float(Float::parse(20.0).unwrap());
    let change = [(age.clone(), Some(twenty.clone()))];
    unthrottled(async || g.update_vertex(alice.as_str(), change.clone()).await)
        .await
        .unwrap();

    for value in [Value::Int(20), twenty] {
        assert_eq!(
            g.v_has(age.as_str(), value).ids().await.unwrap(),
            vec![v("alice")]
        );
    }
    let above = g
        .v_has_where(age.as_str(), gt(9007199254740992.0))
        .ids()
        .await;
    assert_eq!(above.unwrap(), vec![v("bob")]);
    let between = g.v_has_where(age.as_str(), between(19.5, 21)).ids().await;
    assert_eq!(between.unwrap(), vec![v("alice")]);
}

/// Given "team" over 4 shards (both kinds) in DynamoDB and alice, bob and carol in team x aged
/// 30, 40 and 50, dave in team y aged 60, when x and the ages from 35 are looked up, then
/// each finds its vertices across the shards.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_sharded_index_is_read_from_every_shard_in_dynamodb() {
    let (client, table) = shared_table("sharded").await;
    let (team, age) = (ns("team"), ns("age"));
    let shards = |n| grady_db::domain::Shards::parse(n).unwrap();
    let indexes = Indexes::new()
        .sharded(key("team"), IndexKind::Both, shards(4))
        .sharded(key("age"), IndexKind::Range, shards(3));
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .indexes(indexes)
        .build();
    for (id, t, a) in [
        ("alice", "x", 30),
        ("bob", "x", 40),
        ("carol", "x", 50),
        ("dave", "y", 60),
    ] {
        let props = [(team.clone(), Value::from(t)), (age.clone(), Value::Int(a))];
        unthrottled(async || g.add_vertex(ns(id).as_str(), "person", props.clone()).await)
            .await
            .unwrap();
    }

    let mut found = g.v_has(team.as_str(), "x").ids().await.unwrap();
    found.sort();
    assert_eq!(found, [v("alice"), v("bob"), v("carol")]);
    let mut older = g.v_has_where(age.as_str(), gte(35)).ids().await.unwrap();
    older.sort();
    assert_eq!(older, [v("bob"), v("carol"), v("dave")]);

    // A handle on 2 shards that names the 4 before leaves no 4-shard item of a changed value.
    let two = Indexes::new()
        .sharded(key("team"), IndexKind::Both, shards(2))
        .was(key("team"), shards(4));
    let g2 = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .indexes(two)
        .build();
    let change = [(team.clone(), Some(Value::from("z")))];
    unthrottled(async || g2.update_vertex(ns("alice").as_str(), change.clone()).await)
        .await
        .unwrap();
    unthrottled(async || g2.delete_vertex(ns("bob").as_str()).await)
        .await
        .unwrap();
    let found = g.v_has(team.as_str(), "x").ids().await.unwrap();
    assert_eq!(found, [v("carol")]);
    let mut ranged = g.v_has_where(team.as_str(), gte("x")).ids().await.unwrap();
    ranged.sort();
    assert_eq!(ranged, [v("carol"), v("dave")]);
}

/// Given a handle that splits writes, when alice is added with 120 both-indexed properties
/// (240 index items), all set to 2 along with 150 unindexed ones, and deleted, then DynamoDB
/// takes each part: the indexes find her by the new values only, then not at all.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn split_writes_go_past_one_transaction_in_dynamodb() {
    let (client, table) = shared_table("split-writes").await;
    let names: Vec<String> = (0..120).map(|i| ns(&format!("k{i:03}"))).collect();
    let indexes: Indexes = names
        .iter()
        .map(|k| (PropertyKey::parse(k).unwrap(), IndexKind::Both))
        .collect();
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .indexes(indexes)
        .writes(Writes::Split)
        .build();
    let alice = ns("alice");
    let ones = names.iter().map(|k| (k.clone(), Value::Int(1)));
    unthrottled(async || g.add_vertex(alice.as_str(), "person", ones.clone()).await)
        .await
        .unwrap();
    let extra = (0..150).map(|i| (ns(&format!("p{i:03}")), Some(Value::Int(1))));
    let changes: Vec<(String, Option<Value>)> = (names.iter())
        .map(|k| (k.clone(), Some(Value::Int(2))))
        .chain(extra)
        .collect();
    unthrottled(async || g.update_vertex(alice.as_str(), changes.clone()).await)
        .await
        .unwrap();

    let last = names.last().unwrap().as_str();
    let found = async |n: i64| g.v_has(last, n).ids().await.unwrap();
    assert_eq!(found(1).await, vec![]);
    assert_eq!(found(2).await, vec![v("alice")]);
    let stored = g.get_vertex(alice.as_str()).await.unwrap().unwrap();
    assert_eq!(stored.properties.len(), 270);

    unthrottled(async || g.delete_vertex(alice.as_str()).await)
        .await
        .unwrap();
    assert_eq!(found(2).await, vec![]);
    assert_eq!(g.v_has_where(last, gte(0)).ids().await.unwrap(), vec![]);
}

/// Given alice in DynamoDB with 120 properties and no index, when all are declared
/// both-indexed and she is re-indexed, then the last key finds her (240 items in three
/// updates that change no property); re-indexed with none declared, it no longer does.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_reindex_backfills_and_drops_index_items_in_dynamodb() {
    let (client, table) = shared_table("reindex-vertex").await;
    let names: Vec<String> = (0..120).map(|i| format!("k{i:03}")).collect();
    let props: Vec<(&str, Value)> = names.iter().map(|k| (k.as_str(), Value::Int(1))).collect();
    let alice = vertex("alice", "person", &props);
    let none = Indexes::new();
    unthrottled(async || add_vertex(&alice, &none, |w| put_vertex(&client, &table, w)).await)
        .await
        .unwrap();
    let indexes: Indexes = names.iter().map(|k| (key(k), IndexKind::Both)).collect();
    let reindex = async |indexes: &Indexes| {
        let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
        let update = |w| db_update_vertex(&client, &table, w);
        unthrottled(async || reindex_vertex(&v("alice"), indexes, Writes::Split, get, update).await)
            .await
    };
    let last = || Traversal::v_has(&indexes, key("k119"), Value::Int(1)).unwrap();

    reindex(&indexes).await.unwrap();
    assert_eq!(run_ids(&client, &table, &last()).await, vec![v("alice")]);

    reindex(&none).await.unwrap();
    assert_eq!(run_ids(&client, &table, &last()).await, vec![]);
}

/// starts find her by the new values only, and her edge count and revision are kept apart.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_update_moves_index_entries() {
    let (client, table) = shared_table("update").await;
    add_v(&client, &table, &vertex("bob", "person", &[]))
        .await
        .unwrap();
    let indexes: Indexes = [
        (key("age"), IndexKind::Range),
        (key("name"), IndexKind::Both),
        (key("nick"), IndexKind::Equality),
    ]
    .into();
    let s = |x: &str| Value::Str(x.into());
    let alice = vertex(
        "alice",
        "person",
        &[("age", Value::Int(42)), ("name", s("Al")), ("nick", s("A"))],
    );
    unthrottled(async || add_vertex(&alice, &indexes, |w| put_vertex(&client, &table, w)).await)
        .await
        .unwrap();
    add(&client, &table, &edge("alice", "knows", "bob"))
        .await
        .unwrap();

    let changes = [
        ("age", Some(Value::Int(50))),
        ("name", Some(s("Alice"))),
        ("nick", None),
    ];
    update(&client, &table, "alice", &changes, &indexes)
        .await
        .unwrap();

    let found =
        async |t: Result<Traversal, GraphError>| run_ids(&client, &table, &t.unwrap()).await;
    let named = |n: &str| Traversal::v_has(&indexes, key("name"), s(n));
    let aged = |p| Traversal::v_has_where(&indexes, key("age"), p);
    assert_eq!(found(named("Al")).await, vec![]);
    assert_eq!(found(named("Alice")).await, vec![v("alice")]);
    assert_eq!(
        found(Traversal::v_has(&indexes, key("nick"), s("A"))).await,
        vec![]
    );
    assert_eq!(found(aged(Predicate::Eq(Value::Int(42)))).await, vec![]);
    assert_eq!(
        found(aged(Predicate::Gte(Value::Int(50)))).await,
        vec![v("alice")]
    );
    let by_name = Traversal::v_has_where(&indexes, key("name"), Predicate::Lte(s("Alice")));
    assert_eq!(found(by_name).await, vec![v("alice")]);
    let expected = vertex(
        "alice",
        "person",
        &[("age", Value::Int(50)), ("name", s("Alice"))],
    );
    assert_eq!(read_v(&client, &table, "alice").await, Some(expected));
    let record = db_get_vertex(&client, &table, vertex_key(&v("alice")), Read::Strong).await;
    let record = record.unwrap().unwrap();
    assert_eq!((record.degree, record.revision), (1, 1));
}

/// Given alice at revision 0 has since been updated to age 43, when a write based on revision 0
/// reaches the adapter, then it is refused as a conflict and nothing of it is written; a write
/// to a vertex that does not exist is refused as missing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_stale_update_is_refused_by_the_adapter() {
    let (client, table) = people("stale-update").await;
    let none = Indexes::new();
    update(
        &client,
        &table,
        "alice",
        &[("age", Some(Value::Int(43)))],
        &none,
    )
    .await
    .unwrap();
    let read = db_get_vertex(&client, &table, vertex_key(&v("alice")), Read::Strong).await;
    let born = read.unwrap().unwrap().born;
    let stale = |id: &str| VertexUpdate {
        key: vertex_key(&v(id)),
        revision: 0,
        born: born.clone(),
        changes: [(key("age").as_str().to_owned(), Some(Value::Int(50)))].into(),
        delete: vec![],
        put: vec![Key {
            pk: format!("P#{}#N#50", key("age").as_str()),
            sk: format!("V#{}", v(id).as_str()),
        }],
        membership: vec![],
    };

    assert_eq!(
        db_update_vertex(&client, &table, stale("alice")).await,
        Err(StoreError::Conflict)
    );
    let expected = vertex("alice", "person", &[("age", Value::Int(43))]);
    assert_eq!(read_v(&client, &table, "alice").await, Some(expected));
    let index = Key {
        pk: format!("P#{}#N#50", key("age").as_str()),
        sk: "V#".into(),
    };
    assert_eq!(
        query_prefix(&client, &table, index.clone(), Read::Strong).await,
        Ok(vec![])
    );
    assert_eq!(
        db_update_vertex(&client, &table, stale("zed")).await,
        Err(StoreError::Missing(vertex_key(&v("zed"))))
    );
    assert_eq!(
        query_prefix(&client, &table, index, Read::Strong).await,
        Ok(vec![])
    );
}

/// Given alice at revision 1, when an update with no index items (sent without a transaction)
/// is based on revision 0, then it is refused as a conflict and writes nothing; one to a vertex
/// that does not exist is refused as missing; one based on revision 1 is written.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_plain_update_is_refused_like_a_transaction() {
    let (client, table) = people("plain-update").await;
    let none = Indexes::new();
    update(
        &client,
        &table,
        "alice",
        &[("age", Some(Value::Int(43)))],
        &none,
    )
    .await
    .unwrap();
    let read = db_get_vertex(&client, &table, vertex_key(&v("alice")), Read::Strong).await;
    let born = read.unwrap().unwrap().born;
    let at = |id: &str, revision| VertexUpdate {
        key: vertex_key(&v(id)),
        revision,
        born: born.clone(),
        changes: [(key("age").as_str().to_owned(), Some(Value::Int(50)))].into(),
        delete: vec![],
        put: vec![],
        membership: vec![],
    };

    assert_eq!(
        db_update_vertex(&client, &table, at("alice", 0)).await,
        Err(StoreError::Conflict)
    );
    let aged = |age| Some(vertex("alice", "person", &[("age", Value::Int(age))]));
    assert_eq!(read_v(&client, &table, "alice").await, aged(43));
    assert_eq!(
        db_update_vertex(&client, &table, at("zed", 0)).await,
        Err(StoreError::Missing(vertex_key(&v("zed"))))
    );
    db_update_vertex(&client, &table, at("alice", 1))
        .await
        .unwrap();
    assert_eq!(read_v(&client, &table, "alice").await, aged(50));
}

/// Given alice aged 42 (indexed) in DynamoDB, read for an update to 50 and for a delete, when
/// she is deleted and added again before each write reaches the adapter (revision 0 again,
/// aged 30 and then 31), then each is refused as a conflict and writes nothing: she is found
/// by her last age only.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_write_to_a_vertex_added_again_since_the_read_is_refused() {
    let (client, table) = shared_table("added-again").await;
    let indexes: Indexes = [(key("age"), IndexKind::Equality)].into();
    let aged = |age| vertex("alice", "person", &[("age", Value::Int(age))]);
    add_indexed(&client, &table, &aged(42), &["age"])
        .await
        .unwrap();
    let again = async |age| {
        let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
        let delete = |w| db_delete_vertex(&client, &table, w);
        unthrottled(async || delete_vertex(&v("alice"), &indexes, get, delete).await)
            .await
            .unwrap();
        add_indexed(&client, &table, &aged(age), &["age"])
            .await
            .unwrap();
    };
    let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
    let found = async |age| {
        run_ids(
            &client,
            &table,
            &Traversal::v_has(&indexes, key("age"), Value::Int(age)).unwrap(),
        )
        .await
    };

    let changes = [(key("age"), Some(Value::Int(50)))].into();
    let write = |w| async {
        again(30).await;
        db_update_vertex(&client, &table, w).await
    };
    let got = update_vertex(&v("alice"), &changes, &indexes, &Trees::new(), get, write).await;
    assert_eq!(got, Err(GraphError::Conflict));
    assert_eq!(read_v(&client, &table, "alice").await, Some(aged(30)));
    assert_eq!(found(50).await, vec![]);

    let write = |w| async {
        again(31).await;
        db_delete_vertex(&client, &table, w).await
    };
    let got = delete_vertex(&v("alice"), &indexes, get, write).await;
    assert_eq!(got, Err(GraphError::Conflict));
    assert_eq!(read_v(&client, &table, "alice").await, Some(aged(31)));
    assert_eq!(found(31).await, vec![v("alice")]);
}

/// Given alice aged 42 (indexed) in DynamoDB, read for an update to 50 and for a delete, when
/// each time she is deleted and added again with the same properties before the write reaches
/// the adapter, then each is refused as a conflict and writes nothing: her new item has a new
/// creation stamp.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_stale_write_to_a_vertex_added_again_alike_is_refused() {
    let (client, table) = shared_table("added-alike").await;
    let indexes: Indexes = [(key("age"), IndexKind::Equality)].into();
    let alice = vertex("alice", "person", &[("age", Value::Int(42))]);
    add_indexed(&client, &table, &alice, &["age"])
        .await
        .unwrap();
    let again = async || {
        let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
        let delete = |w| db_delete_vertex(&client, &table, w);
        unthrottled(async || delete_vertex(&v("alice"), &indexes, get, delete).await)
            .await
            .unwrap();
        add_indexed(&client, &table, &alice, &["age"])
            .await
            .unwrap();
    };
    let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
    let by_age = async |age| {
        let t = Traversal::v_has(&indexes, key("age"), Value::Int(age)).unwrap();
        run_ids(&client, &table, &t).await
    };

    let changes = [(key("age"), Some(Value::Int(50)))].into();
    let write = |w| async {
        again().await;
        db_update_vertex(&client, &table, w).await
    };
    let got = update_vertex(&v("alice"), &changes, &indexes, &Trees::new(), get, write).await;
    assert_eq!(got, Err(GraphError::Conflict));
    assert_eq!(by_age(50).await, vec![]);

    let write = |w| async {
        again().await;
        db_delete_vertex(&client, &table, w).await
    };
    let got = delete_vertex(&v("alice"), &indexes, get, write).await;
    assert_eq!(got, Err(GraphError::Conflict));
    assert_eq!(read_v(&client, &table, "alice").await, Some(alice));
    assert_eq!(by_age(42).await, vec![v("alice")]);
}

/// Given a vertex item written as earlier versions wrote it (no creation stamp, its
/// properties in one map), when it is read or updated, then it is refused as malformed: there
/// is no migration.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_item_of_an_earlier_layout_reads_as_malformed() {
    let (client, table) = plant("old-item").await;
    let key_attr = |k: Key| {
        HashMap::from([
            ("pk".to_owned(), AttributeValue::S(k.pk)),
            ("sk".to_owned(), AttributeValue::S(k.sk)),
        ])
    };
    let mut item = key_attr(vertex_key(&v("old")));
    let props = HashMap::from([
        (
            key("score").as_str().to_owned(),
            AttributeValue::B(Blob::new(0.5f64.to_be_bytes())),
        ),
        (
            key("meta").as_str().to_owned(),
            AttributeValue::M(HashMap::from([(
                "in".to_owned(),
                AttributeValue::L(vec![AttributeValue::B(Blob::new(0.5f64.to_be_bytes()))]),
            )])),
        ),
    ]);
    item.extend([
        ("lbl".to_owned(), AttributeValue::S("sensor".into())),
        ("props".to_owned(), AttributeValue::M(props)),
        ("dgr".to_owned(), AttributeValue::N("0".into())),
        ("rev".to_owned(), AttributeValue::N("3".into())),
    ]);
    let put = PutRequest::builder().set_item(Some(item)).build().unwrap();
    write_all(
        &client,
        &table,
        vec![WriteRequest::builder().put_request(put).build()],
    )
    .await;

    let malformed = |got| matches!(got, Err(GraphError::Storage(m)) if m.contains("malformed"));
    let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
    assert!(malformed(get_vertex(&v("old"), get).await));
    let changes = [(key("age"), Some(Value::Int(1)))].into();
    let write = |w| db_update_vertex(&client, &table, w);
    let got = update_vertex(
        &v("old"),
        &changes,
        &Indexes::new(),
        &Trees::new(),
        get,
        write,
    )
    .await;
    assert!(malformed(got.map(|_| None)));
}

/// Given alice (no index items, so deleted without a transaction) knows bob, when she is
/// deleted, then it is refused as having edges; once the edge is removed she is deleted, and a
/// delete of a vertex that does not exist is refused as missing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_plain_delete_is_refused_like_a_transaction() {
    let (client, table) = people("plain-delete").await;
    let knows = edge("alice", "knows", "bob");
    add(&client, &table, &knows).await.unwrap();
    let delete = async |id: &str| {
        let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
        let none = Indexes::new();
        delete_vertex(&v(id), &none, get, |w| db_delete_vertex(&client, &table, w)).await
    };

    assert_eq!(
        delete("alice").await,
        Err(GraphError::VertexHasEdges(v("alice")))
    );
    remove_plain(&client, &table, &knows).await.unwrap();
    delete("alice").await.unwrap();
    assert_eq!(read_v(&client, &table, "alice").await, None);
    let missing = VertexDelete {
        key: vertex_key(&v("zed")),
        revision: 0,
        born: String::new(),
        index: vec![],
    };
    assert_eq!(
        db_delete_vertex(&client, &table, missing).await,
        Err(StoreError::Missing(vertex_key(&v("zed"))))
    );
}

/// Given alice (age 42, name Al, both indexed) knows bob in DynamoDB, when she is deleted,
/// then it is refused; once the edge is removed she is deleted, index starts no longer find her,
/// and an edge to her is refused.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_is_deleted_once_its_edges_are_removed() {
    let (client, table) = shared_table("delete-vertex").await;
    let indexes: Indexes = [
        (key("age"), IndexKind::Both),
        (key("name"), IndexKind::Both),
    ]
    .into();
    let s = |x: &str| Value::Str(x.into());
    let alice = vertex(
        "alice",
        "person",
        &[("age", Value::Int(42)), ("name", s("Al"))],
    );
    unthrottled(async || add_vertex(&alice, &indexes, |w| put_vertex(&client, &table, w)).await)
        .await
        .unwrap();
    add_v(&client, &table, &vertex("bob", "person", &[]))
        .await
        .unwrap();
    let knows = edge("alice", "knows", "bob");
    add(&client, &table, &knows).await.unwrap();
    let delete = async || {
        let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
        delete_vertex(&v("alice"), &indexes, get, |w| {
            db_delete_vertex(&client, &table, w)
        })
        .await
    };

    assert_eq!(delete().await, Err(GraphError::VertexHasEdges(v("alice"))));
    assert_eq!(read_v(&client, &table, "alice").await, Some(alice));
    let stale = VertexDelete {
        key: vertex_key(&v("alice")),
        revision: 7,
        born: (db_get_vertex(&client, &table, vertex_key(&v("alice")), Read::Strong).await)
            .unwrap()
            .unwrap()
            .born,
        index: vec![],
    };
    assert_eq!(
        db_delete_vertex(&client, &table, stale).await,
        Err(StoreError::Conflict)
    );

    remove_plain(&client, &table, &knows).await.unwrap();
    delete().await.unwrap();

    assert_eq!(read_v(&client, &table, "alice").await, None);
    assert_eq!(delete().await, Err(GraphError::VertexMissing(v("alice"))));
    let found =
        async |t: Result<Traversal, GraphError>| run_ids(&client, &table, &t.unwrap()).await;
    for k in ["age", "name"] {
        let every = Traversal::v_has_where(&indexes, key(k), Predicate::Lte(s("~")));
        let ints = Traversal::v_has_where(&indexes, key(k), Predicate::Gte(Value::Int(i64::MIN)));
        assert_eq!(found(every).await, vec![]);
        assert_eq!(found(ints).await, vec![]);
    }
    assert_eq!(
        found(Traversal::v_has(&indexes, key("age"), Value::Int(42))).await,
        vec![]
    );
    assert_eq!(
        found(Traversal::v_has(&indexes, key("name"), s("Al"))).await,
        vec![]
    );
    assert_eq!(
        add(&client, &table, &edge("bob", "knows", "alice")).await,
        Err(GraphError::VertexMissing(v("alice")))
    );
}

/// Given a vertex whose out-edges, each with a property, exceed one 1 MB query page,
/// when they are read, then all of them come back with their properties.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn edges_beyond_one_query_page_are_all_read() {
    let (client, table) = shared_table("paging").await;
    // About 1 KB per item, so 1,500 items need more than one page; the namespace needs room
    // in the 1,024-byte sort key.
    let targets: Vec<String> = (0..1500)
        .map(|i| format!("{i:04}{}", "t".repeat(950)))
        .collect();
    // The rank is the target's first four digits.
    let rank = |target: &str| target[..4].parse::<i64>().unwrap();
    for chunk in targets.chunks(25) {
        let writes = chunk.iter().map(|target| {
            let item = edge_key(Direction::Out, &edge("hub", "links", target));
            let put = PutRequest::builder()
                .item("pk", AttributeValue::S(item.pk))
                .item("sk", AttributeValue::S(item.sk))
                .item(
                    key("rank").as_str(),
                    AttributeValue::N(rank(target).to_string()),
                )
                .build()
                .unwrap();
            WriteRequest::builder().put_request(put).build()
        });
        write_all(&client, &table, writes.collect()).await;
    }
    let first_page = client
        .query()
        .table_name(&table)
        .consistent_read(true)
        .key_condition_expression("#pk = :pk")
        .expression_attribute_names("#pk", "pk")
        .expression_attribute_values(":pk", AttributeValue::S(format!("V#{}", v("hub").as_str())))
        .send()
        .await
        .unwrap();
    assert!(
        first_page.last_evaluated_key().is_some(),
        "the data must span several pages for this test to mean anything"
    );

    let got = read_props(&client, &table, Direction::Out, "hub", Some("links")).await;

    let ids: Vec<VertexId> = got.iter().map(|e| e.edge.target.clone()).collect();
    let expected: Vec<VertexId> = targets.iter().map(|t| v(t)).collect();
    assert_eq!(ids, expected);
    for (e, target) in got.iter().zip(&targets) {
        let expected = props(&[("rank", Value::Int(rank(target)))]);
        assert_eq!(e.properties, expected);
    }
}

/// Given alice knows bob and carol, who both know dave the robot, in DynamoDB,
/// when traversals are run, then hops, filters and both terminals work end to end.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_traversal_runs_against_dynamodb() {
    let (client, table) = people("traversal").await;
    let dave = vertex("dave", "robot", &[("model", Value::Str("D-1".into()))]);
    add_v(&client, &table, &dave).await.unwrap();
    for (source, target) in [
        ("alice", "bob"),
        ("alice", "carol"),
        ("bob", "dave"),
        ("carol", "dave"),
    ] {
        add(&client, &table, &edge(source, "knows", target))
            .await
            .unwrap();
    }
    let knows = || Label::parse("knows").unwrap();
    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);

    let two_hops = Traversal::v([v("alice"), v("ghost")])
        .out(knows())
        .out(knows());
    assert_eq!(
        run_ids(&client, &table, &two_hops).await,
        vec![v("dave"), v("dave")]
    );

    let robots = two_hops
        .dedup()
        .has_label(Label::parse("robot").unwrap())
        .has(key("model"), Value::Str("D-1".into()));
    assert_eq!(
        vertices(
            &robots,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![dave]
    );

    let back = Traversal::v([v("dave")]).in_(None).both(knows()).dedup();
    assert_eq!(
        run_ids(&client, &table, &back).await,
        vec![v("alice"), v("dave")]
    );
}

/// Given alice knows bob since 2019 and carol since 2021 (close), and bob knows carol with no
/// properties, in DynamoDB, when edge steps run, then edge filters, the edges terminal with
/// properties, in_v and other_v work end to end.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_edge_traversal_runs_against_dynamodb() {
    let (client, table) = people("edge-traversal").await;
    let since = |year| ("since", Value::Int(year));
    let to_carol = EdgeWithProperties {
        edge: edge("alice", "knows", "carol"),
        properties: props(&[since(2021), ("close", Value::Bool(true))]),
    };
    add_with(
        &client,
        &table,
        &edge("alice", "knows", "bob"),
        &props(&[since(2019)]),
    )
    .await
    .unwrap();
    add_with(&client, &table, &to_carol.edge, &to_carol.properties)
        .await
        .unwrap();
    add(&client, &table, &edge("bob", "knows", "carol"))
        .await
        .unwrap();
    let knows = || Label::parse("knows").unwrap();
    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);

    let recent = Traversal::v([v("alice")])
        .out_e(knows())
        .has_where(key("since"), Predicate::Gte(Value::Int(2020)));
    assert_eq!(
        traversal::edges(
            &recent,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![to_carol]
    );

    let close = Traversal::v([v("alice")])
        .out_e(knows())
        .has(key("close"), Value::Bool(true))
        .in_v();
    assert_eq!(run_ids(&client, &table, &close).await, vec![v("carol")]);

    let around_bob = Traversal::v([v("bob")]).both_e(None).other_v();
    assert_eq!(
        run_ids(&client, &table, &around_bob).await,
        vec![v("alice"), v("carol")]
    );
}

/// Given alice and carol are 42 and bob is 30 in DynamoDB, with age and name indexed,
/// when traversals start from the index, then it finds them by value, a refused duplicate
/// leaves no index item, and steps follow on.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_traversal_starts_from_the_value_index() {
    let (client, table) = shared_table("value-index").await;
    let indexed: Indexes = ["age", "name"]
        .iter()
        .map(|k| (key(k), IndexKind::Equality))
        .collect();
    let person = |id: &str, age, name: &str| {
        vertex(
            id,
            "person",
            &[("age", Value::Int(age)), ("name", Value::Str(name.into()))],
        )
    };
    for p in [
        person("alice", 42, "Alice"),
        person("bob", 30, "Bob #1"),
        person("carol", 42, "Carol"),
    ] {
        add_indexed(&client, &table, &p, &["age", "name"])
            .await
            .unwrap();
    }
    assert_eq!(
        add_indexed(
            &client,
            &table,
            &person("alice", 30, "Imposter"),
            &["age", "name"]
        )
        .await,
        Err(GraphError::VertexExists(v("alice")))
    );
    add(&client, &table, &edge("alice", "knows", "bob"))
        .await
        .unwrap();

    let aged = |age| Traversal::v_has(&indexed, key("age"), Value::Int(age)).unwrap();
    assert_eq!(
        run_ids(&client, &table, &aged(42)).await,
        vec![v("alice"), v("carol")]
    );
    assert_eq!(run_ids(&client, &table, &aged(30)).await, vec![v("bob")]);
    assert_eq!(run_ids(&client, &table, &aged(7)).await, vec![]);

    let named =
        |name: &str| Traversal::v_has(&indexed, key("name"), Value::Str(name.into())).unwrap();
    assert_eq!(
        run_ids(&client, &table, &named("Bob #1")).await,
        vec![v("bob")]
    );
    assert_eq!(run_ids(&client, &table, &named("Imposter")).await, vec![]);

    let friends = aged(42).out(Label::parse("knows").unwrap());
    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);
    assert_eq!(
        vertices(
            &friends,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![person("bob", 30, "Bob #1")]
    );
}

/// Given alice, bob and carol know each other in a ring (alice, bob, carol, alice) in DynamoDB,
/// when out(knows) is repeated 4 times, then the bound ends the cycle: bob is where it stops,
/// and with emit the bag holds rounds 1 to 4, bob twice.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_repeat_runs_against_dynamodb() {
    let (client, table) = people("repeat").await;
    for (source, target) in [("alice", "bob"), ("bob", "carol"), ("carol", "alice")] {
        add(&client, &table, &edge(source, "knows", target))
            .await
            .unwrap();
    }
    let knows = || Label::parse("knows").unwrap();

    let last = Traversal::v([v("alice")]).repeat(|b| b.out(knows()), 4);
    assert_eq!(run_ids(&client, &table, &last).await, vec![v("bob")]);

    let every = Traversal::v([v("alice")]).repeat_emit(|b| b.out(knows()), 4);
    assert_eq!(
        run_ids(&client, &table, &every).await,
        vec![v("alice"), v("bob"), v("bob"), v("carol")]
    );
}

/// Given a site tree in DynamoDB (root has_site a and has_ b, root has and hasx x, a has_robot
/// c; root at level 0), when hops take a label prefix, a set and an exception, a walk visits
/// each vertex once with the start, and c walks up until level 0, then the prefix finds exactly
/// the has_ children, the walk the whole tree once, and the path runs c, a, root; an unchecked
/// start keeps an unknown id.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn label_prefixes_and_bounded_walks_run_against_dynamodb() {
    let (client, table) = shared_table("prefix-walk").await;
    for (id, label, level) in [
        ("root", "site", 0),
        ("a", "site", 1),
        ("b", "site", 1),
        ("x", "site", 1),
        ("c", "robot", 2),
    ] {
        let site = vertex(id, label, &[("level", Value::Int(level))]);
        add_v(&client, &table, &site).await.unwrap();
    }
    for (source, label, target) in [
        ("root", "has_site", "a"),
        ("root", "has_", "b"),
        ("root", "has", "x"),
        ("root", "hasx", "x"),
        ("a", "has_robot", "c"),
    ] {
        add(&client, &table, &edge(source, label, target))
            .await
            .unwrap();
    }
    let l = |name: &str| Label::parse(name).unwrap();
    let has = || Labels::prefix(l("has_"));
    let root = || Traversal::v_unchecked([v("root")]);

    let children = root().out(has());
    assert_eq!(
        run_ids(&client, &table, &children).await,
        vec![v("a"), v("b")]
    );
    let set = Labels::any_of([l("has_site"), l("has_"), l("has_site")]);
    assert_eq!(
        run_ids(&client, &table, &root().out(set)).await,
        vec![v("a"), v("b")]
    );
    let sites = root().out(has().except([l("has_")]));
    assert_eq!(run_ids(&client, &table, &sites).await, vec![v("a")]);

    let tree = root().repeat_with(|b| b.both(has()), Repeat::emit_first(10).visit_once());
    assert_eq!(
        run_ids(&client, &table, &tree).await,
        vec![v("a"), v("b"), v("c"), v("root")]
    );

    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);
    let top = Repeat::until(|c| c.has(key("level"), Value::Int(0)), 5);
    let up = Traversal::v_unchecked([v("c")]).repeat_with(|b| b.in_(has()), top);
    assert_eq!(
        traversal::paths(
            &up,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![vec![
            Element::Vertex(v("c")),
            Element::Vertex(v("a")),
            Element::Vertex(v("root"))
        ]]
    );

    let ghost = Traversal::v_unchecked([v("ghost")]);
    assert_eq!(run_ids(&client, &table, &ghost).await, vec![v("ghost")]);
}

/// Given alice (42), bob (30) and carol (35) know each other in a ring (alice, bob, carol,
/// alice) since 2019, 2021 and 2020, and dave has no age, in DynamoDB, when paths, simple_path
/// and order run, then a path lists vertex, edge, vertex, vertex; a repeat with simple_path
/// stops when the ring closes; order with limit gives the top two in order.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn paths_simple_path_and_order_run_against_dynamodb() {
    let (client, table) = shared_table("path-order").await;
    for (id, age) in [("alice", 42), ("bob", 30), ("carol", 35)] {
        add_v(
            &client,
            &table,
            &vertex(id, "person", &[("age", Value::Int(age))]),
        )
        .await
        .unwrap();
    }
    add_v(&client, &table, &vertex("dave", "robot", &[]))
        .await
        .unwrap();
    for (source, target, year) in [
        ("alice", "bob", 2019),
        ("bob", "carol", 2021),
        ("carol", "alice", 2020),
    ] {
        let since = props(&[("since", Value::Int(year))]);
        add_with(&client, &table, &edge(source, "knows", target), &since)
            .await
            .unwrap();
    }
    let knows = || Label::parse("knows").unwrap();
    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);
    let vertex_at = |id: &str| Element::Vertex(v(id));

    let mixed = Traversal::v([v("alice")])
        .out_e(knows())
        .in_v()
        .out(knows());
    assert_eq!(
        traversal::paths(
            &mixed,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![vec![
            vertex_at("alice"),
            Element::Edge(edge("alice", "knows", "bob")),
            vertex_at("bob"),
            vertex_at("carol"),
        ]]
    );

    let walk = Traversal::v([v("alice")]).repeat_emit(|b| b.out(knows()).simple_path(), 10);
    assert_eq!(
        run_ids(&client, &table, &walk).await,
        vec![v("bob"), v("carol")]
    );
    let mut walked = traversal::paths(
        &walk,
        edges,
        get,
        edge_items,
        query,
        traversal::no_tree_index,
        range,
    )
    .await
    .unwrap();
    walked.sort();
    assert_eq!(
        walked,
        vec![
            vec![vertex_at("alice"), vertex_at("bob")],
            vec![vertex_at("alice"), vertex_at("bob"), vertex_at("carol")],
        ]
    );

    // Order is specified after order(..): compared as returned, not sorted.
    let oldest = Traversal::v([v("bob"), v("dave"), v("carol"), v("alice")])
        .order(key("age"), Order::Desc)
        .limit(2);
    assert_eq!(
        ids(
            &oldest,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![v("alice"), v("carol")]
    );
    let earliest = Traversal::v([v("alice"), v("bob"), v("carol")])
        .out_e(knows())
        .order(key("since"), Order::Asc)
        .limit(2);
    let earliest = traversal::edges(
        &earliest,
        edges,
        get,
        edge_items,
        query,
        traversal::no_tree_index,
        range,
    )
    .await
    .unwrap();
    let earliest: Vec<Edge> = earliest.into_iter().map(|e| e.edge).collect();
    assert_eq!(
        earliest,
        vec![
            edge("alice", "knows", "bob"),
            edge("carol", "knows", "alice")
        ]
    );
}

/// Given a, b, c and d aged -5, -1, 0 and 3 and named "a", "a#", "a#b" and "ab" in DynamoDB,
/// with age range-indexed and name both, when traversals start from range predicates,
/// then they find exactly the vertices on the right side of each bound.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_traversal_starts_from_the_range_index() {
    let (client, table) = shared_table("range-index").await;
    let indexes: Indexes = [
        (key("age"), IndexKind::Range),
        (key("name"), IndexKind::Both),
    ]
    .into();
    let person = |id: &str, age, name: &str| {
        vertex(
            id,
            "person",
            &[("age", Value::Int(age)), ("name", Value::Str(name.into()))],
        )
    };
    for p in [
        person("a", -5, "a"),
        person("b", -1, "a#"),
        person("c", 0, "a#b"),
        person("d", 3, "ab"),
    ] {
        unthrottled(async || add_vertex(&p, &indexes, |w| put_vertex(&client, &table, w)).await)
            .await
            .unwrap();
    }
    let int = Value::Int;
    let s = |x: &str| Value::Str(x.into());
    let found = async |k: &str, predicate| {
        let traversal = Traversal::v_has_where(&indexes, key(k), predicate).unwrap();
        run_ids(&client, &table, &traversal).await
    };

    assert_eq!(
        found("age", Predicate::Lt(int(0))).await,
        vec![v("a"), v("b")]
    );
    assert_eq!(
        found("age", Predicate::Gte(int(-1))).await,
        vec![v("b"), v("c"), v("d")]
    );
    assert_eq!(
        found("age", Predicate::Between(int(-5), int(0))).await,
        vec![v("a"), v("b")]
    );
    assert_eq!(found("age", Predicate::Gt(int(3))).await, vec![]);
    assert_eq!(
        found("name", Predicate::Gt(s("a#"))).await,
        vec![v("c"), v("d")]
    );
    assert_eq!(
        found("name", Predicate::Lte(s("a#"))).await,
        vec![v("a"), v("b")]
    );
    assert_eq!(found("name", Predicate::Eq(s("a#"))).await, vec![v("b")]);
    let equal = Traversal::v_has(&indexes, key("name"), s("a#")).unwrap();
    assert_eq!(run_ids(&client, &table, &equal).await, vec![v("b")]);
}

/// Given range items whose matches exceed one 1 MB query page, when a range start reads them,
/// then all of them come back, bounded exactly.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_range_beyond_one_query_page_is_all_read() {
    let (client, table) = shared_table("range-paging").await;
    let bulk = key("bulk");
    // About 1 KB per item, so 1,500 items need more than one page.
    let ids: Vec<String> = (0..1500).map(|i| format!("p{i:04}")).collect();
    for chunk in ids.chunks(25) {
        let writes = chunk.iter().map(|id| {
            let value = Value::Str(format!("{}{}", &id[1..], "t".repeat(980)));
            let key = range_key(&bulk, &value, &v(id), grady_db::domain::Shards::ONE).unwrap();
            let put = PutRequest::builder()
                .item("pk", AttributeValue::S(key.pk))
                .item("sk", AttributeValue::S(key.sk))
                .build()
                .unwrap();
            WriteRequest::builder().put_request(put).build()
        });
        write_all(&client, &table, writes.collect()).await;
    }
    let first_page = client
        .query()
        .table_name(&table)
        .consistent_read(true)
        .key_condition_expression("#pk = :pk")
        .expression_attribute_names("#pk", "pk")
        .expression_attribute_values(":pk", AttributeValue::S(format!("R#{}#S", bulk.as_str())))
        .send()
        .await
        .unwrap();
    assert!(
        first_page.last_evaluated_key().is_some(),
        "the data must span several pages for this test to mean anything"
    );

    let indexes: Indexes = [(bulk.clone(), IndexKind::Range)].into();
    let between = Predicate::Between(Value::Str("0100".into()), Value::Str("1400".into()));
    let traversal = Traversal::v_has_where(&indexes, bulk, between).unwrap();
    let got = run_ids(&client, &table, &traversal).await;

    let expected: Vec<VertexId> = ids[100..1400].iter().map(|id| v(id)).collect();
    assert_eq!(got, expected);
}

/// Given 50 vertices of 390 KB each, 19.5 MB in all, when they are read in one batch, then
/// every one comes back whole, although DynamoDB answers at most 16 MB per request and leaves
/// the rest unprocessed.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_batch_read_over_16_mb_returns_every_vertex() {
    let (client, table) = shared_table("batch-16mb").await;
    let blob = Value::Str("x".repeat(390_000));
    let ids: Vec<String> = (0..50).map(|i| format!("big{i:02}")).collect();
    for id in &ids {
        let big = vertex(id, "blob", &[("blob", blob.clone())]);
        add_v(&client, &table, &big).await.unwrap();
    }

    let keys: Vec<Key> = ids.iter().map(|id| vertex_key(&v(id))).collect();
    // A strong read of 19.5 MB can outrun a new real table's read capacity.
    let mut found = loop {
        match get_vertices(&client, &table, keys.clone(), Read::Strong).await {
            Err(StoreError::Throttled) => tokio::time::sleep(Duration::from_millis(200)).await,
            found => break found.unwrap(),
        }
    };
    found.sort_by(|(a, _), (b, _)| a.cmp(b));
    let expected: Vec<Key> = ids.iter().map(|id| vertex_key(&v(id))).collect();
    assert_eq!(
        found.iter().map(|(k, _)| k.clone()).collect::<Vec<_>>(),
        expected
    );
    for (_, record) in &found {
        assert_eq!(record.properties.get(key("blob").as_str()), Some(&blob));
    }
}

/// Given alice knows bob since 2019 and likes herself, in DynamoDB, when one batch reads both
/// items of the first edge, the self-loop's out-item and 97 keys of edges that do not exist,
/// then the three items come back with their properties and the missing keys are left out.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn edge_items_are_read_by_key_in_one_batch() {
    let (client, table) = people("edge-batch").await;
    let knows = edge("alice", "knows", "bob");
    let since = props(&[("since", Value::Int(2019))]);
    add_with(&client, &table, &knows, &since).await.unwrap();
    let likes = edge("alice", "likes", "alice");
    add(&client, &table, &likes).await.unwrap();

    let mut keys = vec![
        edge_key(Direction::Out, &knows),
        edge_key(Direction::In, &knows),
        edge_key(Direction::Out, &likes),
    ];
    let missing =
        (0..97).map(|i| edge_key(Direction::Out, &edge("alice", "knows", &format!("x{i:02}"))));
    keys.extend(missing);
    let mut found = get_edges(&client, &table, keys.clone(), Read::Strong)
        .await
        .unwrap();
    found.sort_by(|a, b| a.key.cmp(&b.key));

    let with = |key: &Key, properties: &[(&str, Value)]| EdgeItem {
        key: key.clone(),
        properties: (properties.iter())
            .map(|(k, value)| (key_name(k), value.clone()))
            .collect(),
    };
    let mut expected = vec![
        with(&keys[0], &[("since", Value::Int(2019))]),
        with(&keys[1], &[("since", Value::Int(2019))]),
        with(&keys[2], &[]),
    ];
    expected.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(found, expected);
}

fn key_name(k: &str) -> String {
    key(k).as_str().to_owned()
}

/// Given alice knows bob (since 2019) and carol in DynamoDB, when her knows and likes edges to
/// bob, carol and 148 unknown ids are read by key, then the two knows edges come back with
/// their properties: 2 x 150 = 300 keys in three batch reads and no query; and bob's sources
/// among alice and carol by an incoming knows edge are alice.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn edge_hops_by_key_run_against_dynamodb() {
    let (client, table) = people("edge-hops").await;
    let knows = || Label::parse("knows").unwrap();
    let since = props(&[("since", Value::Int(2019))]);
    add_with(&client, &table, &edge("alice", "knows", "bob"), &since)
        .await
        .unwrap();
    add(&client, &table, &edge("alice", "knows", "carol"))
        .await
        .unwrap();
    let mut targets = vec![v("bob"), v("carol")];
    targets.extend((0..148).map(|i| v(&format!("ghost{i:03}"))));
    let likes = Label::parse("likes").unwrap();

    let (batches, queries) = (Cell::new(0), Cell::new(0));
    let edges = |k| {
        queries.set(queries.get() + 1);
        query_edges(&client, &table, k, Read::Strong)
    };
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let edge_items = |keys| {
        batches.set(batches.get() + 1);
        get_edges(&client, &table, keys, Read::Strong)
    };
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let hop = Traversal::v_unchecked([v("alice")]).out_e_to([knows(), likes], targets);
    let mut found = traversal::edges(
        &hop,
        edges,
        get,
        edge_items,
        query,
        traversal::no_tree_index,
        range,
    )
    .await
    .unwrap();
    found.sort_by(|a, b| a.edge.cmp(&b.edge));
    let expected = vec![
        EdgeWithProperties {
            edge: edge("alice", "knows", "bob"),
            properties: since.clone(),
        },
        EdgeWithProperties {
            edge: edge("alice", "knows", "carol"),
            properties: Properties::new(),
        },
    ];
    assert_eq!(found, expected);
    assert_eq!((batches.get(), queries.get()), (3, 0));

    let from = Traversal::v_unchecked([v("bob")]).in_from([knows()], [v("alice"), v("carol")]);
    assert_eq!(run_ids(&client, &table, &from).await, vec![v("alice")]);
}

/// Given 250 people, each with their number, in DynamoDB, when the vertices terminal returns
/// them all, then each comes back with its properties, read over three batches.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn vertices_beyond_one_batch_are_all_read() {
    let (client, table) = shared_table("batches").await;
    let people: Vec<Vertex> = (0..250)
        .map(|i| vertex(&format!("p{i:03}"), "person", &[("n", Value::Int(i))]))
        .collect();
    for person in &people {
        add_v(&client, &table, person).await.unwrap();
    }

    let all = Traversal::v(people.iter().map(|p| p.id.clone()));
    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);
    let mut found = vertices(
        &all,
        edges,
        get,
        edge_items,
        query,
        traversal::no_tree_index,
        range,
    )
    .await
    .unwrap();
    found.sort_by(|a, b| a.id.cmp(&b.id));
    assert_eq!(found, people);
}

/// Given alice (42) knows bob (30) since 2019 and carol (no age), bob knows the robot dave,
/// and alice likes dave, in DynamoDB, when presence filters, where, not, union and the count,
/// values and group_count terminals run, then each gives the answer worked out by hand.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn filters_unions_and_counts_run_against_dynamodb() {
    let (client, table) = shared_table("filters-union").await;
    for person in [
        vertex("alice", "person", &[("age", Value::Int(42))]),
        vertex("bob", "person", &[("age", Value::Int(30))]),
        vertex("carol", "person", &[]),
        vertex("dave", "robot", &[]),
    ] {
        add_v(&client, &table, &person).await.unwrap();
    }
    let since = props(&[("since", Value::Int(2019))]);
    add_with(&client, &table, &edge("alice", "knows", "bob"), &since)
        .await
        .unwrap();
    for (source, label, target) in [
        ("alice", "knows", "carol"),
        ("bob", "knows", "dave"),
        ("alice", "likes", "dave"),
    ] {
        add(&client, &table, &edge(source, label, target))
            .await
            .unwrap();
    }
    let l = |name: &str| Label::parse(name).unwrap();
    let all = || Traversal::v_unchecked(["alice", "bob", "carol", "dave"].map(v));
    let alice = || Traversal::v_unchecked([v("alice")]);
    let run = async |traversal: &Traversal| run_ids(&client, &table, traversal).await;

    assert_eq!(
        run(&all().has_key(key("age"))).await,
        vec![v("alice"), v("bob")]
    );
    assert_eq!(
        run(&all().has_not(key("age"))).await,
        vec![v("carol"), v("dave")]
    );
    let robot_friend = |b: traversal::Body| b.out(l("knows")).has_label(l("robot"));
    assert_eq!(run(&all().where_(robot_friend)).await, vec![v("bob")]);
    assert_eq!(
        run(&all().not(robot_friend)).await,
        vec![v("alice"), v("carol"), v("dave")]
    );
    let with_self = alice().union(|u| u.branch(|b| b).branch(|b| b.out(l("knows"))));
    assert_eq!(
        run(&with_self).await,
        vec![v("alice"), v("bob"), v("carol")]
    );

    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let query = |k| query_prefix(&client, &table, k, Read::Strong);
    let range = |r| query_range(&client, &table, r, Read::Strong);
    let edge_items = |keys| get_edges(&client, &table, keys, Read::Strong);
    let neighbours = alice().out(None);
    assert_eq!(
        traversal::count(
            &neighbours,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        3
    );
    let oldest_first = all().order(key("age"), Order::Desc);
    assert_eq!(
        traversal::values(
            &oldest_first,
            &key("age"),
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        vec![Value::Int(42), Value::Int(30)]
    );
    assert_eq!(
        traversal::group_count_by_label(
            &neighbours,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        BTreeMap::from([(l("person"), 2), (l("robot"), 1)])
    );
    let reached = Traversal::v_unchecked([v("alice"), v("bob")]).out(None);
    let at = |id: &str| Element::Vertex(v(id));
    assert_eq!(
        traversal::group_count(
            &reached,
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        BTreeMap::from([(at("bob"), 1), (at("carol"), 1), (at("dave"), 2)])
    );
    let knows = alice().out_e(l("knows"));
    assert_eq!(
        traversal::group_count_by(
            &knows,
            &key("since"),
            edges,
            get,
            edge_items,
            query,
            traversal::no_tree_index,
            range
        )
        .await
        .unwrap(),
        BTreeMap::from([(Value::Int(2019), 1)])
    );
}

fn org() -> TreeName {
    TreeName::parse("org").unwrap()
}

/// The org tree: every `has_` edge, parent at the source.
fn org_tree() -> Trees {
    let edges = Labels::prefix(Label::parse("has_").unwrap());
    Trees::parse([(
        org(),
        Tree {
            edges,
            parent: Parent::Source,
            partition_depth: 0,
            edge_labels: Labels::none(),
        },
    )])
    .unwrap()
}

async fn attach(client: &Client, table: &str, e: &Edge) -> Result<(), GraphError> {
    unthrottled(async || {
        let read = |keys| get_vertices(client, table, keys, Read::Strong);
        let write = |w| put_edge(client, table, w);
        attach_planned(client, table, e, read, write).await
    })
    .await
}

/// Adds `e` with the org tree declared, reading the ends with `read` and writing with `write`,
/// so a test can act between the read and the write.
async fn attach_planned<G, GF, F, Fut>(
    client: &Client,
    table: &str,
    e: &Edge,
    read: G,
    write: F,
) -> Result<(), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, grady_db::keys::Record)>, StoreError>>,
    F: FnOnce(EdgeWrite) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let trees = org_tree();
    let edges = |k| query_edges(client, table, k, Read::Strong);
    let reindex = |w| reindex_edges(client, table, w);
    let props = Properties::new();
    add_edge_indexed(e, &props, &trees, read, edges, write, reindex, |k| {
        dynamodb::next_ordinal(client, table, k)
    })
    .await
}

/// Removes `e` as [`attach_planned`] adds one.
async fn detach_planned<G, GF, F, Fut>(
    client: &Client,
    table: &str,
    e: &Edge,
    read: G,
    write: F,
) -> Result<(), GraphError>
where
    G: FnOnce(Vec<Key>) -> GF,
    GF: Future<Output = Result<Vec<(Key, grady_db::keys::Record)>, StoreError>>,
    F: FnOnce(grady_db::keys::EdgeDelete) -> Fut,
    Fut: Future<Output = Result<(), StoreError>>,
{
    let trees = org_tree();
    let edges = |k| query_edges(client, table, k, Read::Strong);
    let reindex = |w| reindex_edges(client, table, w);
    remove_edge_indexed(e, &trees, read, edges, write, reindex).await
}

/// The shared table, holding this test's company acme and zeta, site north, building hall
/// and sensor m1, none in a tree yet.
async fn plant(test: &str) -> (Client, String) {
    let (client, table) = shared_table(test).await;
    for (id, label) in [
        ("acme", "company"),
        ("zeta", "company"),
        ("north", "site"),
        ("hall", "building"),
        ("m1", "sensor"),
    ] {
        add_v(&client, &table, &vertex(id, label, &[]))
            .await
            .unwrap();
    }
    (client, table)
}

/// The place in org stored on `id`'s vertex item: its ancestors, its child count and its path.
async fn place(client: &Client, table: &str, id: &str) -> Place {
    let record = db_get_vertex(client, table, vertex_key(&v(id)), Read::Strong)
        .await
        .unwrap();
    record
        .unwrap()
        .trees
        .get("org")
        .cloned()
        .unwrap_or_default()
}

/// The label on `id`'s membership item in org, if it has one.
async fn member(client: &Client, table: &str, id: &str) -> Option<String> {
    let item = member_item(client, table, "org", id).await?;
    Some(item["lbl"].as_s().unwrap().clone())
}

/// The ancestors and child count in org stored on `id`'s vertex item.
async fn spot(client: &Client, table: &str, id: &str) -> (Vec<String>, u64) {
    let place = place(client, table, id).await;
    (place.ancestors, place.children)
}

/// Given acme, north, hall and m1 in DynamoDB, when acme has_site north, north has_building
/// hall and hall has_sensor m1 are added with the org tree declared, then each vertex item
/// holds its ancestors and child count, and each child a membership item with its label;
/// attaching north again, under zeta, is refused and writes nothing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn attaching_writes_the_tree_state_in_the_edge_transaction() {
    let (client, table) = plant("attach").await;
    for (source, label, target) in [
        ("acme", "has_site", "north"),
        ("north", "has_building", "hall"),
        ("hall", "has_sensor", "m1"),
    ] {
        attach(&client, &table, &edge(source, label, target))
            .await
            .unwrap();
    }

    let place_of = |ancestors: &[&str], children| {
        (
            ancestors.iter().map(|a| ns(a)).collect::<Vec<_>>(),
            children,
        )
    };
    assert_eq!(spot(&client, &table, "acme").await, place_of(&[], 1));
    assert_eq!(spot(&client, &table, "north").await, place_of(&["acme"], 1));
    assert_eq!(
        spot(&client, &table, "m1").await,
        place_of(&["acme", "north", "hall"], 0)
    );
    let labels = [
        ("acme", None),
        ("north", Some("site")),
        ("hall", Some("building")),
        ("m1", Some("sensor")),
    ];
    for (id, label) in labels {
        assert_eq!(member(&client, &table, id).await.as_deref(), label, "{id}");
    }

    let before = place(&client, &table, "north").await;
    assert_eq!(
        attach(&client, &table, &edge("zeta", "has_site", "north")).await,
        Err(GraphError::TreeParentExists(org(), v("north")))
    );
    assert_eq!(place(&client, &table, "north").await, before);
    assert_eq!(
        member(&client, &table, "north").await.as_deref(),
        Some("site")
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "zeta", None).await,
        vec![]
    );
}

/// Given north has_building hall, when acme has_site north is added, then it is refused
/// (north has children); when hall has_sensor m1 is written between the read and the write
/// of zeta has_sensor m1, then the later write is refused as a conflict and writes nothing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_attach_is_refused_for_a_child_with_children_or_a_stale_read() {
    let (client, table) = plant("attach-refused").await;
    attach(&client, &table, &edge("north", "has_building", "hall"))
        .await
        .unwrap();
    assert_eq!(
        attach(&client, &table, &edge("acme", "has_site", "north")).await,
        Err(GraphError::TreeHasChildren(org(), v("north")))
    );

    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let write = |w| async {
        attach(&client, &table, &edge("hall", "has_sensor", "m1"))
            .await
            .unwrap();
        put_edge(&client, &table, w).await
    };
    let stale = edge("zeta", "has_sensor", "m1");
    let found = attach_planned(&client, &table, &stale, get, write).await;
    assert_eq!(found, Err(GraphError::Conflict));
    assert_eq!(place(&client, &table, "zeta").await, Place::default());
    assert_eq!(
        read(&client, &table, Direction::Out, "zeta", None).await,
        vec![]
    );
}

/// Given hall has_sensor m1 added without the org tree in DynamoDB, read for a removal with org
/// declared (m1 not in the tree), when the edge is removed and attached again before the
/// write reaches the adapter, then it is refused as a conflict and writes nothing: m1 stays
/// under hall with its edge and membership item.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_removal_of_an_edge_attached_since_the_read_is_refused() {
    let (client, table) = plant("remove-attached").await;
    let sensor = edge("hall", "has_sensor", "m1");
    add(&client, &table, &sensor).await.unwrap();

    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let write = |w| async {
        detach(&client, &table, &sensor).await.unwrap();
        attach(&client, &table, &sensor).await.unwrap();
        delete_edge(&client, &table, w).await
    };
    let found = detach_planned(&client, &table, &sensor, get, write).await;
    assert_eq!(found, Err(GraphError::Conflict));
    assert_eq!(spot(&client, &table, "m1").await, (vec![ns("hall")], 0));
    assert_eq!(place(&client, &table, "hall").await.children, 1);
    assert_eq!(
        member(&client, &table, "m1").await.as_deref(),
        Some("sensor")
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "hall", None).await,
        vec![sensor]
    );
}

/// Given north, a site, in DynamoDB, read for acme has_site north with org declared, when
/// north is deleted and added again as a building before the write reaches the adapter, then
/// it is refused as a conflict and writes nothing. Given hall has_sensor m1 in org, read for
/// its removal, when m1 is detached, deleted, added again as a meter and attached under hall
/// again before the write, then that is refused as a conflict too and m1 stays a meter below.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_tree_write_whose_child_was_added_again_with_another_label_is_refused() {
    let (client, table) = plant("relabelled").await;
    let none = Indexes::new();
    let again = async |id: &str, label: &str| {
        let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
        let delete = |w| db_delete_vertex(&client, &table, w);
        unthrottled(async || delete_vertex(&v(id), &none, get, delete).await)
            .await
            .unwrap();
        add_v(&client, &table, &vertex(id, label, &[]))
            .await
            .unwrap();
    };
    let get = |keys| get_vertices(&client, &table, keys, Read::Strong);
    let site = edge("acme", "has_site", "north");
    let write = |w| async {
        again("north", "building").await;
        put_edge(&client, &table, w).await
    };
    let found = attach_planned(&client, &table, &site, get, write).await;
    assert_eq!(found, Err(GraphError::Conflict));
    assert_eq!(place(&client, &table, "north").await, Place::default());
    assert_eq!(member(&client, &table, "north").await, None);

    let sensor = edge("hall", "has_sensor", "m1");
    attach(&client, &table, &sensor).await.unwrap();
    let write = |w| async {
        detach(&client, &table, &sensor).await.unwrap();
        again("m1", "meter").await;
        attach(&client, &table, &sensor).await.unwrap();
        delete_edge(&client, &table, w).await
    };
    let found = detach_planned(&client, &table, &sensor, get, write).await;
    assert_eq!(found, Err(GraphError::Conflict));
    assert_eq!(
        member(&client, &table, "m1").await.as_deref(),
        Some("meter")
    );
}

/// The org tree with one index partition per child of a root.
fn org_index() -> Tree {
    Tree {
        partition_depth: 1,
        ..org_tree().get(&org()).unwrap().clone()
    }
}

/// `tree` declared as org.
fn org_indexed(tree: &Tree) -> Trees {
    Trees::parse([(org(), tree.clone())]).unwrap()
}

async fn attach_path(client: &Client, table: &str, e: &Edge) -> Result<(), GraphError> {
    unthrottled(async || {
        let read = |keys| get_vertices(client, table, keys, Read::Strong);
        let edges = |k| query_edges(client, table, k, Read::Strong);
        let write = |w| put_edge(client, table, w);
        let trees = org_indexed(&org_index());
        add_edge_indexed(
            e,
            &Properties::new(),
            &trees,
            read,
            edges,
            write,
            |w| reindex_edges(client, table, w),
            |k| dynamodb::next_ordinal(client, table, k),
        )
        .await
    })
    .await
}

async fn detach_path(client: &Client, table: &str, e: &Edge) -> Result<(), GraphError> {
    unthrottled(async || {
        let read = |keys| get_vertices(client, table, keys, Read::Strong);
        let edges = |k| query_edges(client, table, k, Read::Strong);
        let write = |w| delete_edge(client, table, w);
        let trees = org_indexed(&org_index());
        remove_edge_indexed(e, &trees, read, edges, write, |w| {
            reindex_edges(client, table, w)
        })
        .await
    })
    .await
}

/// The path stored on `id`'s vertex item, attached in the path-indexed tree.
async fn path_of(client: &Client, table: &str, id: &str) -> String {
    let record = db_get_vertex(client, table, vertex_key(&v(id)), Read::Strong);
    let trees = record.await.unwrap().unwrap().trees;
    let path = trees.into_values().find_map(|p| p.path).expect("attached");
    path.as_str().to_owned()
}

/// `id`'s stored path, asserted to be `above`'s (empty under a root) plus one ordinal
/// component: its digit count in base 36, then that many base-36 digits.
async fn path_under(client: &Client, table: &str, id: &str, above: &str) -> String {
    let path = path_of(client, table, id).await;
    let component = path.strip_prefix(above).expect("under its parent");
    let count = component.chars().next().and_then(|c| c.to_digit(36));
    assert!(
        count.is_some_and(|n| n as usize + 1 == component.len())
            && TreePath::parse(component).is_some(),
        "{path}"
    );
    path
}

/// Given acme and north in DynamoDB and the org tree indexed by path
/// When an update of north lands after an attach of north under acme planned after it, and a
/// detach, then an attach, of north each land after an update planned after them
/// Then each late write is refused as a conflict and writes nothing; the attach and the
/// detach each move north's revision on, as does each update: 1, 2, 3, 4.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn path_tree_moves_and_updates_planned_before_each_other_conflict() {
    let (client, table) = plant("path-revision").await;
    let none = Indexes::new();
    let site = edge("acme", "has_site", "north");
    let revision = async || {
        let read = db_get_vertex(&client, &table, vertex_key(&v("north")), Read::Strong);
        read.await.unwrap().unwrap().revision
    };
    let rename = async |name: &str| {
        let changes = [("name", Some(Value::Str(name.into())))];
        update(&client, &table, "north", &changes, &none)
            .await
            .unwrap();
    };
    let get = |k| get_vertices(&client, &table, k, Read::Strong);
    let edges = |k| query_edges(&client, &table, k, Read::Strong);
    let reindex = |w| reindex_edges(&client, &table, w);
    let trees = org_indexed(&org_index());

    let changes: BTreeMap<_, _> = [(key("name"), Some(Value::Str("N".into())))].into();
    let late = update_vertex(
        &v("north"),
        &changes,
        &none,
        &Trees::new(),
        |k| db_get_vertex(&client, &table, k, Read::Strong),
        |w| async {
            attach_path(&client, &table, &site).await.unwrap();
            db_update_vertex(&client, &table, w).await
        },
    )
    .await;
    assert_eq!(late, Err(GraphError::Conflict));
    assert_eq!(revision().await, 1);

    let delete = |w| async {
        rename("S").await;
        delete_edge(&client, &table, w).await
    };
    let late = remove_edge_indexed(&site, &trees, get, edges, delete, reindex);
    assert_eq!(late.await, Err(GraphError::Conflict));
    assert_eq!(revision().await, 2);
    detach_path(&client, &table, &site).await.unwrap();
    assert_eq!(revision().await, 3);

    let put = |w| async {
        rename("T").await;
        put_edge(&client, &table, w).await
    };
    let props = Properties::new();
    let late = add_edge_indexed(&site, &props, &trees, get, edges, put, reindex, |k| {
        dynamodb::next_ordinal(&client, &table, k)
    });
    assert_eq!(late.await, Err(GraphError::Conflict));
    assert_eq!(position(&client, &table, "north").await, None);
    assert_eq!(revision().await, 4);
}

/// `id`'s membership item in `tree`, if it has one.
async fn member_item(
    client: &Client,
    table: &str,
    tree: &str,
    id: &str,
) -> Option<HashMap<String, AttributeValue>> {
    let member = membership_key(&TreeName::parse(tree).unwrap(), &v(id));
    let get = (client.get_item().table_name(table))
        .key("pk", AttributeValue::S(member.pk))
        .key("sk", AttributeValue::S(member.sk))
        .consistent_read(true)
        .send();
    get.await.unwrap().item
}

/// A graph over the shared table with two path-indexed trees, each declaring one edge label:
/// org (`org_edge` edges, parent at the source) declaring weight, site (in edges, parent at
/// the target) declaring feeds.
fn two_trees(client: &Client, table: &str, org_edge: &str) -> Graph {
    let tree_of = |label, parent, declared| Tree {
        edges: Labels::from(Label::parse(label).unwrap()),
        parent,
        partition_depth: 0,
        edge_labels: Labels::from(Label::parse(declared).unwrap()),
    };
    let org_parent = if org_edge == "in" {
        Parent::Target
    } else {
        Parent::Source
    };
    Graph::builder()
        .storage(dynamodb::storage(client.clone(), table))
        .trees(
            Trees::parse([
                (
                    TreeName::parse("org").unwrap(),
                    tree_of(org_edge, org_parent, "weight"),
                ),
                (
                    TreeName::parse("site").unwrap(),
                    tree_of("in", Parent::Target, "feeds"),
                ),
            ])
            .unwrap(),
        )
        .build()
}

/// Given r has a (since 1), a has m, m weight x and m in h, all added before the trees org
/// (has, weight edges indexed) and site (in, the target the parent) were declared
/// When both trees are reindexed from their roots r and h
/// Then org attaches a and m, site attaches m, the tree reads and the weight index find them,
/// the edge keeps its property, and m can be detached and deleted as if built declared.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_tree_declared_late_is_attached_in_dynamodb() {
    let (client, table) = shared_table("late-tree").await;
    let plain = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .build();
    let g = two_trees(&client, &table, "has");
    let none = [] as [(&str, Value); 0];
    for id in ["r", "a", "m", "x", "h"] {
        unthrottled(async || plain.add_vertex(ns(id), "node", none.clone()).await)
            .await
            .unwrap();
    }
    for (source, label, target, since) in [
        ("r", "has", "a", Some(1)),
        ("a", "has", "m", None),
        ("m", "weight", "x", None),
        ("m", "in", "h", None),
    ] {
        let props: Vec<(&str, Value)> = since
            .map(|s| ("since", Value::from(s)))
            .into_iter()
            .collect();
        unthrottled(async || {
            plain
                .add_edge(ns(source), label, ns(target), props.clone())
                .await
        })
        .await
        .unwrap();
    }

    let org = unthrottled(async || g.reindex_tree("org", ns("r")).await).await;
    assert_eq!(org.unwrap(), 2);
    let site = unthrottled(async || g.reindex_tree("site", ns("h")).await).await;
    assert_eq!(site.unwrap(), 1);

    let mut below = g
        .v_unchecked([ns("r")])
        .descendants("org", None)
        .ids()
        .await
        .unwrap();
    below.sort();
    assert_eq!(below, [v("a"), v("m")]);
    let fed = g
        .v_unchecked([ns("h")])
        .descendants("site", None)
        .ids()
        .await
        .unwrap();
    assert_eq!(fed, [v("m")]);
    let weights = g
        .v_unchecked([ns("r")])
        .subtree_out_e("org", "weight")
        .edges()
        .await;
    assert_eq!(weights.unwrap().len(), 1);
    let since = g.v([ns("r")]).out_e("has").has("since", 1).count().await;
    assert_eq!(since.unwrap(), 1);
    let early = g.remove_edge(ns("r"), "has", ns("a")).await;
    assert!(
        matches!(early, Err(GraphError::TreeHasChildren(..))),
        "{early:?}"
    );
    for (source, label, target) in [("m", "in", "h"), ("m", "weight", "x"), ("a", "has", "m")] {
        unthrottled(async || g.remove_edge(ns(source), label, ns(target)).await)
            .await
            .unwrap();
    }
    unthrottled(async || g.delete_vertex(ns("m")).await)
        .await
        .unwrap();
}

/// Given trees org (a has b) and zones (z covers b) in DynamoDB, both declaring weight edges,
/// and b weight m (share 1)
/// When the share becomes 2, then b is detached from zones
/// Then org reads the edge from the out-edge item and zones from the in-edge item, each at b's
/// path there (11) with the new share, and zones loses it with the detach while org keeps it.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn two_trees_index_one_edge_label_in_dynamodb() {
    let (client, table) = shared_table("two-trees-one-label").await;
    let declared = |edges: &str| Tree {
        edges: Labels::from(Label::parse(edges).unwrap()),
        parent: Parent::Source,
        partition_depth: 0,
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
    };
    let trees = Trees::parse([
        (TreeName::parse("org").unwrap(), declared("has")),
        (TreeName::parse("zones").unwrap(), declared("covers")),
    ])
    .unwrap();
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(trees)
        .build();
    let none = [] as [(&str, Value); 0];
    for id in ["a", "b", "z", "m"] {
        unthrottled(async || g.add_vertex(ns(id), "node", none.clone()).await)
            .await
            .unwrap();
    }
    for (source, label, target) in [("a", "has", "b"), ("z", "covers", "b")] {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    unthrottled(async || {
        g.add_edge(ns("b"), "weight", ns("m"), [("share", Value::from(1))])
            .await
    })
    .await
    .unwrap();
    unthrottled(async || {
        g.update_edge(
            ns("b"),
            "weight",
            ns("m"),
            [("share", Some(Value::from(2)))],
        )
        .await
    })
    .await
    .unwrap();
    let from = async |id: &str, tree: &str| {
        let found = g.v_unchecked([ns(id)]).subtree_out_e(tree, "weight");
        (found.edges_with_paths().await.unwrap().into_iter())
            .map(|(e, path)| {
                let share = e.properties.values().next().cloned();
                (e.edge.source, share, path.map(|p| p.as_str().to_owned()))
            })
            .collect::<Vec<_>>()
    };
    let placed = vec![(v("b"), Some(Value::from(2)), Some("11".to_owned()))];

    // A GSI lags its table on real DynamoDB.
    assert_eventually(async || from("a", "org").await, placed.clone()).await;
    assert_eventually(async || from("z", "zones").await, placed.clone()).await;

    unthrottled(async || g.remove_edge(ns("z"), "covers", ns("b")).await)
        .await
        .unwrap();
    assert_eventually(async || from("z", "zones").await, vec![]).await;
    assert_eventually(async || from("a", "org").await, placed).await;
}

/// Given trees org (r has a, r has b, a has m; weight edges indexed) and site (m in h, b in h)
/// in DynamoDB, and m weight x
/// When a moves under b in org, then the root h moves under a new root h2 in site, then m
/// moves under b in site
/// Then a is 1211 and m 121111 under b, with m's weight edge at its new path; in site h is 11
/// under h2, and m 1111 and b 1112 below it; then m is 111211 under b.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_subtree_moves_in_dynamodb() {
    let (client, table) = shared_table("move").await;
    let g = two_trees(&client, &table, "has");
    let none = [] as [(&str, Value); 0];
    for id in ["r", "a", "b", "h", "h2", "x", "m"] {
        unthrottled(async || g.add_vertex(ns(id), "node", none.clone()).await)
            .await
            .unwrap();
    }
    for (source, label, target) in [
        ("r", "has", "a"),
        ("r", "has", "b"),
        ("a", "has", "m"),
        ("m", "in", "h"),
        ("b", "in", "h"),
        ("m", "weight", "x"),
    ] {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    let below = async |id: &str, tree: &str| {
        let mut found = g
            .v_unchecked([ns(id)])
            .descendants(tree, None)
            .ids()
            .await
            .unwrap();
        found.sort();
        found
    };
    let path_in = async |id: &str, tree: &str| {
        let raw = raw_vertex(&client, &table, id).await;
        raw.get(&format!("pth#{tree}"))
            .map(|p| p.as_s().unwrap().clone())
    };
    let weights = async |id: &str| {
        let found = g.v_unchecked([ns(id)]).subtree_out_e("org", "weight");
        (found.edges_with_paths().await.unwrap().into_iter())
            .map(|(e, path)| (e.edge.source, path.map(|p| p.as_str().to_owned())))
            .collect::<Vec<_>>()
    };

    unthrottled(async || g.move_subtree("org", ns("a"), ns("b"), "has").await)
        .await
        .unwrap();
    unthrottled(async || g.move_subtree("site", ns("h"), ns("h2"), "in").await)
        .await
        .unwrap();

    assert_eq!(path_in("a", "org").await.as_deref(), Some("1211"));
    assert_eq!(path_in("m", "org").await.as_deref(), Some("121111"));
    // A GSI lags its table on real DynamoDB.
    assert_eventually(async || below("b", "org").await, vec![v("a"), v("m")]).await;
    assert_eventually(
        async || weights("b").await,
        vec![(v("m"), Some("121111".into()))],
    )
    .await;
    assert_eq!(path_in("h", "site").await.as_deref(), Some("11"));
    assert_eq!(path_in("m", "site").await.as_deref(), Some("1111"));
    assert_eq!(path_in("b", "site").await.as_deref(), Some("1112"));
    assert_eventually(
        async || below("h2", "site").await,
        vec![v("b"), v("h"), v("m")],
    )
    .await;

    // site's parent is the edge's target: m in h becomes m in b.
    unthrottled(async || g.move_subtree("site", ns("m"), ns("b"), "in").await)
        .await
        .unwrap();
    assert_eq!(path_in("m", "site").await.as_deref(), Some("111211"));
    assert_eventually(async || below("b", "site").await, vec![v("m")]).await;
    assert_eventually(async || below("h", "site").await, vec![v("b"), v("m")]).await;
}

/// Given two path-indexed trees on the same GSIs in DynamoDB: org (r has a, r has b, a has m)
/// and site (m in h, b in h), m and b in both, m with a weight and a feeds edge to x
/// When m's name is updated, then m is detached from site
/// Then each tree's descendants, children and label reads hold only its members, each edge
/// comes with m's path in the tree declaring its label; the update rewrites both membership
/// items; the detach drops site's alone, so org still finds m and site no longer does.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn two_path_indexed_trees_share_the_gsis_in_dynamodb() {
    let (client, table) = shared_table("two-trees").await;
    let g = two_trees(&client, &table, "has");
    let none = [] as [(&str, Value); 0];
    for (id, label) in [
        ("r", "node"),
        ("a", "node"),
        ("b", "node"),
        ("h", "hall"),
        ("x", "node"),
    ] {
        unthrottled(async || g.add_vertex(ns(id), label, none.clone()).await)
            .await
            .unwrap();
    }
    unthrottled(async || {
        g.add_vertex(ns("m"), "meter", [("name", Value::from("m"))])
            .await
    })
    .await
    .unwrap();
    for (source, label, target) in [
        ("r", "has", "a"),
        ("r", "has", "b"),
        ("a", "has", "m"),
        ("m", "in", "h"),
        ("b", "in", "h"),
        ("m", "weight", "x"),
        ("m", "feeds", "x"),
    ] {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    let ids = |ids: &[&str]| ids.iter().map(|id| v(id)).collect::<Vec<_>>();
    let sorted = |found: Result<Vec<VertexId>, GraphError>| {
        let mut found = found.unwrap();
        found.sort();
        found
    };
    let below = async |id: &str, tree: &str, label: Option<&str>| {
        let label = label.map(|l| Label::parse(l).unwrap());
        sorted(g.v_unchecked([ns(id)]).descendants(tree, label).ids().await)
    };
    let kids = async |id: &str, tree: &str| {
        sorted(g.v_unchecked([ns(id)]).children(tree, None).ids().await)
    };
    let path_in = async |tree: &str| {
        let raw = raw_vertex(&client, &table, "m").await;
        raw.get(&format!("pth#{tree}"))
            .map(|p| p.as_s().unwrap().clone())
    };
    let from = async |id: &str, tree: &str, label: &str| {
        let found = g.v_unchecked([ns(id)]).subtree_out_e(tree, label);
        (found.edges_with_paths().await.unwrap().into_iter())
            .map(|(e, path)| (e.edge.source, path.map(|p| p.as_str().to_owned())))
            .collect::<Vec<_>>()
    };
    let name_in = async |tree: &str| {
        let item = member_item(&client, &table, tree, "m").await;
        item.and_then(|i| i.get("name").cloned())
    };

    // A GSI lags its table on real DynamoDB.
    assert_eventually(
        async || below("r", "org", None).await,
        ids(&["a", "b", "m"]),
    )
    .await;
    assert_eventually(async || below("h", "site", None).await, ids(&["b", "m"])).await;
    assert_eq!(below("r", "site", None).await, ids(&[]));
    assert_eq!(below("h", "site", Some("meter")).await, ids(&["m"]));
    assert_eq!(below("r", "org", Some("meter")).await, ids(&["m"]));
    assert_eq!(kids("a", "org").await, ids(&["m"]));
    assert_eq!(kids("h", "site").await, ids(&["b", "m"]));
    assert_eq!(kids("h", "org").await, ids(&[]));
    let (org_path, site_path) = (path_in("org").await, path_in("site").await);
    assert_ne!(org_path, site_path);
    assert_eventually(
        async || from("r", "org", "weight").await,
        vec![(v("m"), org_path.clone())],
    )
    .await;
    assert_eventually(
        async || from("h", "site", "feeds").await,
        vec![(v("m"), site_path)],
    )
    .await;

    unthrottled(async || {
        g.update_vertex(ns("m"), [("name", Some(Value::from("meter m")))])
            .await
    })
    .await
    .unwrap();
    let renamed = Some(AttributeValue::S("meter m".into()));
    assert_eq!(name_in("org").await, renamed);
    assert_eq!(name_in("site").await, renamed);

    unthrottled(async || g.remove_edge(ns("m"), "in", ns("h")).await)
        .await
        .unwrap();
    assert_eq!(member_item(&client, &table, "site", "m").await, None);
    assert_eq!(name_in("org").await, renamed);
    assert_eq!(path_in("site").await, None);
    assert_eq!(path_in("org").await, org_path);
    assert_eventually(async || below("h", "site", None).await, ids(&["b"])).await;
    let named = async || {
        g.v_unchecked([ns("r")])
            .descendants("org", "meter")
            .values("name")
            .await
    };
    assert_eventually(named, Ok(vec![Value::from("meter m")])).await;
}

/// Given org and site both made of in edges and path-indexed in DynamoDB, org declaring weight
/// edges and site feeds edges, m with two of each
/// When m in h is added, then m's name is updated, then the edge is removed
/// Then the one edge attaches m in both trees in one transaction (one revision step) with its
/// edges' keys, the update rewrites both membership items and the removal detaches m from
/// both.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn one_edge_attaches_in_two_path_indexed_trees_in_dynamodb() {
    let (client, table) = shared_table("two-trees-edge").await;
    let g = two_trees(&client, &table, "in");
    let none = [] as [(&str, Value); 0];
    for (id, label) in [("h", "hall"), ("x", "node"), ("y", "node")] {
        unthrottled(async || g.add_vertex(ns(id), label, none.clone()).await)
            .await
            .unwrap();
    }
    unthrottled(async || {
        g.add_vertex(ns("m"), "meter", [("name", Value::from("m"))])
            .await
    })
    .await
    .unwrap();
    for (label, target) in [
        ("weight", "x"),
        ("weight", "y"),
        ("feeds", "x"),
        ("feeds", "y"),
    ] {
        unthrottled(async || g.add_edge(ns("m"), label, ns(target), none.clone()).await)
            .await
            .unwrap();
    }
    let revision = async || {
        let raw = raw_vertex(&client, &table, "m").await;
        raw["rev"].as_n().unwrap().parse::<u64>().unwrap()
    };
    let indexed = async |tree: &str, label: &str| {
        g.v_unchecked([ns("h")])
            .subtree_out_e(tree, label)
            .count()
            .await
    };
    let name_in = async |tree: &str| {
        let item = member_item(&client, &table, tree, "m").await;
        item.and_then(|i| i.get("name").cloned())
    };

    unthrottled(async || g.add_edge(ns("m"), "in", ns("h"), none.clone()).await)
        .await
        .unwrap();
    assert_eq!(revision().await, 1);
    assert_eventually(async || indexed("org", "weight").await, Ok(2)).await;
    assert_eventually(async || indexed("site", "feeds").await, Ok(2)).await;

    unthrottled(async || {
        g.update_vertex(ns("m"), [("name", Some(Value::from("meter m")))])
            .await
    })
    .await
    .unwrap();
    let renamed = Some(AttributeValue::S("meter m".into()));
    assert_eq!(name_in("org").await, renamed);
    assert_eq!(name_in("site").await, renamed);

    unthrottled(async || g.remove_edge(ns("m"), "in", ns("h")).await)
        .await
        .unwrap();
    assert_eq!(revision().await, 3);
    assert_eq!(member_item(&client, &table, "org", "m").await, None);
    assert_eq!(member_item(&client, &table, "site", "m").await, None);
    assert_eventually(async || indexed("org", "weight").await, Ok(0)).await;
    assert_eventually(async || indexed("site", "feeds").await, Ok(0)).await;
}

/// `id`'s keys in the path-indexed tree, held by its membership item, its path also on its
/// vertex item (`pth#org`); `None` with neither.
async fn position(client: &Client, table: &str, id: &str) -> Option<IndexKeys> {
    let member = membership_key(&org(), &v(id));
    let get = (client.get_item().table_name(table))
        .key("pk", AttributeValue::S(member.pk))
        .key("sk", AttributeValue::S(member.sk))
        .consistent_read(true)
        .send();
    let keys = get.await.unwrap().item.map(|item| {
        let text = |name: &str| item[name].as_s().unwrap().clone();
        IndexKeys {
            path: TreePath::parse(&text("tpth")).unwrap(),
            subtree: text("sbtr"),
            labels: text("lblx"),
            children: text("prnt"),
            sibling: text("chld"),
        }
    });
    let path = place(client, table, id).await.path;
    assert_eq!(
        path,
        keys.as_ref().map(|k| k.path.clone()),
        "{id}'s pth#org"
    );
    keys
}

/// Given acme, north, hall, m1 and zeta in DynamoDB and the org tree indexed by path
/// When acme has_site north, north has_building hall and acme has_sensor m1 are added
/// Then each child's membership item holds its index keys, its path (one ordinal component a
/// level) also on its vertex item, acme no
/// #nxt; detached, m1 holds no index key; an attach under acme
/// computed before m1 was detached and attached again succeeds, as siblings do not conflict; an
/// attach under m1 computed before m1 moved conflicts and writes nothing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_path_tree_keeps_its_index_keys_on_the_membership_items() {
    let (client, table) = plant("path-attach").await;
    for (source, label, target) in [
        ("acme", "has_site", "north"),
        ("north", "has_building", "hall"),
        ("acme", "has_sensor", "m1"),
    ] {
        attach_path(&client, &table, &edge(source, label, target))
            .await
            .unwrap();
    }

    let id = |id: &str| escape(&ns(id));
    let keys = |p: Option<IndexKeys>| {
        let k = p.expect("attached");
        [
            k.path.as_str().to_owned(),
            k.subtree,
            k.labels,
            k.children,
            k.sibling,
        ]
    };
    let acme = id("acme");
    let north = path_under(&client, &table, "north", "").await;
    let hall = path_under(&client, &table, "hall", &north).await;
    assert_eq!(
        keys(position(&client, &table, "north").await),
        [
            north.clone(),
            format!("S#org#{}", id("north")),
            format!("L#org#{}#site", id("north")),
            format!("K#org#{acme}"),
            format!("site#{}", id("north"))
        ]
    );
    assert_eq!(
        keys(position(&client, &table, "hall").await),
        [
            hall,
            format!("S#org#{}", id("north")),
            format!("L#org#{}#building", id("north")),
            format!("K#org#{}", id("north")),
            format!("building#{}", id("hall"))
        ]
    );
    let m1 = path_under(&client, &table, "m1", "").await;
    assert_ne!(m1, north);
    assert_eq!(position(&client, &table, "acme").await, None);
    assert!(
        !raw_vertex(&client, &table, "acme")
            .await
            .contains_key("#nxt")
    );
    assert_eq!(
        place(&client, &table, "hall").await.ancestors,
        [ns("acme"), ns("north")]
    );

    let stale_keys = vec![vertex_key(&v("acme")), vertex_key(&v("zeta"))];
    let stale = get_vertices(&client, &table, stale_keys, Read::Strong)
        .await
        .unwrap();
    let sensor = edge("acme", "has_sensor", "m1");
    detach_path(&client, &table, &sensor).await.unwrap();
    assert_eq!(position(&client, &table, "m1").await, None);
    attach_path(&client, &table, &sensor).await.unwrap();
    assert_ne!(path_under(&client, &table, "m1", "").await, m1);
    let late = add_edge_indexed(
        &edge("acme", "has_company", "zeta"),
        &Properties::new(),
        &org_indexed(&org_index()),
        |_| std::future::ready(Ok(stale)),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(late, Ok(()));
    path_under(&client, &table, "zeta", "").await;
    let company = edge("acme", "has_company", "zeta");
    detach_path(&client, &table, &company).await.unwrap();

    // m1, read under one path, is moved to another (same ancestors) before zeta attaches under it.
    let stale_keys = vec![vertex_key(&v("m1")), vertex_key(&v("zeta"))];
    let stale = get_vertices(&client, &table, stale_keys, Read::Strong)
        .await
        .unwrap();
    detach_path(&client, &table, &sensor).await.unwrap();
    attach_path(&client, &table, &sensor).await.unwrap();
    let late = add_edge_indexed(
        &edge("m1", "has_company", "zeta"),
        &Properties::new(),
        &org_indexed(&org_index()),
        |_| std::future::ready(Ok(stale)),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(late, Err(GraphError::Conflict));
    attach_path(&client, &table, &edge("m1", "has_company", "zeta"))
        .await
        .unwrap();
    let m1 = path_of(&client, &table, "m1").await;
    path_under(&client, &table, "zeta", &m1).await;
}

/// `id`'s vertex item as stored, read strongly.
async fn raw_vertex(client: &Client, table: &str, id: &str) -> HashMap<String, AttributeValue> {
    let key = vertex_key(&v(id));
    let raw = (client.get_item().table_name(table))
        .key("pk", AttributeValue::S(key.pk))
        .key("sk", AttributeValue::S(key.sk))
        .consistent_read(true)
        .send();
    raw.await.unwrap().item.unwrap()
}

/// Given acme and west (a site with 3 floors) in DynamoDB and the org tree indexed by path,
/// one partition per child of a root
/// When west is attached under acme, then detached
/// Then attached, west's membership item (its partition, T#org) holds its label, its floors and
/// its index keys (heading its own partition, under acme) and nothing else; detached, it is gone.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_path_tree_attach_puts_the_membership_item_in_dynamodb() {
    let (client, table) = plant("path-member").await;
    let west = vertex("west", "site", &[("floors", Value::Int(3))]);
    add_v(&client, &table, &west).await.unwrap();
    let site = edge("acme", "has_site", "west");
    let member = membership_key(&org(), &v("west"));
    let raw = async || {
        let get = (client.get_item().table_name(&table))
            .key("pk", AttributeValue::S(member.pk.clone()))
            .key("sk", AttributeValue::S(member.sk.clone()))
            .consistent_read(true)
            .send();
        get.await.unwrap().item
    };

    attach_path(&client, &table, &site).await.unwrap();
    let (acme, west) = (escape(&ns("acme")), escape(&ns("west")));
    let s = |text: &str| AttributeValue::S(text.to_owned());
    let path = path_under(&client, &table, "west", "").await;
    let expected = HashMap::from([
        ("pk".to_owned(), s(&format!("V#{west}"))),
        ("sk".to_owned(), s("T#org")),
        ("lbl".to_owned(), s("site")),
        (
            key("floors").as_str().to_owned(),
            AttributeValue::N("3".into()),
        ),
        ("tpth".to_owned(), s(&path)),
        ("sbtr".to_owned(), s(&format!("S#org#{west}"))),
        ("lblx".to_owned(), s(&format!("L#org#{west}#site"))),
        ("prnt".to_owned(), s(&format!("K#org#{acme}"))),
        ("chld".to_owned(), s(&format!("site#{west}"))),
    ]);
    assert_eq!(raw().await, Some(expected));
    detach_path(&client, &table, &site).await.unwrap();
    assert_eq!(raw().await, None);
}

/// Given acme and west in DynamoDB and the org tree indexed by path
/// When west is attached under acme, then detached
/// Then attached, west's vertex item holds its path under pth#org, none of the GSI keys, and
/// reads it back in its place in org; detached, it holds none.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_path_tree_vertex_keeps_its_path_in_dynamodb() {
    let (client, table) = plant("path-pth").await;
    add_v(&client, &table, &vertex("west", "site", &[]))
        .await
        .unwrap();
    let site = edge("acme", "has_site", "west");

    attach_path(&client, &table, &site).await.unwrap();
    let path = path_under(&client, &table, "west", "").await;
    let raw = raw_vertex(&client, &table, "west").await;
    assert_eq!(raw.get("pth#org"), Some(&AttributeValue::S(path.clone())));
    for name in ["tpth", "sbtr", "lblx", "prnt", "chld"] {
        assert!(!raw.contains_key(name), "{name} on the vertex item");
    }
    let attached = place(&client, &table, "west").await.path;
    assert_eq!(attached.map(|p| p.as_str().to_owned()), Some(path));
    detach_path(&client, &table, &site).await.unwrap();
    let raw = raw_vertex(&client, &table, "west").await;
    assert_eq!(raw.get("pth#org"), None);
    assert_eq!(place(&client, &table, "west").await.path, None);
}

/// Given west (a site) attached under acme in DynamoDB, the org tree indexed by path, one
/// partition per child of a root
/// When the subtree, labels and children indexes are read where west is
/// Then each yields west's membership item (its partition, T#org), not its vertex item.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn the_tree_indexes_yield_the_membership_items_in_dynamodb() {
    let (client, table) = plant("path-member-read").await;
    add_v(&client, &table, &vertex("west", "site", &[]))
        .await
        .unwrap();
    attach_path(&client, &table, &edge("acme", "has_site", "west"))
        .await
        .unwrap();
    let member = membership_key(&org(), &v("west"));
    let site = Label::parse("site").unwrap();

    for (index, partition) in [
        (TreeIndex::Subtree, subtree_partition(&org(), &v("west"))),
        (
            TreeIndex::Labels,
            label_partition(&org(), &v("west"), &site),
        ),
        (TreeIndex::Children, children_partition(&org(), &v("acme"))),
    ] {
        let query = IndexQuery {
            index,
            partition,
            prefix: String::new(),
        };
        let keys = async || {
            let found = query_index(&client, &table, query.clone()).await.unwrap();
            found.into_iter().map(|i| i.key).collect::<Vec<_>>()
        };
        assert_eventually(keys, vec![member.clone()]).await;
    }
}

/// Given west (a site with 3 floors) attached under acme in DynamoDB, the org tree indexed by
/// path
/// When west's floors are set to 4 and a name W (equality-indexed) added, then both removed
/// Then her membership item's copy follows each update (a removal-only update included), its
/// label and index keys unchanged, and the name's index item comes and goes with it.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_update_rewrites_the_membership_item_in_dynamodb() {
    let (client, table) = plant("path-member-update").await;
    let west = vertex("west", "site", &[("floors", Value::Int(3))]);
    add_v(&client, &table, &west).await.unwrap();
    attach_path(&client, &table, &edge("acme", "has_site", "west"))
        .await
        .unwrap();
    let member = membership_key(&org(), &v("west"));
    let raw = async || {
        let get = (client.get_item().table_name(&table))
            .key("pk", AttributeValue::S(member.pk.clone()))
            .key("sk", AttributeValue::S(member.sk.clone()))
            .consistent_read(true)
            .send();
        get.await.unwrap().item.unwrap()
    };
    let attached = raw().await;
    let (floors, name) = (
        key("floors").as_str().to_owned(),
        key("name").as_str().to_owned(),
    );
    let named = Indexes::from([(key("name"), IndexKind::Equality)]);
    let index = Key {
        pk: format!("P#{name}#S#W"),
        sk: "V#".into(),
    };
    let indexed = async || {
        let found = query_prefix(&client, &table, index.clone(), Read::Strong).await;
        found.unwrap().len()
    };

    let changes = [("floors", Some(Value::Int(4))), ("name", Some("W".into()))];
    update(&client, &table, "west", &changes, &named)
        .await
        .unwrap();
    assert_eq!(indexed().await, 1);
    let mut expected = attached.clone();
    expected.insert(floors.clone(), AttributeValue::N("4".into()));
    expected.insert(name.clone(), AttributeValue::S("W".into()));
    assert_eq!(raw().await, expected);
    update(
        &client,
        &table,
        "west",
        &[("floors", None), ("name", None)],
        &named,
    )
    .await
    .unwrap();
    assert_eq!(indexed().await, 0);
    expected.remove(&floors);
    expected.remove(&name);
    assert_eq!(raw().await, expected);
}

/// Given west (3 floors) attached under acme in DynamoDB, its membership item lost
/// When west's floors are set to 4
/// Then it is refused as a storage error, not a missing vertex; west keeps 3 floors and no
/// membership item is made.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_update_does_not_recreate_a_lost_membership_item_in_dynamodb() {
    let (client, table) = plant("path-member-lost").await;
    let west = vertex("west", "site", &[("floors", Value::Int(3))]);
    add_v(&client, &table, &west).await.unwrap();
    attach_path(&client, &table, &edge("acme", "has_site", "west"))
        .await
        .unwrap();
    let member = membership_key(&org(), &v("west"));
    let item = || {
        [
            ("pk", AttributeValue::S(member.pk.clone())),
            ("sk", AttributeValue::S(member.sk.clone())),
        ]
    };
    let [(pk, p), (sk, s)] = item();
    let delete = client
        .delete_item()
        .table_name(&table)
        .key(pk, p)
        .key(sk, s);
    delete.send().await.unwrap();

    let changes = [("floors", Some(Value::Int(4)))];
    let got = update(&client, &table, "west", &changes, &Indexes::new()).await;
    let missing = format!("membership item {member:?} is missing");
    assert_eq!(got, Err(GraphError::Storage(missing)));
    assert_eq!(read_v(&client, &table, "west").await, Some(west));
    let [(pk, p), (sk, s)] = item();
    let get = client.get_item().table_name(&table).key(pk, p).key(sk, s);
    assert_eq!(get.consistent_read(true).send().await.unwrap().item, None);
}

/// Attaches as the code before ULID components did: the child at the ordinal path `old`,
/// written in place of the path the attach would give, and the parent's `#nxt` set to
/// `next`, as that code counted its children.
async fn attach_at_ordinal(client: &Client, table: &str, e: &Edge, old: &str, next: u64) {
    let put = |mut w: EdgeWrite| {
        for i in w.attach.iter_mut().map(|a| &mut a.index) {
            i.keys.path = TreePath::parse(old).unwrap();
        }
        put_edge(client, table, w)
    };
    add_edge_indexed(
        e,
        &Properties::new(),
        &org_indexed(&org_index()),
        |keys| get_vertices(client, table, keys, Read::Strong),
        |k| query_edges(client, table, k, Read::Strong),
        put,
        |w| reindex_edges(client, table, w),
        |k| dynamodb::next_ordinal(client, table, k),
    )
    .await
    .unwrap();
    let parent = vertex_key(&e.source);
    (client.update_item().table_name(table))
        .key("pk", AttributeValue::S(parent.pk))
        .key("sk", AttributeValue::S(parent.sk))
        .update_expression("SET #nxt = :next")
        .expression_attribute_names("#nxt", "#nxt")
        .expression_attribute_values(":next", AttributeValue::N(next.to_string()))
        .send()
        .await
        .unwrap();
}

/// Given acme over north at the ordinal path 10 and north over hall at 1010, written as the
/// code before ULID components did, acme and north each with the #nxt counter it left
/// When m1 is attached under north and zeta under hall now
/// Then acme and north read as before; m1 and zeta get counted components below the old paths;
/// descendants and children from the GSIs hold old and new paths alike; north's #nxt is left
/// as it was.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_tree_with_ordinal_paths_grows_with_counted_components_in_dynamodb() {
    let (client, table) = plant("path-ordinal").await;
    attach_at_ordinal(&client, &table, &edge("acme", "has_site", "north"), "10", 1).await;
    attach_at_ordinal(
        &client,
        &table,
        &edge("north", "has_building", "hall"),
        "1010",
        1,
    )
    .await;
    assert_eq!(position(&client, &table, "acme").await, None);
    assert_eq!(path_of(&client, &table, "north").await, "10");

    attach_path(&client, &table, &edge("north", "has_sensor", "m1"))
        .await
        .unwrap();
    attach_path(&client, &table, &edge("hall", "has_company", "zeta"))
        .await
        .unwrap();
    path_under(&client, &table, "m1", "10").await;
    path_under(&client, &table, "zeta", "1010").await;
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&org_index()))
        .build();
    let ids = |ids: &[&str]| ids.iter().map(|id| v(id)).collect::<Vec<_>>();
    let sorted = |found: Result<Vec<VertexId>, GraphError>| {
        let mut found = found.unwrap();
        found.sort();
        found
    };
    let below =
        async |id: &str| sorted(g.v_unchecked([ns(id)]).descendants("org", None).ids().await);
    // A GSI lags its table on real DynamoDB.
    let all = ids(&["hall", "m1", "north", "zeta"]);
    assert_eventually(async || below("acme").await, all).await;
    assert_eq!(below("north").await, ids(&["hall", "m1", "zeta"]));
    let children = g
        .v_unchecked([ns("north")])
        .children("org", None)
        .ids()
        .await;
    assert_eq!(sorted(children), ids(&["hall", "m1"]));
    let next = raw_vertex(&client, &table, "north")
        .await
        .get("#nxt")
        .cloned();
    assert_eq!(next, Some(AttributeValue::N("1".into())));
}

/// Given acme over north (over hall), one index partition per child of a root, in DynamoDB,
/// the index declaring "weight": weight edges north -> m1 (share 0.5 and a split map), hall ->
/// m1 and acme -> m1, and north feeds m1, a label not declared
/// Then the weight edges of a subtree come from the labels GSI with their properties and their
/// sources' paths: from north (heading its partition) north's and hall's, from hall hall's, from
/// the root acme north's and hall's but not its own; "feeds" has no index partition; a removed
/// edge leaves it; an edge computed from a read of zeta before zeta was attached conflicts.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn declared_edges_are_read_by_subtree_from_the_labels_gsi() {
    let (client, table) = plant("edge-index").await;
    let weighted = Tree {
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
        ..org_index()
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&weighted))
        .build();
    let float = |f: f64| Value::Float(Float::parse(f).unwrap());
    let split = Value::Map(BTreeMap::from([(
        "electricity#cooling".to_owned(),
        float(0.25),
    )]));
    let shared = [("share", float(0.5)), ("split", split)];
    let none = [] as [(&str, Value); 0];
    for (source, label, target, properties) in [
        ("acme", "has_site", "north", &none[..]),
        ("north", "has_building", "hall", &none[..]),
        ("north", "weight", "m1", &shared[..]),
        ("hall", "weight", "m1", &none[..]),
        ("acme", "weight", "m1", &none[..]),
        ("north", "feeds", "m1", &none[..]),
    ] {
        let properties = properties.to_vec();
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), properties.clone())
                .await
        })
        .await
        .unwrap();
    }
    let from = async |id: &str| {
        let found = g.v_unchecked([ns(id)]).subtree_out_e("org", "weight");
        let mut found: Vec<(String, Option<String>, EdgeWithProperties)> =
            (found.edges_with_paths().await.unwrap().into_iter())
                .map(|(e, path)| {
                    (
                        e.edge.source.as_str().to_owned(),
                        path.map(|p| p.as_str().to_owned()),
                        e,
                    )
                })
                .collect();
        found.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        found
    };
    let sources = |found: &[(String, Option<String>, EdgeWithProperties)]| {
        (found.iter())
            .map(|(s, p, _)| (s.clone(), p.clone()))
            .collect::<Vec<_>>()
    };
    let at = |id: &str, path: &str| (ns(id), Some(path.to_owned()));

    let north_path = path_under(&client, &table, "north", "").await;
    let hall = path_under(&client, &table, "hall", &north_path).await;
    let in_north = vec![at("hall", &hall), at("north", &north_path)];
    assert_eventually(async || sources(&from("north").await), in_north).await;
    let north = from("north").await;
    let expected: Properties = shared
        .iter()
        .map(|(k, value)| (PropertyKey::parse(k).unwrap(), value.clone()))
        .collect();
    assert_eq!(north[1].2.properties, expected);
    assert_eq!(north[1].2.edge, edge("north", "weight", "m1"));
    assert_eq!(sources(&from("hall").await), [at("hall", &hall)]);
    assert_eq!(
        sources(&from("acme").await),
        [at("hall", &hall), at("north", &north_path)]
    );
    let feeds = IndexQuery {
        index: TreeIndex::Edges,
        partition: edge_partition(&org(), &v("north"), &Label::parse("feeds").unwrap()),
        prefix: String::new(),
    };
    assert_eq!(query_index(&client, &table, feeds).await, Ok(Vec::new()));

    unthrottled(async || g.remove_edge(ns("hall"), "weight", ns("m1")).await)
        .await
        .unwrap();
    assert_eventually(
        async || sources(&from("north").await),
        vec![at("north", &north_path)],
    )
    .await;

    let stale_keys = vec![vertex_key(&v("zeta")), vertex_key(&v("m1"))];
    let stale = get_vertices(&client, &table, stale_keys, Read::Strong)
        .await
        .unwrap();
    attach_path(&client, &table, &edge("acme", "has_company", "zeta"))
        .await
        .unwrap();
    let late = add_edge_indexed(
        &edge("zeta", "weight", "m1"),
        &Properties::new(),
        &org_indexed(&weighted),
        |_| std::future::ready(Ok(stale)),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(late, Err(GraphError::Conflict));
    assert_eq!(sources(&from("zeta").await), []);
    unthrottled(async || {
        g.add_edge(ns("zeta"), "weight", ns("m1"), none.clone())
            .await
    })
    .await
    .unwrap();
    let zeta = path_under(&client, &table, "zeta", "").await;
    assert_eventually(
        async || sources(&from("zeta").await),
        vec![at("zeta", &zeta)],
    )
    .await;
}

/// Given acme over north, one index partition per child of a root, in DynamoDB, the index
/// declaring "weight", and m1 and hall outside the tree with weight edges to zeta
/// When m1 is attached under north, then detached, and hall attached under north from a read
/// made before hall gained a second weight edge
/// Then attached, m1's edge is read from north with m1's path; detached, from neither
/// north nor m1; hall's stale attach conflicts and writes nothing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn declared_edges_follow_their_source_in_dynamodb() {
    let (client, table) = plant("edge-reindex").await;
    let weighted = Tree {
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
        ..org_index()
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&weighted))
        .build();
    let none = [] as [(&str, Value); 0];
    let add = async |source: &str, label: &str, target: &str| {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
    };
    for (source, label, target) in [
        ("acme", "has_site", "north"),
        ("m1", "weight", "zeta"),
        ("hall", "weight", "zeta"),
    ] {
        add(source, label, target).await.unwrap();
    }
    let from = async |id: &str| {
        let found = g.v_unchecked([ns(id)]).subtree_out_e("org", "weight");
        let found = found.edges_with_paths().await.unwrap().into_iter();
        let found = found.map(|(e, path)| (e.edge.source, path.map(|p| p.as_str().to_owned())));
        found.collect::<Vec<_>>()
    };

    add("north", "has_sensor", "m1").await.unwrap();
    let north = path_of(&client, &table, "north").await;
    let m1 = vec![(
        v("m1"),
        Some(path_under(&client, &table, "m1", &north).await),
    )];
    assert_eventually(async || from("north").await, m1).await;
    unthrottled(async || g.remove_edge(ns("north"), "has_sensor", ns("m1")).await)
        .await
        .unwrap();
    assert_eventually(async || from("north").await, vec![]).await;
    assert_eq!(from("m1").await, []);

    let stale_keys = vec![vertex_key(&v("north")), vertex_key(&v("hall"))];
    let stale = get_vertices(&client, &table, stale_keys, Read::Strong)
        .await
        .unwrap();
    add("hall", "weight", "m1").await.unwrap();
    let late = add_edge_indexed(
        &edge("north", "has_building", "hall"),
        &Properties::new(),
        &org_indexed(&weighted),
        |_| std::future::ready(Ok(stale)),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(late, Err(GraphError::Conflict));
    assert_eq!(position(&client, &table, "hall").await, None);
}

/// Given a tree "part" whose edges "part_of" point from child to parent in DynamoDB, indexed by
/// path with "part_of" declared as an edge label
/// When hall is attached in north, then detached
/// Then attached, the tree edge itself carries hall's new path; the detach, which deletes
/// that edge, does not also update it, and leaves nothing indexed.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_tree_edge_from_its_child_is_indexed_in_dynamodb() {
    let (client, table) = plant("edge-child").await;
    let part = TreeName::parse("part").unwrap();
    let part_of = Label::parse("part_of").unwrap();
    let tree = Tree {
        edges: Labels::from(part_of.clone()),
        parent: Parent::Target,
        partition_depth: 0,
        edge_labels: Labels::from(part_of),
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(Trees::parse([(part.clone(), tree)]).unwrap())
        .build();
    let none = [] as [(&str, Value); 0];

    unthrottled(async || {
        g.add_edge(ns("hall"), "part_of", ns("north"), none.clone())
            .await
    })
    .await
    .unwrap();
    let found = async || {
        let found = g
            .v_unchecked([ns("north")])
            .subtree_out_e("part", "part_of");
        let found = found.edges_with_paths().await.unwrap();
        (found.into_iter())
            .map(|(e, path)| (e.edge, path.map(|p| p.as_str().to_owned())))
            .collect::<Vec<_>>()
    };
    let hall = vec![(
        edge("hall", "part_of", "north"),
        Some(path_under(&client, &table, "hall", "").await),
    )];
    assert_eventually(found, hall).await;
    unthrottled(async || g.remove_edge(ns("hall"), "part_of", ns("north")).await)
        .await
        .unwrap();
    let count = async || {
        let found = g
            .v_unchecked([ns("north")])
            .subtree_out_e("part", "part_of");
        found.count().await
    };
    assert_eventually(count, Ok(0)).await;
}

/// Given hall part_of north in DynamoDB, added before the tree "part" was declared, so hall is
/// not attached
/// When the same edge is added again with "part" declared, path-indexed with "part_of" as an
/// edge label
/// Then it is refused as existing and hall stays unattached.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn re_adding_a_declared_edge_added_before_its_tree_is_refused_in_dynamodb() {
    let (client, table) = plant("edge-again").await;
    let part = TreeName::parse("part").unwrap();
    let part_of = Label::parse("part_of").unwrap();
    let tree = Tree {
        edges: Labels::from(part_of.clone()),
        parent: Parent::Target,
        partition_depth: 0,
        edge_labels: Labels::from(part_of),
    };
    let storage = || dynamodb::storage(client.clone(), &table);
    let before = Graph::builder().storage(storage()).build();
    let g = Graph::builder()
        .storage(storage())
        .trees(Trees::parse([(part.clone(), tree)]).unwrap())
        .build();
    let none = [] as [(&str, Value); 0];
    unthrottled(async || {
        before
            .add_edge(ns("hall"), "part_of", ns("north"), none.clone())
            .await
    })
    .await
    .unwrap();

    let again = unthrottled(async || {
        g.add_edge(ns("hall"), "part_of", ns("north"), none.clone())
            .await
    })
    .await;

    assert_eq!(
        again,
        Err(GraphError::EdgeExists(edge("hall", "part_of", "north")))
    );
    assert_eq!(position(&client, &table, "hall").await, None);
}

/// Given hall outside the tree with a weight edge to zeta in DynamoDB, the index declaring
/// "weight", and an attach of hall under north, later its detach, each computed from reads of
/// hall and its edges
/// When hall's weight edge is swapped for another after the read, so its degree is as read
/// Then each conflicts and writes nothing: the update of the edge it would re-index fails.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_reindex_of_an_edge_gone_since_the_read_conflicts_in_dynamodb() {
    let (client, table) = plant("edge-swap").await;
    let weighted = Tree {
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
        ..org_index()
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&weighted))
        .build();
    let none = [] as [(&str, Value); 0];
    let add = async |source: &str, label: &str, target: &str| {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
    };
    let remove = async |source: &str, label: &str, target: &str| {
        unthrottled(async || g.remove_edge(ns(source), label, ns(target)).await).await
    };
    add("acme", "has_site", "north").await.unwrap();
    add("hall", "weight", "zeta").await.unwrap();
    let stale = async |ids: &[&str]| {
        let keys = ids.iter().map(|id| vertex_key(&v(id))).collect();
        let read = get_vertices(&client, &table, keys, Read::Strong);
        let prefix = edge_prefix(Direction::Out, &v("hall"), None);
        let edges = query_edges(&client, &table, prefix, Read::Strong);
        (read.await.unwrap(), edges.await.unwrap())
    };
    let building = edge("north", "has_building", "hall");

    let (read, edges) = stale(&["north", "hall"]).await;
    remove("hall", "weight", "zeta").await.unwrap();
    add("hall", "weight", "m1").await.unwrap();
    let late = add_edge_indexed(
        &building,
        &Properties::new(),
        &org_indexed(&weighted),
        |_| std::future::ready(Ok(read)),
        |_| std::future::ready(Ok(edges.clone())),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(late, Err(GraphError::Conflict));
    assert_eq!(position(&client, &table, "hall").await, None);

    add("north", "has_building", "hall").await.unwrap();
    let (read, edges) = stale(&["hall"]).await;
    remove("hall", "weight", "m1").await.unwrap();
    add("hall", "weight", "zeta").await.unwrap();
    let late = remove_edge_indexed(
        &building,
        &org_indexed(&weighted),
        |_| std::future::ready(Ok(read)),
        |_| std::future::ready(Ok(edges.clone())),
        |w| delete_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
    )
    .await;
    assert_eq!(late, Err(GraphError::Conflict));
    let north = path_of(&client, &table, "north").await;
    path_under(&client, &table, "hall", &north).await;
}

/// The `lblx` and `tpth` attributes of the item at `key`, read strongly.
async fn edge_index_of(client: &Client, table: &str, key: Key) -> (Option<String>, Option<String>) {
    let item = client
        .get_item()
        .table_name(table)
        .set_key(Some(HashMap::from([
            ("pk".to_owned(), AttributeValue::S(key.pk)),
            ("sk".to_owned(), AttributeValue::S(key.sk)),
        ])))
        .consistent_read(true)
        .send()
        .await
        .unwrap()
        .item
        .expect("the item exists");
    let text = |name| {
        item.get(name)
            .map(|a: &AttributeValue| a.as_s().unwrap().clone())
    };
    (text("lblx"), text("tpth"))
}

/// Given north under acme in DynamoDB (heading its partition) with a weight edge to zeta
/// indexed as E#north#weight at north's path
/// When the edge re-index port is given that edge with north's keys as they are not (none),
/// with no keys for a source that does not exist, then with an edge to m1 that does not exist,
/// then right, removing the keys, then setting them
/// Then the first two are Moved and the third Missing(north -> m1), each writing nothing; the
/// fourth removes both attributes from the edge item, the fifth writes them back.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn the_edge_reindex_port_writes_only_for_an_unmoved_source_in_dynamodb() {
    let (client, table) = plant("edge-port").await;
    let weighted = Tree {
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
        ..org_index()
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&weighted))
        .build();
    let none = [] as [(&str, Value); 0];
    for (source, label, target) in [("acme", "has_site", "north"), ("north", "weight", "zeta")] {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    let out = |target| edge_key(Direction::Out, &edge("north", "weight", target));
    let keys = position(&client, &table, "north").await;
    let write = |keys, edges| EdgeReindex {
        source: vertex_key(&v("north")),
        tree: "org".into(),
        keys,
        ancestors: vec![ns("acme")],
        edges,
    };
    let north = path_under(&client, &table, "north", "").await;
    let indexed = (
        Some(format!("E#org#{}#weight", ns("north"))),
        Some(north.clone()),
    );
    let reindex = async |w: EdgeReindex| loop {
        match reindex_edges(&client, &table, w.clone()).await {
            Err(StoreError::Throttled) => tokio::time::sleep(Duration::from_millis(200)).await,
            result => return result,
        }
    };

    let moved = reindex(write(None, vec![(out("zeta"), None)])).await;
    assert_eq!(moved, Err(StoreError::Moved));
    let ghost = EdgeReindex {
        source: vertex_key(&v("ghost")),
        ..write(None, vec![(out("zeta"), None)])
    };
    assert_eq!(reindex(ghost).await, Err(StoreError::Moved));
    let both = vec![(out("zeta"), None), (out("m1"), None)];
    let missing = reindex(write(keys.clone(), both)).await;
    assert_eq!(missing, Err(StoreError::Missing(out("m1"))));
    assert_eq!(edge_index_of(&client, &table, out("zeta")).await, indexed);
    let removed = reindex(write(keys.clone(), vec![(out("zeta"), None)])).await;
    assert_eq!(removed, Ok(()));
    assert_eq!(
        edge_index_of(&client, &table, out("zeta")).await,
        (None, None)
    );
    let set = EdgeIndexKeys {
        labels: format!("E#org#{}#weight", ns("north")),
        path: TreePath::parse(&north).unwrap(),
    };
    let back = reindex(write(keys, vec![(out("zeta"), Some(set))])).await;
    assert_eq!(back, Ok(()));
    assert_eq!(edge_index_of(&client, &table, out("zeta")).await, indexed);
}

/// Given acme, north and hall in DynamoDB, and attaches of north and of hall under acme, each
/// computed from a read taken before either is written
/// When both are written, one after the other
/// Then both succeed with acme's ordinals 1 and 2 as their paths (11, 12): siblings take no
/// condition on a count, and acme has 2 children.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn siblings_attached_from_stale_reads_get_their_own_paths_in_dynamodb() {
    let (client, table) = plant("siblings").await;
    let read = async |child: &str| {
        let keys = vec![vertex_key(&v("acme")), vertex_key(&v(child))];
        get_vertices(&client, &table, keys, Read::Strong)
            .await
            .unwrap()
    };
    let (north, hall) = (read("north").await, read("hall").await);
    for (e, stale) in [
        (edge("acme", "has_site", "north"), north),
        (edge("acme", "has_building", "hall"), hall),
    ] {
        let added = add_edge_indexed(
            &e,
            &Properties::new(),
            &org_indexed(&org_index()),
            |_| std::future::ready(Ok(stale)),
            |k| query_edges(&client, &table, k, Read::Strong),
            |w| put_edge(&client, &table, w),
            |w| reindex_edges(&client, &table, w),
            |k| dynamodb::next_ordinal(&client, &table, k),
        )
        .await;
        assert_eq!(added, Ok(()));
    }
    assert_eq!(path_of(&client, &table, "north").await, "11");
    assert_eq!(path_of(&client, &table, "hall").await, "12");
    assert_eq!(place(&client, &table, "acme").await.children, 2);
}

/// Given zeta and m1 in DynamoDB, and an attach of m1 under zeta computed from a read of both
/// When zeta is deleted before the attach runs
/// Then the attach is VertexMissing(zeta), and zeta's counter creates no item.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn an_attach_under_a_parent_deleted_since_the_read_is_refused_in_dynamodb() {
    let (client, table) = plant("parent-gone").await;
    let keys = vec![vertex_key(&v("zeta")), vertex_key(&v("m1"))];
    let stale = get_vertices(&client, &table, keys, Read::Strong)
        .await
        .unwrap();
    let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
    let delete = |w| db_delete_vertex(&client, &table, w);
    delete_vertex(&v("zeta"), &Indexes::new(), get, delete)
        .await
        .unwrap();

    let added = add_edge_indexed(
        &edge("zeta", "has_sensor", "m1"),
        &Properties::new(),
        &org_indexed(&org_index()),
        |_| std::future::ready(Ok(stale)),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(added, Err(GraphError::VertexMissing(v("zeta"))));
    let zeta = vertex_key(&v("zeta"));
    let get = (client.get_item().table_name(&table))
        .key("pk", AttributeValue::S(zeta.pk))
        .key("sk", AttributeValue::S(zeta.sk))
        .consistent_read(true);
    assert_eq!(get.send().await.unwrap().item, None);
}

/// Given a chain of 101 vertices c0..c100 in DynamoDB, each the first child of the one before
/// When it is attached level by level
/// Then c100's path is 100 components of 2 bytes (11), and c0 has 100 descendants.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_chain_of_100_levels_attaches_in_dynamodb() {
    let (client, table) = shared_table("deep-chain").await;
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&org_index()))
        .build();
    let none = [] as [(&str, Value); 0];
    let id = |i: usize| ns(&format!("c{i}"));
    for i in 0..=100 {
        unthrottled(async || g.add_vertex(id(i), "node", none.clone()).await)
            .await
            .unwrap();
    }
    for i in 1..=100 {
        unthrottled(async || {
            g.add_edge(id(i - 1), "has_level", id(i), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    assert_eq!(path_of(&client, &table, "c100").await, "11".repeat(100));
    let below = async || {
        g.v_unchecked([id(0)])
            .descendants("org", None)
            .count()
            .await
    };
    assert_eventually(below, Ok(100)).await;
}

/// Given acme in DynamoDB
/// When its next ordinal is taken in org twice and in loc once, and for a missing vertex
/// Then org counts 1, 2 and loc 1 in nxt#org and nxt#loc, which read as no property of acme;
/// the missing vertex is Missing and no item is created for it.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn the_ordinal_port_counts_children_of_an_existing_vertex() {
    let (client, table) = plant("ordinal").await;
    let next = |id: &str, tree: &str| {
        dynamodb::next_ordinal(&client, &table, (vertex_key(&v(id)), tree.to_owned()))
    };
    let counted = [
        next("acme", "org").await,
        next("acme", "org").await,
        next("acme", "loc").await,
    ];
    assert_eq!(counted, [Ok(1), Ok(2), Ok(1)]);
    let acme = raw_vertex(&client, &table, "acme").await;
    let count = |name: &str| acme.get(name).cloned();
    assert_eq!(count("nxt#org"), Some(AttributeValue::N("2".into())));
    assert_eq!(count("nxt#loc"), Some(AttributeValue::N("1".into())));
    let read = db_get_vertex(&client, &table, vertex_key(&v("acme")), Read::Strong).await;
    assert_eq!(read.unwrap().unwrap().properties, BTreeMap::new());

    let ghost = vertex_key(&v("ghost"));
    assert_eq!(next("ghost", "org").await, Err(StoreError::Missing(ghost)));
    let get = (client.get_item().table_name(&table))
        .key("pk", AttributeValue::S(vertex_key(&v("ghost")).pk))
        .key("sk", AttributeValue::S(vertex_key(&v("ghost")).sk))
        .consistent_read(true);
    assert_eq!(get.send().await.unwrap().item, None);
}

/// Given acme over north over hall in DynamoDB, "weight" declared, and a read of hall as if
/// under zeta and m1 at the same path, as a path repeats across roots
/// When a weight edge hall -> m1 is added from that read, and hall's out-edges re-indexed with
/// its keys but those ancestors
/// Then the add conflicts and the re-index is Moved, writing nothing.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_write_from_a_read_at_the_same_path_under_other_ancestors_conflicts_in_dynamodb() {
    let (client, table) = plant("same-path").await;
    let weighted = Tree {
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
        ..org_index()
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&weighted))
        .build();
    let none = [] as [(&str, Value); 0];
    for (source, label, target) in [
        ("acme", "has_site", "north"),
        ("north", "has_building", "hall"),
    ] {
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    let key = vertex_key(&v("hall"));
    let mut stale = db_get_vertex(&client, &table, key.clone(), Read::Strong)
        .await
        .unwrap()
        .unwrap();
    let elsewhere = vec![ns("zeta"), ns("m1")];
    stale.trees.get_mut("org").unwrap().ancestors = elsewhere.clone();

    let read = vec![(key.clone(), stale)];
    let added = add_edge_indexed(
        &edge("hall", "weight", "m1"),
        &Properties::new(),
        &org_indexed(&weighted),
        |_| std::future::ready(Ok(read)),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        |w| reindex_edges(&client, &table, w),
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(added, Err(GraphError::Conflict));
    let out = edge_key(Direction::Out, &edge("hall", "weight", "m1"));
    assert_eq!(
        get_edges(&client, &table, vec![out], Read::Strong).await,
        Ok(vec![])
    );
    let reindex = EdgeReindex {
        source: key,
        tree: "org".into(),
        keys: position(&client, &table, "hall").await,
        ancestors: elsewhere,
        edges: vec![],
    };
    assert_eq!(
        reindex_edges(&client, &table, reindex).await,
        Err(StoreError::Moved)
    );
}

/// North under acme in DynamoDB, the org tree indexed by path with "weight" declared, and z, a
/// node outside the tree, with weight edges to the sensors s0..s249; and its handle.
async fn fanned(test: &str) -> (Client, String, Graph, Tree) {
    let (client, table) = plant(test).await;
    let weighted = Tree {
        edge_labels: Labels::from(Label::parse("weight").unwrap()),
        ..org_index()
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&weighted))
        .build();
    let none = [] as [(&str, Value); 0];
    unthrottled(async || {
        g.add_edge(ns("acme"), "has_site", ns("north"), none.clone())
            .await
    })
    .await
    .unwrap();
    add_v(&client, &table, &vertex("z", "node", &[]))
        .await
        .unwrap();
    let added = stream::iter(sensors())
        .map(async |sensor| add_v(&client, &table, &vertex(&sensor, "sensor", &[])).await);
    let added = added.buffer_unordered(16).collect::<Vec<_>>().await;
    assert!(added.iter().all(Result::is_ok));
    // One after another: each edge's transaction updates z, and DynamoDB cancels transactions
    // on one item that run at once.
    for sensor in sensors() {
        unthrottled(async || {
            g.add_edge(ns("z"), "weight", ns(&sensor), none.clone())
                .await
        })
        .await
        .unwrap();
    }
    (client, table, g, weighted)
}

/// The `lblx` and `tpth` of z's weight edge item to each sensor in `targets`.
async fn fan_index(
    client: &Client,
    table: &str,
    targets: impl Iterator<Item = String>,
) -> Vec<(Option<String>, Option<String>)> {
    let mut found = Vec::new();
    for target in targets {
        let key = edge_key(Direction::Out, &edge("z", "weight", &target));
        found.push(edge_index_of(client, table, key).await);
    }
    found
}

fn sensors() -> impl Iterator<Item = String> {
    (0..250).map(|i| format!("s{i}"))
}

/// Given z with weight edges to 250 sensors in DynamoDB, outside the tree
/// When z is attached under north (heading its partition), then detached
/// Then attached, every edge item carries lblx E#north#weight and tpth z's path, one
/// component below north's, and all 250 are found from z, the attach holding 95 and re-index writes of 99 and 56
/// following it; detached, no edge item carries either attribute, after the same writes.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn a_vertex_with_250_declared_edges_attaches_and_detaches_in_dynamodb() {
    let (client, table, g, weighted) = fanned("edge-fan").await;
    let writes = RefCell::new(Vec::new());
    let reindex = |w: EdgeReindex| {
        writes.borrow_mut().push(w.edges.len());
        reindex_edges(&client, &table, w)
    };
    let has = edge("north", "has_building", "z");

    let attached = add_edge_indexed(
        &has,
        &Properties::new(),
        &org_indexed(&weighted),
        |k| get_vertices(&client, &table, k, Read::Strong),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        reindex,
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(attached, Ok(()));
    assert_eq!(writes.take(), [99, 56]);
    let north = path_of(&client, &table, "north").await;
    let indexed = (
        Some(format!("E#org#{}#weight", ns("north"))),
        Some(path_under(&client, &table, "z", &north).await),
    );
    let found = fan_index(&client, &table, sensors()).await;
    assert_eq!(found, vec![indexed; 250]);
    let count = async || {
        let found = g.v_unchecked([ns("z")]).subtree_out_e("org", "weight");
        found.count().await
    };
    assert_eventually(count, Ok(250)).await;

    let detached = remove_edge_indexed(
        &has,
        &org_indexed(&weighted),
        |k| get_vertices(&client, &table, k, Read::Strong),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| delete_edge(&client, &table, w),
        reindex,
    )
    .await;
    assert_eq!(detached, Ok(()));
    assert_eq!(writes.take(), [99, 56]);
    let found = fan_index(&client, &table, sensors()).await;
    assert_eq!(found, vec![(None, None); 250]);
}

/// Given z with weight edges to 250 sensors in DynamoDB, outside the tree
/// When z is attached under north while, before its first follow-up, another writer removes the
/// first edge that follow-up carries; and later detached while, before its first follow-up,
/// another writer attaches z under north again
/// Then the attach succeeds and the 249 edges left carry z's tpth; the detach succeeds, its
/// follow-up is refused (z moved) and the rest skipped, so the 249 edges carry the re-attach's
/// new path, not removed keys.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn follow_ups_skip_a_removed_edge_and_a_moved_source_in_dynamodb() {
    let (client, table, g, weighted) = fanned("edge-follow").await;
    let none = [] as [(&str, Value); 0];
    let has = edge("north", "has_building", "z");
    let gone = RefCell::new(None);
    let removing = async |w: EdgeReindex| {
        if gone.borrow().is_none() {
            let target = w.edges[0].0.sk.rsplit('#').next().unwrap().to_owned();
            unthrottled(async || g.remove_edge(ns("z"), "weight", target.as_str()).await)
                .await
                .unwrap();
            *gone.borrow_mut() = Some(target);
        }
        reindex_edges(&client, &table, w).await
    };

    let attached = add_edge_indexed(
        &has,
        &Properties::new(),
        &org_indexed(&weighted),
        |k| get_vertices(&client, &table, k, Read::Strong),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| put_edge(&client, &table, w),
        removing,
        |k| dynamodb::next_ordinal(&client, &table, k),
    )
    .await;
    assert_eq!(attached, Ok(()));
    let gone = gone.borrow().clone().unwrap();
    let left = || sensors().filter(|s| ns(s) != gone);
    let at = |path: &str| {
        (
            Some(format!("E#org#{}#weight", ns("north"))),
            Some(path.to_owned()),
        )
    };
    let found = fan_index(&client, &table, left()).await;
    let north = path_of(&client, &table, "north").await;
    let z = path_under(&client, &table, "z", &north).await;
    assert_eq!(found, vec![at(&z); 249]);

    let moved = Cell::new(false);
    let moving = async |w| {
        if !moved.replace(true) {
            unthrottled(async || {
                g.add_edge(ns("north"), "has_building", ns("z"), none.clone())
                    .await
            })
            .await
            .unwrap();
        }
        reindex_edges(&client, &table, w).await
    };
    let detached = remove_edge_indexed(
        &has,
        &org_indexed(&weighted),
        |k| get_vertices(&client, &table, k, Read::Strong),
        |k| query_edges(&client, &table, k, Read::Strong),
        |w| delete_edge(&client, &table, w),
        moving,
    )
    .await;
    assert_eq!(detached, Ok(()));
    let again = path_under(&client, &table, "z", &north).await;
    assert_ne!(again, z);
    let found = fan_index(&client, &table, left()).await;
    assert_eq!(found, vec![at(&again); 249]);
}

/// Given acme over north (over hall) and m1, and zeta over a site of its own, in DynamoDB with
/// the org tree indexed by path, one index partition per child of a root
/// Then descendants and children come from the three GSIs with labels and properties: from a
/// root (above the partition depth), from north (in its partition), by label, and never
/// another root's.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn path_tree_steps_read_the_indexes_in_dynamodb() {
    let (client, table) = plant("path-read").await;
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&org_index()))
        .build();
    let south = ns("south");
    g.add_vertex(
        south.as_str(),
        "site",
        [("name", Value::Str("South".into()))],
    )
    .await
    .unwrap();
    for (source, label, target) in [
        ("acme", "has_site", "north"),
        ("north", "has_building", "hall"),
        ("acme", "has_sensor", "m1"),
        ("zeta", "has_site", "south"),
    ] {
        let none = [] as [(&str, Value); 0];
        unthrottled(async || {
            g.add_edge(ns(source), label, ns(target), none.clone())
                .await
        })
        .await
        .unwrap();
    }

    let named = |found: Result<Vec<VertexId>, GraphError>| {
        let mut found = found.unwrap();
        found.sort();
        found
    };
    let ids = |ids: &[&str]| ids.iter().map(|id| v(id)).collect::<Vec<_>>();
    let below = async |id: &str, label: Option<&str>| {
        let label = label.map(|l| Label::parse(l).unwrap());
        named(
            g.v_unchecked([ns(id)])
                .descendants("org", label)
                .ids()
                .await,
        )
    };
    // A GSI lags its table on real DynamoDB.
    assert_eventually(
        async || below("acme", None).await,
        ids(&["hall", "m1", "north"]),
    )
    .await;
    assert_eventually(async || below("zeta", None).await, ids(&["south"])).await;
    assert_eq!(below("north", None).await, ids(&["hall"]));
    assert_eq!(below("acme", Some("building")).await, ids(&["hall"]));
    assert_eq!(below("north", Some("sensor")).await, ids(&[]));
    assert_eq!(below("hall", None).await, ids(&[]));
    let children = async |id: &str, label: Option<&str>| {
        let label = label.map(|l| Label::parse(l).unwrap());
        named(g.v_unchecked([ns(id)]).children("org", label).ids().await)
    };
    assert_eq!(children("acme", None).await, ids(&["m1", "north"]));
    assert_eq!(children("acme", Some("site")).await, ids(&["north"]));
    let sites = g
        .v_unchecked([ns("zeta")])
        .children("org", None)
        .vertices()
        .await
        .unwrap();
    assert_eq!(sites.len(), 1);
    assert_eq!(sites[0].label, Label::parse("site").unwrap());
    assert_eq!(
        sites[0].properties,
        Properties::from([(
            PropertyKey::parse("name").unwrap(),
            Value::Str("South".into())
        )])
    );
}

async fn detach(client: &Client, table: &str, e: &Edge) -> Result<(), GraphError> {
    unthrottled(async || {
        let read = |keys| get_vertices(client, table, keys, Read::Strong);
        let write = |w| delete_edge(client, table, w);
        detach_planned(client, table, e, read, write).await
    })
    .await
}

/// Given acme has_site north, north has_building hall and hall has_sensor m1 in DynamoDB, when
/// north has_building hall is removed, then it is refused (hall has children); when hall
/// has_sensor m1 is removed, then m1 has no ancestors, hall no child and m1 no membership
/// item; m1 then attaches under zeta, and with every tree edge removed m1 can be deleted.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn detaching_a_leaf_removes_its_tree_state() {
    let (client, table) = plant("detach").await;
    let tree_edges = [
        edge("acme", "has_site", "north"),
        edge("north", "has_building", "hall"),
        edge("hall", "has_sensor", "m1"),
    ];
    for e in &tree_edges {
        attach(&client, &table, e).await.unwrap();
    }

    assert_eq!(
        detach(&client, &table, &tree_edges[1]).await,
        Err(GraphError::TreeHasChildren(org(), v("hall")))
    );
    detach(&client, &table, &tree_edges[2]).await.unwrap();

    assert_eq!(place(&client, &table, "m1").await, Place::default());
    assert_eq!(place(&client, &table, "hall").await.children, 0);
    assert_eq!(
        member(&client, &table, "hall").await.as_deref(),
        Some("building")
    );
    assert_eq!(
        member(&client, &table, "north").await.as_deref(),
        Some("site")
    );
    assert_eq!(member(&client, &table, "m1").await, None);

    let elsewhere = edge("zeta", "has_sensor", "m1");
    attach(&client, &table, &elsewhere).await.unwrap();
    assert_eq!(spot(&client, &table, "m1").await, (vec![ns("zeta")], 0));
    assert_eq!(
        member(&client, &table, "m1").await.as_deref(),
        Some("sensor")
    );
    detach(&client, &table, &elsewhere).await.unwrap();
    let delete = |k| db_delete_vertex(&client, &table, k);
    let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
    delete_vertex(&v("m1"), &Indexes::new(), get, delete)
        .await
        .unwrap();
    assert_eq!(member(&client, &table, "m1").await, None);
}

/// Given acme has_site north, north has_building hall and hall has_sensor m1 in DynamoDB, when
/// ancestors and descendants are taken, then m1's ancestors are hall, north and acme, acme's
/// descendants hall, m1 and north (m1 alone among sensors), and m1's nearest site is north;
/// with m1 detached, neither has m1.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn tree_steps_read_the_tree_state() {
    let (client, table) = plant("tree-steps").await;
    let sensor = edge("hall", "has_sensor", "m1");
    for e in [
        edge("acme", "has_site", "north"),
        edge("north", "has_building", "hall"),
        sensor.clone(),
    ] {
        attach(&client, &table, &e).await.unwrap();
    }
    let from = |id: &str| Traversal::v_unchecked([v(id)]);
    let sensors = || Some(Label::parse("sensor").unwrap());
    let run = async |traversal: Traversal| run_ids(&client, &table, &traversal).await;

    let up = from("m1").ancestors(org());
    assert_eq!(run(up.clone()).await, ["acme", "hall", "north"].map(v));
    // The tree indexes are GSIs, read eventually consistent.
    let down = from("acme").descendants(org(), None);
    let all = ["hall", "m1", "north"].map(v).to_vec();
    assert_eventually(async || run(down.clone()).await, all).await;
    let below = from("acme").descendants(org(), sensors());
    assert_eventually(async || run(below.clone()).await, vec![v("m1")]).await;
    let site = |b: traversal::Body| b.has_label(Label::parse("site").unwrap());
    assert_eq!(run(from("m1").nearest(org(), site)).await, [v("north")]);

    detach(&client, &table, &sensor).await.unwrap();
    assert_eq!(run(up).await, []);
    let left = ["hall", "north"].map(v).to_vec();
    assert_eventually(async || run(down.clone()).await, left).await;
    assert_eventually(async || run(below.clone()).await, vec![]).await;
}

/// Runs a write again while it is refused as a conflict or for capacity, as a caller would.
async fn retrying(write: impl AsyncFn() -> Result<(), GraphError>) -> Result<(), GraphError> {
    loop {
        match unthrottled(&write).await {
            Err(GraphError::Conflict) => continue,
            result => return result,
        }
    }
}

/// Given a hub with 1,200 sensors attached in DynamoDB, their ids about 900 bytes long, when
/// the hub's descendants are taken, then all come back, although they span several 1 MB
/// query pages.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn descendants_beyond_one_query_page_are_all_read() {
    let (client, table) = shared_table("tree-paging").await;
    let sensors: Vec<String> = (0..1200)
        .map(|i| format!("{i:04}{}", "s".repeat(900)))
        .collect();
    add_v(&client, &table, &vertex("hub", "building", &[]))
        .await
        .unwrap();
    let added: Vec<_> = stream::iter(&sensors)
        .map(|id| async {
            let sensor = vertex(id, "sensor", &[]);
            let link = edge("hub", "has_sensor", id);
            retrying(|| add_v(&client, &table, &sensor)).await?;
            // Attaches to one hub update its child count, so concurrent ones may conflict, and
            // their membership items share the hub's index partition, which real DynamoDB throttles.
            retrying(|| attach(&client, &table, &link)).await
        })
        .buffer_unordered(16)
        .collect()
        .await;
    added.into_iter().collect::<Result<(), _>>().unwrap();
    let partition = subtree_partition(&org(), &v("hub"));
    let first_page = async || {
        let query = (client.query().table_name(&table).index_name("subtree"))
            .key_condition_expression("#pk = :pk")
            .expression_attribute_names("#pk", "sbtr")
            .expression_attribute_values(":pk", AttributeValue::S(partition.clone()));
        query.send().await.unwrap()
    };
    // The membership items must span several pages for this test to mean anything; the GSI
    // fills eventually.
    let paged = async || first_page().await.last_evaluated_key().is_some();
    assert_eventually(paged, true).await;

    let below = Traversal::v_unchecked([v("hub")]).descendants(org(), None);
    let expected: Vec<VertexId> = sensors.iter().map(|s| v(s)).collect();
    assert_eventually(async || run_ids(&client, &table, &below).await, expected).await;
}

/// Given things whose ids hold `#`, `%`, `|` and NUL or look like keys, age indexed both ways,
/// in DynamoDB, when they are joined by edges in both directions and in the org tree, an edge
/// and a vertex are updated, and a leaf is detached and deleted, then every read, index start
/// and tree step returns exactly those ids.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn ids_with_key_characters_survive_every_operation() {
    let (client, table) = shared_table("hostile-ids").await;
    let indexes: Indexes = [(key("age"), IndexKind::Both)].into();
    let odd = "%23|\0";
    let things = [
        ("a", "company", 1),
        ("a#b", "site", 2),
        ("O#x#y", "sensor", 3),
        (odd, "sensor", 4),
        ("V", "person", 5),
    ];
    for (id, label, age) in things {
        let thing = vertex(id, label, &[("age", Value::Int(age))]);
        unthrottled(async || {
            add_vertex(&thing, &indexes, |w| put_vertex(&client, &table, w)).await
        })
        .await
        .unwrap();
    }
    for e in [
        edge("a", "has_site", "a#b"),
        edge("a#b", "has_sensor", "O#x#y"),
        edge("a#b", "has_sensor", odd),
    ] {
        attach(&client, &table, &e).await.unwrap();
    }
    let knows = edge("V", "knows", "a#b");
    let weight = |w| props(&[("w", Value::Int(w))]);
    add_with(&client, &table, &knows, &weight(1)).await.unwrap();
    let changes = [(key("w"), Some(Value::Int(2)))].into();
    update_edge(&knows, &changes, |w| db_update_edge(&client, &table, w))
        .await
        .unwrap();
    update(
        &client,
        &table,
        "O#x#y",
        &[("age", Some(Value::Int(30)))],
        &indexes,
    )
    .await
    .unwrap();

    let expected = EdgeWithProperties {
        edge: knows.clone(),
        properties: weight(2),
    };
    assert_eq!(
        read_props(&client, &table, Direction::Out, "V", None).await,
        vec![expected]
    );
    assert_eq!(
        read(&client, &table, Direction::In, "a#b", None).await,
        vec![knows, edge("a", "has_site", "a#b")]
    );
    assert_eq!(
        read(&client, &table, Direction::Out, "a#b", Some("has_sensor")).await,
        vec![
            edge("a#b", "has_sensor", odd),
            edge("a#b", "has_sensor", "O#x#y")
        ]
    );
    let ancestors = place(&client, &table, "O#x#y").await.ancestors;
    assert_eq!(ancestors, [ns("a"), ns("a#b")]);
    let expected = vertex("O#x#y", "sensor", &[("age", Value::Int(30))]);
    assert_eq!(read_v(&client, &table, "O#x#y").await, Some(expected));

    let run = async |traversal: Traversal| run_ids(&client, &table, &traversal).await;
    let from = |id: &str| Traversal::v_unchecked([v(id)]);
    let down = || from("a").descendants(org(), None);
    let below = [odd, "O#x#y", "a#b"].map(v).to_vec();
    assert_eventually(async || run(down()).await, below).await;
    let up = from("O#x#y").ancestors(org());
    assert_eq!(run(up).await, ["a", "a#b"].map(v));
    let thirty = Traversal::v_has(&indexes, key("age"), Value::Int(30)).unwrap();
    assert_eq!(run(thirty).await, [v("O#x#y")]);
    let older = Predicate::Gte(Value::Int(3));
    let started = Traversal::v_has_where(&indexes, key("age"), older.clone()).unwrap();
    let all = Traversal::v(things.map(|(id, ..)| v(id)));
    assert_eq!(run(started).await, [odd, "O#x#y", "V"].map(v));
    assert_eq!(
        run(all.has_where(key("age"), older)).await,
        [odd, "O#x#y", "V"].map(v)
    );

    detach(&client, &table, &edge("a#b", "has_sensor", odd))
        .await
        .unwrap();
    let get = |k| db_get_vertex(&client, &table, k, Read::Strong);
    delete_vertex(&v(odd), &indexes, get, |w| {
        db_delete_vertex(&client, &table, w)
    })
    .await
    .unwrap();
    assert_eq!(read_v(&client, &table, odd).await, None);
    let below = ["O#x#y", "a#b"].map(v).to_vec();
    assert_eventually(async || run(down()).await, below).await;
}

fn float(f: f64) -> Value {
    Value::Float(Float::parse(f).unwrap())
}

/// Given meters reading f64's extremes, -0.0, the float 1.0 and the integer 1, all indexed
/// both ways, and an edge carrying f64::MIN and the smallest subnormal, in DynamoDB, then each
/// reads back exactly and as its own type (-0.0 as 0.0), and range and value starts find what
/// the equivalent filter keeps: the float 1.0 and the integer 1 alike.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn floats_round_trip_exactly_and_are_indexed() {
    let (client, table) = shared_table("floats").await;
    let indexes: Indexes = [(key("reading"), IndexKind::Both)].into();
    let tiny = f64::from_bits(1);
    let readings = [
        ("max", float(f64::MAX)),
        ("min", float(f64::MIN)),
        ("tiny", float(tiny)),
        ("neg-tiny", float(-tiny)),
        ("normal", float(f64::MIN_POSITIVE)),
        ("zero", float(-0.0)),
        ("one", float(1.0)),
        ("int-one", Value::Int(1)),
    ];
    for (id, value) in &readings {
        let meter = vertex(id, "meter", &[("reading", value.clone())]);
        unthrottled(async || {
            add_vertex(&meter, &indexes, |w| put_vertex(&client, &table, w)).await
        })
        .await
        .unwrap();
    }
    let feeds = EdgeWithProperties {
        edge: edge("max", "feeds", "min"),
        properties: props(&[("factor", float(f64::MIN)), ("tiny", float(tiny))]),
    };
    add_with(&client, &table, &feeds.edge, &feeds.properties)
        .await
        .unwrap();

    for (id, value) in &readings {
        let expected = vertex(id, "meter", &[("reading", value.clone())]);
        assert_eq!(read_v(&client, &table, id).await, Some(expected));
    }
    let zero = read_v(&client, &table, "zero").await.unwrap();
    assert_eq!(
        zero.properties[&key("reading")],
        Value::Float(Float::parse(0.0).unwrap())
    );
    assert_eq!(
        read_props(&client, &table, Direction::In, "min", None).await,
        vec![feeds]
    );
    let run = async |traversal: Traversal| run_ids(&client, &table, &traversal).await;
    let at = |value| Traversal::v_has(&indexes, key("reading"), value).unwrap();
    assert_eq!(run(at(float(1.0))).await, [v("int-one"), v("one")]);
    assert_eq!(run(at(Value::Int(1))).await, [v("int-one"), v("one")]);
    assert_eq!(run(at(float(0.0))).await, [v("zero")]);
    let all = || Traversal::v(readings.iter().map(|(id, _)| v(id)));
    for (predicate, expected) in [
        (
            Predicate::Gt(float(0.0)),
            vec!["int-one", "max", "normal", "one", "tiny"],
        ),
        (Predicate::Lt(float(-0.0)), vec!["min", "neg-tiny"]),
        (
            Predicate::Between(float(-1.0), float(1.0)),
            vec!["neg-tiny", "normal", "tiny", "zero"],
        ),
    ] {
        let expected: Vec<VertexId> = expected.into_iter().map(v).collect();
        let started = Traversal::v_has_where(&indexes, key("reading"), predicate.clone());
        assert_eq!(run(started.unwrap()).await, expected, "{predicate:?}");
        let filtered = all().has_where(key("reading"), predicate.clone());
        assert_eq!(run(filtered).await, expected, "{predicate:?}");
    }
}

fn list(items: &[Value]) -> Value {
    Value::List(items.to_vec())
}

fn map(entries: &[(&str, Value)]) -> Value {
    Value::Map(
        entries
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect(),
    )
}

/// Given site north with a location map (floats, text, a list), tags nested ten levels, an
/// empty list and an empty map, the first two under keys declared for both indexes, and an
/// edge to hall carrying a list of maps, in DynamoDB, then all read back equal; an update
/// replaces a nested value whole on the vertex and on the edge. A map with an empty key is
/// refused by DynamoDB, as a storage error.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn nested_values_round_trip_and_are_replaced_whole() {
    let (client, table) = shared_table("nested").await;
    let indexes: Indexes = [
        (key("location"), IndexKind::Both),
        (key("tags"), IndexKind::Both),
    ]
    .into();
    let s = |x: &str| Value::Str(x.into());
    let location = map(&[
        ("lat", float(52.52)),
        ("lon", float(-13.4)),
        ("name", s("a#b.c")),
        ("codes", list(&[Value::Int(1), s(""), Value::Bool(false)])),
    ]);
    let deep = (0..10).fold(s("leaf"), |inner, i| match i % 2 {
        0 => list(&[inner]),
        _ => map(&[("in", inner)]),
    });
    let north = vertex(
        "north",
        "site",
        &[
            ("location", location),
            ("tags", deep),
            ("none", list(&[])),
            ("empty", map(&[])),
        ],
    );
    unthrottled(async || add_vertex(&north, &indexes, |w| put_vertex(&client, &table, w)).await)
        .await
        .unwrap();
    add_v(&client, &table, &vertex("hall", "building", &[]))
        .await
        .unwrap();
    let path = list(&[
        map(&[("step", Value::Int(1))]),
        map(&[("step", float(2.5))]),
    ]);
    let has = edge("north", "has", "hall");
    add_with(&client, &table, &has, &props(&[("path", path.clone())]))
        .await
        .unwrap();

    assert_eq!(read_v(&client, &table, "north").await, Some(north.clone()));
    let blank = vertex("blank", "site", &[("location", map(&[("", s("x"))]))]);
    let refused = add_v(&client, &table, &blank).await;
    assert!(
        matches!(refused, Err(GraphError::Storage(_))),
        "{refused:?}"
    );
    assert_eq!(read_v(&client, &table, "blank").await, None);
    let expected = EdgeWithProperties {
        edge: has.clone(),
        properties: props(&[("path", path)]),
    };
    assert_eq!(
        read_props(&client, &table, Direction::In, "hall", None).await,
        vec![expected]
    );

    let smaller = map(&[("lat", float(1.0))]);
    let changes = [("location", Some(smaller.clone()))];
    update(&client, &table, "north", &changes, &indexes)
        .await
        .unwrap();
    let shorter = list(&[Value::Int(3)]);
    let changes = [(key("path"), Some(shorter.clone()))].into();
    update_edge(&has, &changes, |w| db_update_edge(&client, &table, w))
        .await
        .unwrap();
    let mut expected = north;
    expected.properties.insert(key("location"), smaller);
    assert_eq!(read_v(&client, &table, "north").await, Some(expected));
    let expected = EdgeWithProperties {
        edge: has,
        properties: props(&[("path", shorter)]),
    };
    assert_eq!(
        read_props(&client, &table, Direction::Out, "north", None).await,
        vec![expected]
    );
}

/// Given acme over east in the path-indexed tree, east and the edge with properties
/// named like grady's own attributes (up, chldn, label, path, degree, revision, born, props), then
/// each reads back as written: from its item, from the children GSI and from both edge items;
/// after east's "label" property is set and its "path" property removed, it reads back so,
/// with its real label and tree path unchanged, each property a top-level attribute.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn properties_named_like_grady_attributes_round_trip() {
    let (client, table) = plant("named-alike").await;
    let g = Graph::builder()
        .storage(dynamodb::storage(client.clone(), &table))
        .trees(org_indexed(&org_index()))
        .build();
    let alike = |i: i64| {
        let names = [
            "up", "chldn", "label", "path", "degree", "revision", "born", "props",
        ];
        names.map(|n| (n, Value::Int(i)))
    };
    // Not namespaced, as no index partition is involved: these are the very names.
    let plain = |i| {
        alike(i)
            .map(|(n, value)| (PropertyKey::parse(n).unwrap(), value))
            .into()
    };
    g.add_vertex(ns("east"), "site", alike(1)).await.unwrap();
    unthrottled(async || {
        g.add_edge(ns("acme"), "has_site", ns("east"), alike(2))
            .await
    })
    .await
    .unwrap();
    let east = Vertex {
        id: v("east"),
        label: Label::parse("site").unwrap(),
        properties: plain(1),
    };

    assert_eq!(g.get_vertex(ns("east")).await, Ok(Some(east.clone())));
    let children = async || {
        let found = g.v_unchecked([ns("acme")]).children("org", None).vertices();
        found.await.unwrap()
    };
    // A GSI lags its table on real DynamoDB.
    assert_eventually(children, vec![east.clone()]).await;
    let has = EdgeWithProperties {
        edge: edge("acme", "has_site", "east"),
        properties: plain(2),
    };
    assert_eq!(
        read_props(&client, &table, Direction::Out, "acme", None).await,
        vec![has.clone()]
    );
    assert_eq!(
        read_props(&client, &table, Direction::In, "east", None).await,
        vec![has]
    );

    let changes = [("label", Some(Value::Int(3))), ("path", None)];
    g.update_vertex(ns("east"), changes).await.unwrap();
    let mut east = east;
    let named = |n| PropertyKey::parse(n).unwrap();
    east.properties.insert(named("label"), Value::Int(3));
    east.properties.remove(&named("path"));
    assert_eq!(g.get_vertex(ns("east")).await, Ok(Some(east)));
    path_under(&client, &table, "east", "").await;
    let raw = client
        .get_item()
        .table_name(&table)
        .set_key(Some(HashMap::from([
            (
                "pk".to_owned(),
                AttributeValue::S(format!("V#{}", ns("east"))),
            ),
            ("sk".to_owned(), AttributeValue::S("V".into())),
        ])));
    let raw = raw
        .consistent_read(true)
        .send()
        .await
        .unwrap()
        .item
        .unwrap();
    let n = |n: i64| AttributeValue::N(n.to_string());
    assert_eq!(raw.get("label"), Some(&n(3)));
    assert_eq!(raw.get("props"), Some(&n(1)));
    assert_eq!(raw.get("path"), None);
    assert_eq!(raw.get("lbl"), Some(&AttributeValue::S("site".into())));
    let crtd = raw.get("crtd").unwrap().as_s().unwrap();
    let crockford = |c: char| c.is_ascii_digit() || "abcdefghjkmnpqrstvwxyz".contains(c);
    assert!(crtd.len() == 26 && crtd.chars().all(crockford), "{crtd}");
}

/// Given a graph handle over the table declaring "name" for equality, "level" for ranges and
/// the tree "org" over "has" edges, when hub, room and the sensors s1 and s2 are written through
/// it (room and s2 under hub, s1 under room), then the name index finds room, the level range
/// from 2 three vertices, the tree step and a repeat down until a sensor both find s1 and s2;
/// after s1 is renamed and s2 removed, the index and the tree follow.
#[tokio::test]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn the_graph_handle_runs_over_the_table() {
    let (client, table) = shared_table("handle").await;
    let has = Labels::from(Label::parse("has").unwrap());
    let org = TreeName::parse("org").unwrap();
    let g = Graph::builder()
        .storage(dynamodb::storage(client, table))
        .indexes(Indexes::from([
            (key("name"), IndexKind::Equality),
            (key("level"), IndexKind::Range),
        ]))
        .trees(
            Trees::parse([(
                org,
                Tree {
                    edges: has,
                    parent: Parent::Source,
                    partition_depth: 0,
                    edge_labels: Labels::none(),
                },
            )])
            .unwrap(),
        )
        .build();
    let things = [
        ("hub", "node", "Hub", 1),
        ("room", "node", "Room", 2),
        ("s1", "sensor", "S1", 3),
        ("s2", "sensor", "S2", 2),
    ];
    for (id, label, name, level) in things {
        let properties = [(key("name"), name.into()), (key("level"), level.into())];
        let add = async || g.add_vertex(v(id), label, properties.clone()).await;
        unthrottled(add).await.unwrap();
    }
    let none: [(PropertyKey, Value); 0] = [];
    for (source, target) in [("hub", "room"), ("room", "s1"), ("hub", "s2")] {
        let add = async || g.add_edge(v(source), "has", v(target), none.clone()).await;
        unthrottled(add).await.unwrap();
    }
    let sorted = |mut ids: Vec<VertexId>| {
        ids.sort();
        ids
    };

    let room = async || g.v_has(key("name"), "Room").ids().await.unwrap();
    assert_eventually(room, vec![v("room")]).await;
    let deep = async || g.v_has_where(key("level"), gte(2)).count().await;
    assert_eventually(deep, Ok(3)).await;
    let sensors = async || {
        let sensors = g.v([v("hub")]).descendants("org", "sensor");
        let mut names = sensors.values(key("name")).await.unwrap();
        names.sort();
        names
    };
    assert_eventually(sensors, vec![Value::from("S1"), Value::from("S2")]).await;
    let down = async || {
        let down = g.v([v("hub")]).repeat(out("has"));
        let down = down.until(|c| c.has_label("sensor")).times(5).ids().await;
        sorted(down.unwrap())
    };
    assert_eventually(down, vec![v("s1"), v("s2")]).await;

    let rename = async || {
        g.update_vertex(v("s1"), [(key("name"), Some("T1".into()))])
            .await
    };
    unthrottled(rename).await.unwrap();
    unthrottled(async || g.remove_edge(v("hub"), "has", v("s2")).await)
        .await
        .unwrap();
    unthrottled(async || g.delete_vertex(v("s2")).await)
        .await
        .unwrap();
    let renamed = async || g.v_has(key("name"), "T1").ids().await;
    assert_eventually(renamed, Ok(vec![v("s1")])).await;
    assert_eventually(async || g.v_has(key("name"), "S2").count().await, Ok(0)).await;
    let below = async || {
        sorted(
            g.v([v("hub")])
                .descendants("org", None)
                .ids()
                .await
                .unwrap(),
        )
    };
    assert_eventually(below, vec![v("room"), v("s1")]).await;
    assert_eventually(async || g.get_vertex(v("s2")).await, Ok(None)).await;
}

/// Given a graph handle over the table shared as an `Arc<Graph>`, with the tree "org" over
/// "has" edges (hub has room and s2, room has s1), when four queries run at once in tasks
/// spawned on a multi-threaded runtime, then each finds what it finds alone: hub has room and
/// s2, s1 is had by room, hub has room, s1 and s2 below it, and two rounds down reach s1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the AWS Emulator: run emulator/test.sh"]
async fn queries_run_in_spawned_tasks_over_the_table() {
    let (client, table) = shared_table("spawned").await;
    let org = TreeName::parse("org").unwrap();
    let tree = Tree {
        edges: Labels::from(Label::parse("has").unwrap()),
        parent: Parent::Source,
        partition_depth: 0,
        edge_labels: Labels::none(),
    };
    let g = Graph::builder()
        .storage(dynamodb::storage(client, table))
        .trees(Trees::parse([(org, tree)]).unwrap())
        .build();
    let none: [(PropertyKey, Value); 0] = [];
    for id in ["hub", "room", "s1", "s2"] {
        unthrottled(async || g.add_vertex(v(id), "node", none.clone()).await)
            .await
            .unwrap();
    }
    for (source, target) in [("hub", "room"), ("room", "s1"), ("hub", "s2")] {
        let add = async || g.add_edge(v(source), "has", v(target), none.clone()).await;
        unthrottled(add).await.unwrap();
    }
    // Ids are namespaced on the test's thread, before the tasks move to the workers.
    let g = Arc::new(g);
    let spawn = |start: &str, query: fn(Query<'_>) -> Query<'_>| {
        let (g, start) = (g.clone(), v(start));
        tokio::spawn(async move { query(g.v([start])).ids().await })
    };
    let found = async || {
        let tasks = [
            spawn("hub", |q| q.out("has")),
            spawn("s1", |q| q.in_("has")),
            spawn("hub", |q| q.descendants("org", None)),
            spawn("hub", |q| q.repeat(out("has")).times(2)),
        ];
        let mut found = Vec::new();
        for task in tasks {
            let mut ids = task.await.unwrap().unwrap();
            ids.sort();
            found.push(ids);
        }
        found
    };
    let expected = vec![
        vec![v("room"), v("s2")],
        vec![v("room")],
        vec![v("room"), v("s1"), v("s2")],
        vec![v("s1")],
    ];
    assert_eventually(found, expected).await;
}
