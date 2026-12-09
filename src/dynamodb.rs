//! DynamoDB adapter: the only module that names the AWS SDK. Wrap these in closures for `logic`.

use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, RandomState};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::AsyncSleep;
use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::error::ProvideErrorMetadata;
use aws_sdk_dynamodb::operation::delete_item::DeleteItemError;
use aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::operation::update_item::UpdateItemError;
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{
    AttributeValue, CancellationReason, ConditionCheck, Delete, KeysAndAttributes, Put,
    ReturnValue, ReturnValuesOnConditionCheckFailure, TransactWriteItem, Update,
};

use crate::domain::{Float, RESERVED, SEP, Value};
use crate::graph::{Storage, Stored};
use crate::keys::{
    Attach, Detach, EdgeDelete, EdgeIndexKeys, EdgeItem, EdgeReindex, EdgeUpdate, EdgeWrite,
    IndexItem, IndexQuery, Indexed, IndexedEdge, Key, KeyRange, Place, Read, Record, Rehang, Stay,
    TreeIndex, TreePath, Ulid, VertexDelete, VertexUpdate, VertexWrite, ancestor_list,
    ancestors_from_list,
};
use crate::logic::StoreError;

/// Error and cancellation codes DynamoDB uses when it refuses a request for capacity.
const THROTTLING: [&str; 5] = [
    "ThrottlingException",
    "ThrottlingError",
    "ProvisionedThroughputExceeded",
    "RequestLimitExceeded",
    "ThroughputExceeded",
];

/// This adapter as the storage of a graph handle: each operation calls the function of the
/// same name here, on `table`; vertex reads and edge queries read as the handle asks, the other
/// reads eventually.
pub fn storage(client: Client, table: impl Into<String>) -> Storage {
    let table: Arc<str> = table.into().into();
    macro_rules! port {
        ($operation:ident $(, $read:expr)?) => {{
            let (client, table) = (client.clone(), table.clone());
            move |input| -> Stored<_> {
                let (client, table) = (client.clone(), table.clone());
                Box::pin(async move { $operation(&client, &table, input $(, $read)?).await })
            }
        }};
        (read $operation:ident) => {{
            let (client, table) = (client.clone(), table.clone());
            move |(input, read)| -> Stored<_> {
                let (client, table) = (client.clone(), table.clone());
                Box::pin(async move { $operation(&client, &table, input, read).await })
            }
        }};
    }
    Storage::builder()
        .query_edges(port!(read query_edges))
        .get_vertices(port!(read get_vertices))
        .get_edges(port!(get_edges, Read::Eventual))
        .query_prefix(port!(query_prefix, Read::Eventual))
        .query_index(port!(query_index))
        .query_range(port!(query_range, Read::Eventual))
        .get_vertex(port!(read get_vertex))
        .put_vertex(port!(put_vertex))
        .update_vertex(port!(update_vertex))
        .delete_vertex(port!(delete_vertex))
        .put_edge(port!(put_edge))
        .update_edge(port!(update_edge))
        .delete_edge(port!(delete_edge))
        .reindex_edges(port!(reindex_edges))
        .next_ordinal(port!(next_ordinal))
        .rehang(port!(rehang))
        .build()
}

fn is_throttling(text: &str) -> bool {
    THROTTLING.iter().any(|code| text.contains(code))
}

// Every SDK error ends here, so throttling is recognised by its code in the rendered error.
fn other<E: std::error::Error>(e: E) -> StoreError {
    let text = DisplayErrorContext(e).to_string();
    if is_throttling(&text) {
        StoreError::Throttled
    } else {
        StoreError::Other(text)
    }
}

/// Why a transaction was cancelled.
#[derive(Debug, PartialEq)]
enum Refusal {
    /// The first operation, in request order, whose condition failed, with the item it found
    /// if the operation asked for it.
    Condition(usize, Option<HashMap<String, AttributeValue>>),
    Store(StoreError),
}

async fn transact(client: &Client, items: Vec<TransactWriteItem>) -> Result<(), Refusal> {
    let request = client
        .transact_write_items()
        .set_transact_items(Some(items));
    let e = match request.send().await {
        Ok(_) => return Ok(()),
        Err(e) => e.into_service_error(),
    };
    if let TransactWriteItemsError::TransactionCanceledException(c) = &e
        && let Some(refusal) = refusal(c.cancellation_reasons())
    {
        return Err(refusal);
    }
    Err(Refusal::Store(other(e)))
}

/// Counts one more child of the vertex at `parent` in `tree` (`ADD nxt#<tree> 1`) and
/// returns the count, from 1. `Missing` if the vertex does not exist; nothing is written then.
pub async fn next_ordinal(
    client: &Client,
    table: &str,
    (parent, tree): (Key, String),
) -> Result<u64, StoreError> {
    let sent = (client.update_item().table_name(table))
        .set_key(Some(key_item(parent.clone())))
        .update_expression("ADD #next :one")
        .condition_expression("attribute_exists(#pk)")
        .expression_attribute_names("#next", format!("{NEXT}{tree}"))
        .expression_attribute_names("#pk", PK)
        .expression_attribute_values(":one", AttributeValue::N("1".into()))
        .return_values(ReturnValue::UpdatedNew)
        .send()
        .await;
    let out = sent.map_err(|e| match e.into_service_error() {
        UpdateItemError::ConditionalCheckFailedException(_) => StoreError::Missing(parent),
        e => alone(e),
    })?;
    let count = out.attributes().and_then(|a| a.values().next());
    let count = count.and_then(|n| n.as_n().ok()?.parse().ok());
    count.ok_or_else(|| StoreError::Other("ADD returned no count".into()))
}

/// One update sent alone: a transaction costs twice the write units. Refused as a transaction
/// of it would be.
// shortcut: unlike a transaction, a write the SDK retries after a lost reply fails its own
// condition (Conflict or Missing); fine while callers retry by reading again.
async fn update_alone(client: &Client, u: Update) -> Result<(), Refusal> {
    let sent = client
        .update_item()
        .table_name(u.table_name)
        .set_key(Some(u.key))
        .update_expression(u.update_expression)
        .set_condition_expression(u.condition_expression)
        .set_expression_attribute_names(u.expression_attribute_names)
        .set_expression_attribute_values(u.expression_attribute_values)
        .set_return_values_on_condition_check_failure(u.return_values_on_condition_check_failure)
        .send()
        .await;
    sent.map(|_| ()).map_err(|e| match e.into_service_error() {
        UpdateItemError::ConditionalCheckFailedException(c) => {
            Refusal::Condition(0, found(c.item()))
        }
        e => Refusal::Store(alone(e)),
    })
}

/// One delete sent alone, as [`update_alone`].
async fn delete_alone(client: &Client, d: Delete) -> Result<(), Refusal> {
    let sent = client
        .delete_item()
        .table_name(d.table_name)
        .set_key(Some(d.key))
        .set_condition_expression(d.condition_expression)
        .set_expression_attribute_names(d.expression_attribute_names)
        .set_expression_attribute_values(d.expression_attribute_values)
        .set_return_values_on_condition_check_failure(d.return_values_on_condition_check_failure)
        .send()
        .await;
    sent.map(|_| ()).map_err(|e| match e.into_service_error() {
        DeleteItemError::ConditionalCheckFailedException(c) => {
            Refusal::Condition(0, found(c.item()))
        }
        e => Refusal::Store(alone(e)),
    })
}

/// The item a failed condition found; none when the item is absent.
fn found(
    item: Option<&HashMap<String, AttributeValue>>,
) -> Option<HashMap<String, AttributeValue>> {
    item.filter(|i| !i.is_empty()).cloned()
}

/// A plain write that meets another writer's transaction conflicts, as in a transaction.
fn alone<E: ProvideErrorMetadata + std::error::Error>(e: E) -> StoreError {
    if e.code() == Some("TransactionConflictException") {
        StoreError::Conflict
    } else {
        other(e)
    }
}

/// The first failed condition, else a conflict with another transaction, which is retryable.
/// `reasons` has one entry per operation, in request order.
fn refusal(reasons: &[CancellationReason]) -> Option<Refusal> {
    let first = |code| reasons.iter().position(|r| r.code() == Some(code));
    if let Some(i) = first("ConditionalCheckFailed") {
        return Some(Refusal::Condition(i, reasons[i].item().cloned()));
    }
    first("TransactionConflict")
        .map(|_| Refusal::Store(StoreError::Conflict))
        .or_else(|| {
            let throttled = reasons.iter().any(|r| r.code().is_some_and(is_throttling));
            throttled.then_some(Refusal::Store(StoreError::Throttled))
        })
}

/// The table's partition and sort key. grady's attribute names are reserved (`domain::RESERVED`)
/// or hold `#`, so no property key is one; expressions name each through the placeholder
/// `#<name>` (`placeholder`), as several are DynamoDB reserved words.
const PK: &str = "pk";
const SK: &str = "sk";

/// Per tree: the vertex's count of children ever attached, never decreased.
const NEXT: &str = "nxt#";

/// The vertex attribute holding its ancestors in a tree, root-most first, as
/// `keys::ancestor_list` joins them; absent when it has no parent.
const UP: &str = "up#";
/// The vertex attribute counting its children in a tree; absent until it has had one.
const KIDS: &str = "chldn#";
/// Per tree: the vertex's path, under a name no GSI uses.
const PTH: &str = "pth#";

/// The membership item's attributes in its tree: the path (sort key of the `subtree` and
/// `labels` GSIs), their partition keys, the partition and sort key of the `children` GSI.
const PATH: &str = "tpth";
const SUBTREE: &str = "sbtr";
const LABELS: &str = "lblx";
const CHILDREN: &str = "prnt";
const SIBLING: &str = "chld";

/// The vertex's label, its edge item count, its property revision and its creation stamp.
const LABEL: &str = "lbl";
const DEGREE: &str = "dgr";
const REVISION: &str = "rev";
const BORN: &str = "crtd";

/// A ULID no other creation stamp gets: the time and 80 random bits.
pub fn ulid() -> Ulid {
    let since = SystemTime::now().duration_since(UNIX_EPOCH);
    let millis = since.map_or(0, |d| d.as_millis() as u64);
    let random = |part: u8| u128::from(RandomState::new().hash_one(part));
    Ulid::new(millis, random(0) << 64 | random(1))
}

/// The name placeholder of a grady attribute; generated ones (`#p0`, `#u0`, ...) hold a digit.
fn placeholder(name: &str) -> String {
    format!("#{name}")
}

/// Adds `n` to the degree of the vertex at `key`, which must exist, and applies the parts of
/// `attach`, `detach` and `stay` that concern it, under their conditions. Returns the old item
/// when a condition fails.
fn vertex_update(
    table: &str,
    key: &Key,
    n: i64,
    attach: &[Attach],
    detach: &[Detach],
    stay: &[Stay],
    indexed: &[IndexedEdge],
) -> Result<TransactWriteItem, StoreError> {
    let (mut set, mut add, mut remove) = (Vec::new(), vec![format!("#{DEGREE} :n")], Vec::new());
    let mut conditions = vec!["attribute_exists(#pk)".to_owned()];
    let mut names = HashMap::from([
        ("#pk".to_owned(), PK.to_owned()),
        (placeholder(DEGREE), DEGREE.to_owned()),
    ]);
    let number = |n: i64| AttributeValue::N(n.to_string());
    let mut values = HashMap::from([(":n".to_owned(), number(n))]);
    for (i, a) in attach.iter().enumerate() {
        let (up, kids) = (format!("#u{i}"), format!("#k{i}"));
        if a.child == *key {
            set.push(format!("{up} = :u{i}"));
            values.insert(
                format!(":u{i}"),
                AttributeValue::S(ancestor_list(&a.ancestors)),
            );
            conditions.push(format!(
                "attribute_not_exists({up}) AND (attribute_not_exists({kids}) OR {kids} = :zero) \
                 AND #{LABEL} = :l{i}"
            ));
            if let Some(r) = &a.reindex {
                conditions.push(format!("#{DEGREE} = :ad{i}"));
                values.insert(format!(":ad{i}"), number(r.degree as i64));
            }
            values.insert(":zero".into(), number(0));
            values.insert(format!(":l{i}"), AttributeValue::S(a.label.clone()));
            names.insert(placeholder(LABEL), LABEL.into());
        }
        if a.parent == *key {
            add.push(format!("{kids} :one"));
            values.insert(":one".into(), number(1));
            match &a.ancestors[..a.ancestors.len() - 1] {
                [] => conditions.push(format!("attribute_not_exists({up})")),
                above => {
                    conditions.push(format!("{up} = :p{i}"));
                    values.insert(format!(":p{i}"), AttributeValue::S(ancestor_list(above)));
                }
            }
        }
        if a.child == *key || a.parent == *key {
            names.insert(up, format!("{UP}{}", a.tree));
            names.insert(kids, format!("{KIDS}{}", a.tree));
        }
        if a.child == *key {
            let index = &a.index;
            // The attach copies the child's properties: it holds only on the revision read.
            unchanged(
                &mut conditions,
                &mut names,
                &mut values,
                &format!("a{i}"),
                index.revision,
                &index.born,
            );
            let keys = &index.keys;
            set.push(format!("#ap{i} = :ap{i}"));
            names.insert(format!("#ap{i}"), format!("{PTH}{}", a.tree));
            values.insert(
                format!(":ap{i}"),
                AttributeValue::S(keys.path.as_str().to_owned()),
            );
        }
        if a.parent == *key {
            // The child's path extends the parent's as read: a parent moved since has another.
            names.insert(format!("#pp{i}"), format!("{PTH}{}", a.tree));
            match &a.index.above {
                None => conditions.push(format!("attribute_not_exists(#pp{i})")),
                Some(above) => {
                    conditions.push(format!("#pp{i} = :above{i}"));
                    let above = AttributeValue::S(above.as_str().to_owned());
                    values.insert(format!(":above{i}"), above);
                }
            }
        }
    }
    for (i, d) in detach.iter().enumerate() {
        let (up, kids) = (format!("#du{i}"), format!("#dk{i}"));
        if d.child == *key {
            remove.push(up.clone());
            values.insert(
                format!(":d{i}"),
                AttributeValue::S(ancestor_list(&d.ancestors)),
            );
            conditions.push(format!(
                "{up} = :d{i} AND (attribute_not_exists({kids}) OR {kids} = :zero) \
                 AND #{LABEL} = :dl{i}"
            ));
            if let Some(r) = &d.reindex {
                conditions.push(format!("#{DEGREE} = :dd{i}"));
                values.insert(format!(":dd{i}"), number(r.degree as i64));
            }
            values.insert(":zero".into(), number(0));
            values.insert(format!(":dl{i}"), AttributeValue::S(d.label.clone()));
            names.insert(placeholder(LABEL), LABEL.into());
        }
        if d.parent == *key {
            add.push(format!("{kids} :less"));
            values.insert(":less".into(), number(-1));
        }
        // DynamoDB refuses a name the expressions do not use: the parent's ancestors here.
        if d.child == *key {
            names.insert(up, format!("{UP}{}", d.tree));
        }
        if d.child == *key {
            let m = &d.membership;
            let tag = format!("d{i}");
            unchanged(
                &mut conditions,
                &mut names,
                &mut values,
                &tag,
                m.revision,
                &m.born,
            );
            remove.push(format!("#dp{i}"));
            names.insert(format!("#dp{i}"), format!("{PTH}{}", d.tree));
        }
        if d.child == *key || d.parent == *key {
            names.insert(kids, format!("{KIDS}{}", d.tree));
        }
    }
    for (i, s) in stay.iter().filter(|s| s.child == *key).enumerate() {
        let up = format!("#su{i}");
        if s.ancestors.is_empty() {
            conditions.push(format!("attribute_not_exists({up})"));
        } else {
            conditions.push(format!("{up} = :su{i}"));
            values.insert(
                format!(":su{i}"),
                AttributeValue::S(ancestor_list(&s.ancestors)),
            );
        }
        names.insert(up, format!("{UP}{}", s.tree));
    }
    // The source of an indexed edge still has the path it was read with, in each tree.
    for (n, i) in indexed.iter().enumerate().filter(|(_, i)| i.source == *key) {
        let (ep, eu) = (format!("#ep{n}"), format!("#eu{n}"));
        names.insert(ep.clone(), format!("{PTH}{}", i.tree));
        match &i.read {
            None => conditions.push(format!("attribute_not_exists({ep})")),
            Some(keys) => {
                // A path repeats across roots; the ancestors pin the partition.
                conditions.push(format!("{ep} = :ep{n} AND {eu} = :eu{n}"));
                names.insert(eu, format!("{UP}{}", i.tree));
                values.insert(
                    format!(":ep{n}"),
                    AttributeValue::S(keys.path.as_str().to_owned()),
                );
                let up = AttributeValue::S(ancestor_list(&i.ancestors));
                values.insert(format!(":eu{n}"), up);
            }
        }
    }
    // One revision step however many path-indexed trees the write moves the vertex in: an
    // update names `rev` once.
    let moved = attach.iter().any(|a| a.child == *key) || detach.iter().any(|d| d.child == *key);
    if moved {
        add.push(format!("#{REVISION} :one"));
        values.insert(":one".into(), number(1));
    }
    let mut expression = format!("ADD {}", add.join(", "));
    if !set.is_empty() {
        expression = format!("SET {} {expression}", set.join(", "));
    }
    if !remove.is_empty() {
        expression = format!("REMOVE {} {expression}", remove.join(", "));
    }
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(key.clone())))
        .update_expression(expression)
        .condition_expression(conditions.join(" AND "))
        .set_expression_attribute_names(Some(names))
        .set_expression_attribute_values(Some(values))
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .build()
        .map_err(other)?;
    Ok(TransactWriteItem::builder().update(update).build())
}

/// Conditions a vertex update on the revision and creation stamp as read, under value
/// placeholders tagged `tag`.
fn unchanged(
    conditions: &mut Vec<String>,
    names: &mut HashMap<String, String>,
    values: &mut HashMap<String, AttributeValue>,
    tag: &str,
    revision: u64,
    born: &str,
) {
    conditions.push(format!("#{REVISION} = :r{tag} AND #{BORN} = :b{tag}"));
    names.insert(placeholder(REVISION), REVISION.to_owned());
    names.insert(placeholder(BORN), BORN.to_owned());
    values.insert(format!(":r{tag}"), AttributeValue::N(revision.to_string()));
    values.insert(format!(":b{tag}"), AttributeValue::S(born.to_owned()));
}

/// Applies an edge write in one transaction, each vertex's degree and tree changes in one
/// update. Nothing is written when it is refused: `Missing` if a `degree` key is absent, else
/// `Conflict` if an `attach` or `indexed` no longer holds, else `AlreadyExists` if a `put` key
/// exists.
pub async fn put_edge(client: &Client, table: &str, write: EdgeWrite) -> Result<(), StoreError> {
    // The vertex updates go first, so a missing vertex is the first failure reported.
    let mut items = Vec::new();
    for (key, n) in &write.degree {
        items.push(vertex_update(
            table,
            key,
            *n as i64,
            &write.attach,
            &[],
            &[],
            &write.indexed,
        )?);
    }
    for key in &write.put {
        let mut item = key_item(key.clone());
        item.extend(attributes(write.properties.clone()));
        let indexed = write.indexed.iter().find(|i| i.item == *key);
        if let Some(keys) = indexed.and_then(|i| i.keys.as_ref()) {
            item.insert(LABELS.into(), AttributeValue::S(keys.labels.clone()));
            item.insert(
                PATH.into(),
                AttributeValue::S(keys.path.as_str().to_owned()),
            );
        }
        let put = Put::builder()
            .table_name(table)
            .set_item(Some(item))
            .condition_expression("attribute_not_exists(#pk)")
            .expression_attribute_names("#pk", PK)
            .build()
            .map_err(other)?;
        items.push(TransactWriteItem::builder().put(put).build());
    }
    for a in &write.attach {
        items.push(membership_put(table, &a.label, &a.index)?);
    }
    // Each update of an out-edge given keys goes last, so its index tells it apart.
    let reindexed = items.len();
    for (key, keys) in write
        .attach
        .iter()
        .flat_map(|a| &a.reindex)
        .flat_map(|r| &r.edges)
    {
        items.push(edge_reindex(table, key, keys.as_ref())?);
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(i, None) if i < write.degree.len() => {
            StoreError::Missing(write.degree[i].0.clone())
        }
        Refusal::Condition(i, Some(_)) if i < write.degree.len() => StoreError::Conflict,
        Refusal::Condition(i, _) if i >= reindexed => StoreError::Conflict,
        Refusal::Condition(..) => StoreError::AlreadyExists,
        Refusal::Store(e) => e,
    })
}

/// The child's membership item of an attach: its label, properties as read and index keys.
/// No condition: the child's update already holds it had no place in the tree.
fn membership_put(
    table: &str,
    label: &str,
    index: &Indexed,
) -> Result<TransactWriteItem, StoreError> {
    let keys = &index.keys;
    let mut item = key_item(index.membership.clone());
    item.insert(LABEL.into(), AttributeValue::S(label.to_owned()));
    item.extend(attributes(index.properties.clone()));
    for (name, value) in [
        (PATH, keys.path.as_str()),
        (SUBTREE, keys.subtree.as_str()),
        (LABELS, keys.labels.as_str()),
        (CHILDREN, keys.children.as_str()),
        (SIBLING, keys.sibling.as_str()),
    ] {
        item.insert(name.into(), AttributeValue::S(value.to_owned()));
    }
    let put = Put::builder()
        .table_name(table)
        .set_item(Some(item))
        .build()
        .map_err(other)?;
    Ok(TransactWriteItem::builder().put(put).build())
}

/// An update's clauses and placeholders, a property key being a placeholder's value as it may
/// be a reserved word or hold any character.
#[derive(Default, Clone)]
struct Clauses {
    set: Vec<String>,
    remove: Vec<String>,
    names: HashMap<String, String>,
    values: HashMap<String, AttributeValue>,
}

impl Clauses {
    /// One `SET` (`Some`) or `REMOVE` (`None`) of a top-level property attribute per change.
    fn of(changes: BTreeMap<String, Option<Value>>) -> Self {
        let mut clauses = Self::default();
        for (i, (key, value)) in changes.into_iter().enumerate() {
            clauses.names.insert(format!("#p{i}"), key);
            match value {
                Some(value) => {
                    clauses.values.insert(format!(":p{i}"), to_attr(value));
                    clauses.set.push(format!("#p{i} = :p{i}"));
                }
                None => clauses.remove.push(format!("#p{i}")),
            }
        }
        clauses
    }

    fn expression(&self) -> String {
        let mut expression = Vec::new();
        if !self.set.is_empty() {
            expression.push(format!("SET {}", self.set.join(", ")));
        }
        if !self.remove.is_empty() {
            expression.push(format!("REMOVE {}", self.remove.join(", ")));
        }
        expression.join(" ")
    }
}

/// Applies an edge update in one transaction: each change is its own `SET` or `REMOVE` of a
/// property attribute, so other properties are left alone; no change is a condition check.
/// Nothing is written when it is refused: `Missing` naming the first absent key.
// shortcut: all changes go in one update expression, which DynamoDB caps at 4 KB; very large
// change sets fail as a storage error. Split them when that is needed.
pub async fn update_edge(
    client: &Client,
    table: &str,
    write: EdgeUpdate,
) -> Result<(), StoreError> {
    let mut clauses = Clauses::of(write.changes);
    clauses.names.insert("#pk".into(), PK.into());
    let exists = "attribute_exists(#pk)";
    let mut items = Vec::new();
    for key in &write.keys {
        let key = Some(key_item(key.clone()));
        let names = Some(clauses.names.clone());
        let item = match clauses.expression() {
            e if e.is_empty() => {
                let check = ConditionCheck::builder()
                    .table_name(table)
                    .set_key(key)
                    .condition_expression(exists)
                    .set_expression_attribute_names(names)
                    .build()
                    .map_err(other)?;
                TransactWriteItem::builder().condition_check(check).build()
            }
            e => {
                let update = Update::builder()
                    .table_name(table)
                    .set_key(key)
                    .update_expression(e)
                    .condition_expression(exists)
                    .set_expression_attribute_names(names)
                    // DynamoDB rejects an empty values map, as a removal-only update has.
                    .set_expression_attribute_values(
                        (!clauses.values.is_empty()).then(|| clauses.values.clone()),
                    )
                    .build()
                    .map_err(other)?;
                TransactWriteItem::builder().update(update).build()
            }
        };
        items.push(item);
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(i, _) => StoreError::Missing(write.keys[i].clone()),
        Refusal::Store(e) => e,
    })
}

/// Applies an edge delete in one transaction, each vertex's degree and tree changes in one
/// update. Nothing is written when it is refused: `Missing` naming the first absent `delete`
/// key, else the first absent `degree` key, else `Conflict` if a `detach` or `stay` no
/// longer holds.
pub async fn delete_edge(
    client: &Client,
    table: &str,
    write: EdgeDelete,
) -> Result<(), StoreError> {
    let mut items = Vec::new();
    for key in &write.delete {
        let delete = Delete::builder()
            .table_name(table)
            .set_key(Some(key_item(key.clone())))
            .condition_expression("attribute_exists(#pk)")
            .expression_attribute_names("#pk", PK)
            .build()
            .map_err(other)?;
        items.push(TransactWriteItem::builder().delete(delete).build());
    }
    for (key, n) in &write.degree {
        let (detach, stay) = (&write.detach, &write.stay);
        items.push(vertex_update(
            table,
            key,
            -(*n as i64),
            &[],
            detach,
            stay,
            &[],
        )?);
    }
    for key in (write.detach.iter()).map(|d| &d.membership.key) {
        items.push(delete_key(table, key.clone())?);
    }
    for (key, keys) in write
        .detach
        .iter()
        .flat_map(|d| &d.reindex)
        .flat_map(|r| &r.edges)
    {
        items.push(edge_reindex(table, key, keys.as_ref())?);
    }
    // After the deletes and the vertex updates only an out-edge update has a condition.
    let vertices = 2 + write.degree.len();
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(i, _) if i < 2 => StoreError::Missing(write.delete[i].clone()),
        Refusal::Condition(i, None) if i < vertices => {
            StoreError::Missing(write.degree[i - 2].0.clone())
        }
        Refusal::Condition(..) => StoreError::Conflict,
        Refusal::Store(e) => e,
    })
}

/// Re-indexes out-edges in one transaction: a ConditionCheck that the source still has the path
/// of `keys` as its `pth#<tree>` (none for `None`), then one update per edge. Nothing is written
/// when it is refused: `Moved` if the source is not as given (or gone), else `Missing` naming
/// the first absent edge.
pub async fn reindex_edges(
    client: &Client,
    table: &str,
    write: EdgeReindex,
) -> Result<(), StoreError> {
    let check = ConditionCheck::builder()
        .table_name(table)
        .set_key(Some(key_item(write.source.clone())))
        .expression_attribute_names("#path", format!("{PTH}{}", write.tree));
    // A path's equality fails on a missing item by itself; its absence does not.
    let check = match &write.keys {
        None => check
            .condition_expression("attribute_exists(#pk) AND attribute_not_exists(#path)")
            .expression_attribute_names("#pk", PK),
        // A path repeats across roots; the ancestors pin the partition.
        Some(keys) => check
            .condition_expression("#path = :p AND #up = :u")
            .expression_attribute_names("#up", format!("{UP}{}", write.tree))
            .expression_attribute_values(":p", AttributeValue::S(keys.path.as_str().to_owned()))
            .expression_attribute_values(":u", AttributeValue::S(ancestor_list(&write.ancestors))),
    };
    let check = check.build().map_err(other)?;
    let mut items = vec![TransactWriteItem::builder().condition_check(check).build()];
    for (key, keys) in &write.edges {
        items.push(edge_reindex(table, key, keys.as_ref())?);
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(0, _) => StoreError::Moved,
        Refusal::Condition(i, _) => StoreError::Missing(write.edges[i - 1].0.clone()),
        Refusal::Store(e) => e,
    })
}

/// Sets an existing edge item's keys in the labels index (`Some`) or removes them.
/// Applies a move in one transaction: the vertex's update and membership item, its re-indexed
/// out-edges and, at the top of a moved subtree, its tree edge and both parents. Nothing is
/// written when a condition fails: `Conflict`.
pub async fn rehang(client: &Client, table: &str, write: Rehang) -> Result<(), StoreError> {
    let tree = &write.tree;
    let number = |n: i64| AttributeValue::N(n.to_string());
    let text = |s: &str| AttributeValue::S(s.to_owned());
    let mut names = HashMap::from([
        ("#up".to_owned(), format!("{UP}{tree}")),
        ("#path".to_owned(), format!("{PTH}{tree}")),
        (placeholder(LABEL), LABEL.to_owned()),
    ]);
    let mut values = HashMap::from([
        (":up".to_owned(), text(&ancestor_list(&write.ancestors))),
        (":path".to_owned(), text(write.index.keys.path.as_str())),
        (":one".to_owned(), number(1)),
        (":l".to_owned(), text(&write.label)),
    ]);
    let mut conditions = vec![format!("#{LABEL} = :l")];
    match write.before.is_empty() {
        true => conditions.push("attribute_not_exists(#up)".into()),
        false => {
            conditions.push("#up = :bu".into());
            values.insert(":bu".into(), text(&ancestor_list(&write.before)));
        }
    }
    match &write.before_path {
        None => conditions.push("attribute_not_exists(#path)".into()),
        Some(path) => {
            conditions.push("#path = :bp".into());
            values.insert(":bp".into(), text(path.as_str()));
        }
    }
    let (i, mut add) = (&write.index, format!("#{REVISION} :one"));
    unchanged(
        &mut conditions,
        &mut names,
        &mut values,
        "m",
        i.revision,
        &i.born,
    );
    if let Some(r) = &write.reindex {
        conditions.push(format!("#{DEGREE} = :d"));
        names.insert(placeholder(DEGREE), DEGREE.to_owned());
        values.insert(":d".into(), number(r.degree as i64));
    }
    // A root gains the new edge's item in its partition; a moved child loses one and gains one.
    if write
        .edge
        .as_ref()
        .is_some_and(|e| e.from.is_none() && !e.kept)
    {
        add.push_str(&format!(", #{DEGREE} :one"));
        names.insert(placeholder(DEGREE), DEGREE.to_owned());
    }
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(write.vertex.clone())))
        .update_expression(format!("SET #up = :up, #path = :path ADD {add}"))
        .condition_expression(conditions.join(" AND "))
        .set_expression_attribute_names(Some(names))
        .set_expression_attribute_values(Some(values))
        .build()
        .map_err(other)?;
    let mut items = vec![
        TransactWriteItem::builder().update(update).build(),
        membership_put(table, &write.label, &write.index)?,
    ];
    for (key, keys) in write.reindex.iter().flat_map(|r| &r.edges) {
        items.push(edge_reindex(table, key, keys.as_ref())?);
    }
    if let Some(under) = &write.under {
        let above = &write.ancestors[..write.ancestors.len() - 1];
        let path = write.index.above.as_ref();
        let check = ConditionCheck::builder()
            .table_name(table)
            .set_key(Some(key_item(under.clone())))
            .expression_attribute_names("#up", format!("{UP}{tree}"))
            .expression_attribute_names("#path", format!("{PTH}{tree}"));
        let (up, check) = match above {
            [] => ("attribute_not_exists(#up)", check),
            above => {
                let check = check
                    .expression_attribute_values(":up", AttributeValue::S(ancestor_list(above)));
                ("#up = :up", check)
            }
        };
        let (at, check) = match path {
            None => ("attribute_not_exists(#path)", check),
            Some(path) => {
                let check = check.expression_attribute_values(
                    ":path",
                    AttributeValue::S(path.as_str().to_owned()),
                );
                ("#path = :path", check)
            }
        };
        let check = check.condition_expression(format!("{up} AND {at}"));
        items.push(
            TransactWriteItem::builder()
                .condition_check(check.build().map_err(other)?)
                .build(),
        );
    }
    if let Some(e) = &write.edge {
        if let Some(from) = &e.from {
            items.push(parent_update(table, tree, from, (-1, -1), None)?);
        }
        let above = &write.ancestors[..write.ancestors.len() - 1];
        let to = (above, write.index.above.as_ref());
        items.push(parent_update(
            table,
            tree,
            &e.to,
            (i64::from(!e.kept), 1),
            Some(to),
        )?);
        for key in &e.delete {
            let delete = Delete::builder()
                .table_name(table)
                .set_key(Some(key_item(key.clone())))
                .condition_expression("attribute_exists(#pk)")
                .expression_attribute_names("#pk", PK)
                .build()
                .map_err(other)?;
            items.push(TransactWriteItem::builder().delete(delete).build());
        }
        for key in e.put.iter().filter(|_| e.kept) {
            let check = ConditionCheck::builder()
                .table_name(table)
                .set_key(Some(key_item(key.clone())))
                .condition_expression("attribute_exists(#pk)")
                .expression_attribute_names("#pk", PK)
                .build()
                .map_err(other)?;
            items.push(TransactWriteItem::builder().condition_check(check).build());
        }
        for key in e.put.iter().filter(|_| !e.kept) {
            let mut item = key_item(key.clone());
            item.extend(attributes(e.properties.clone()));
            let put = Put::builder()
                .table_name(table)
                .set_item(Some(item))
                .condition_expression("attribute_not_exists(#pk)")
                .expression_attribute_names("#pk", PK)
                .build()
                .map_err(other)?;
            items.push(TransactWriteItem::builder().put(put).build());
        }
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(..) => StoreError::Conflict,
        Refusal::Store(e) => e,
    })
}

/// A parent's update in a move: its degree and child count move by `(degree, children)`; the
/// new parent must still have the ancestors and path `at` (absent for a root).
fn parent_update(
    table: &str,
    tree: &str,
    key: &Key,
    (degree, children): (i64, i64),
    at: Option<(&[String], Option<&TreePath>)>,
) -> Result<TransactWriteItem, StoreError> {
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(key.clone())))
        .update_expression(format!("ADD #{DEGREE} :d, #kids :n"))
        .expression_attribute_names(placeholder(DEGREE), DEGREE)
        .expression_attribute_names("#kids", format!("{KIDS}{tree}"))
        .expression_attribute_names("#pk", PK)
        .expression_attribute_values(":d", AttributeValue::N(degree.to_string()))
        .expression_attribute_values(":n", AttributeValue::N(children.to_string()));
    let update = match at {
        None => update.condition_expression("attribute_exists(#pk)"),
        Some((above, path)) => {
            let mut conditions = vec!["attribute_exists(#pk)".to_owned()];
            let update = update
                .expression_attribute_names("#up", format!("{UP}{tree}"))
                .expression_attribute_names("#path", format!("{PTH}{tree}"));
            let update = match above {
                [] => {
                    conditions.push("attribute_not_exists(#up)".into());
                    update
                }
                above => {
                    conditions.push("#up = :up".into());
                    update
                        .expression_attribute_values(":up", AttributeValue::S(ancestor_list(above)))
                }
            };
            let update = match path {
                None => {
                    conditions.push("attribute_not_exists(#path)".into());
                    update
                }
                Some(path) => {
                    conditions.push("#path = :path".into());
                    update.expression_attribute_values(
                        ":path",
                        AttributeValue::S(path.as_str().to_owned()),
                    )
                }
            };
            update.condition_expression(conditions.join(" AND "))
        }
    };
    Ok(TransactWriteItem::builder()
        .update(update.build().map_err(other)?)
        .build())
}

fn edge_reindex(
    table: &str,
    key: &Key,
    keys: Option<&EdgeIndexKeys>,
) -> Result<TransactWriteItem, StoreError> {
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(key.clone())))
        .condition_expression("attribute_exists(#pk)")
        .expression_attribute_names("#pk", PK)
        .expression_attribute_names(placeholder(LABELS), LABELS)
        .expression_attribute_names(placeholder(PATH), PATH);
    let update = match keys {
        None => update.update_expression(format!("REMOVE #{LABELS}, #{PATH}")),
        Some(keys) => update
            .update_expression(format!("SET #{LABELS} = :l, #{PATH} = :p"))
            .expression_attribute_values(":l", AttributeValue::S(keys.labels.clone()))
            .expression_attribute_values(":p", AttributeValue::S(keys.path.as_str().to_owned())),
    };
    Ok(TransactWriteItem::builder()
        .update(update.build().map_err(other)?)
        .build())
}

fn prefix_query(client: &Client, table: &str, prefix: Key, read: Read) -> QueryFluentBuilder {
    let query = client
        .query()
        .table_name(table)
        .consistent_read(read == Read::Strong)
        .expression_attribute_names("#pk", PK)
        .expression_attribute_values(":pk", AttributeValue::S(prefix.pk));
    query
        .key_condition_expression("#pk = :pk AND begins_with(#sk, :sk)")
        .expression_attribute_names("#sk", SK)
        .expression_attribute_values(":sk", AttributeValue::S(prefix.sk))
}

/// Every key in the partition whose sort key starts with the prefix, across all pages, as fresh
/// as `read` asks.
pub async fn query_prefix(
    client: &Client,
    table: &str,
    prefix: Key,
    read: Read,
) -> Result<Vec<Key>, StoreError> {
    query_keys(prefix_query(client, table, prefix, read)).await
}

/// Every vertex a tree index holds in the partition whose sort key starts with the prefix, with
/// its label, properties and path, or for `TreeIndex::Edges` every edge item with its
/// properties and its source's path, across all pages. A GSI read: eventually consistent only.
/// The table needs the GSIs `subtree` (`sbtr`, `tpth`), `labels` (`lblx`, `tpth`) and
/// `children` (`prnt`, `chld`), each projecting every attribute.
pub async fn query_index(
    client: &Client,
    table: &str,
    query: IndexQuery,
) -> Result<Vec<IndexItem>, StoreError> {
    let (index, hash, range) = match query.index {
        TreeIndex::Subtree => ("subtree", SUBTREE, PATH),
        TreeIndex::Labels => ("labels", LABELS, PATH),
        TreeIndex::Children => ("children", CHILDREN, SIBLING),
        TreeIndex::Edges => ("labels", LABELS, PATH),
    };
    let request = client
        .query()
        .table_name(table)
        .index_name(index)
        .expression_attribute_names("#h", hash)
        .expression_attribute_values(":h", AttributeValue::S(query.partition));
    let request = match query.prefix.is_empty() {
        true => request.key_condition_expression("#h = :h"),
        false => request
            .key_condition_expression("#h = :h AND begins_with(#r, :r)")
            .expression_attribute_names("#r", range)
            .expression_attribute_values(":r", AttributeValue::S(query.prefix)),
    };
    let item = |item: &Item| {
        let text = |name| item.get(name)?.as_s().ok().cloned();
        Some(IndexItem {
            key: key_of(item).ok()?,
            label: text(LABEL),
            properties: properties_of(item)?,
            path: TreePath::parse(&text(PATH)?)?,
        })
    };
    (query_items(request).await?.iter())
        .map(|i| item(i).ok_or_else(|| StoreError::Other(format!("malformed index item: {i:?}"))))
        .collect()
}

/// Every edge item in the partition whose sort key starts with the prefix, with its
/// properties, across all pages, as fresh as `read` asks.
pub async fn query_edges(
    client: &Client,
    table: &str,
    prefix: Key,
    read: Read,
) -> Result<Vec<EdgeItem>, StoreError> {
    let items = query_items(prefix_query(client, table, prefix, read)).await?;
    items.iter().map(edge_item_of).collect()
}

fn edge_item_of(item: &Item) -> Result<EdgeItem, StoreError> {
    let properties = properties_of(item);
    let properties =
        properties.ok_or_else(|| StoreError::Other(format!("malformed edge item: {item:?}")))?;
    Ok(EdgeItem {
        key: key_of(item)?,
        properties,
    })
}

/// Every key in the partition whose sort key lies in the range, across all pages, as fresh as
/// `read` asks.
pub async fn query_range(
    client: &Client,
    table: &str,
    range: KeyRange,
    read: Read,
) -> Result<Vec<Key>, StoreError> {
    let condition = match (&range.from, &range.to) {
        (Some(_), Some(_)) => "#pk = :pk AND #sk BETWEEN :from AND :to",
        (Some(_), None) => "#pk = :pk AND #sk >= :from",
        (None, Some(_)) => "#pk = :pk AND #sk <= :to",
        (None, None) => "#pk = :pk",
    };
    let mut query = client
        .query()
        .table_name(table)
        .key_condition_expression(condition)
        .expression_attribute_names("#pk", PK)
        .consistent_read(read == Read::Strong)
        .expression_attribute_values(":pk", AttributeValue::S(range.pk));
    if range.from.is_some() || range.to.is_some() {
        query = query.expression_attribute_names("#sk", SK);
    }
    if let Some(from) = range.from {
        query = query.expression_attribute_values(":from", AttributeValue::S(from));
    }
    if let Some(to) = range.to {
        query = query.expression_attribute_values(":to", AttributeValue::S(to));
    }
    query_keys(query).await
}

type Item = HashMap<String, AttributeValue>;

/// Every item a query matches, following every page.
async fn query_items(query: QueryFluentBuilder) -> Result<Vec<Item>, StoreError> {
    query
        .into_paginator()
        .items()
        .send()
        .collect::<Result<Vec<_>, _>>()
        .await
        .map_err(other)
}

/// The keys of every item a query matches, following every page.
async fn query_keys(query: QueryFluentBuilder) -> Result<Vec<Key>, StoreError> {
    query_items(query).await?.iter().map(key_of).collect()
}

fn key_of(item: &Item) -> Result<Key, StoreError> {
    let s = |name| item.get(name).and_then(|v| v.as_s().ok()).cloned();
    match (s(PK), s(SK)) {
        (Some(pk), Some(sk)) => Ok(Key { pk, sk }),
        _ => Err(StoreError::Other(format!(
            "item without string pk and sk: {item:?}"
        ))),
    }
}

/// The properties of a vertex or edge item: every attribute that is neither reserved nor holds
/// `#`; `None` if one is not a supported value.
fn properties_of(item: &Item) -> Option<BTreeMap<String, Value>> {
    (item.iter())
        .filter(|(name, _)| !RESERVED.contains(&name.as_str()) && !name.contains(SEP))
        .map(|(k, v)| Some((k.clone(), from_attr(v)?)))
        .collect()
}

/// Properties as item attributes, one each.
fn attributes(
    properties: BTreeMap<String, Value>,
) -> impl Iterator<Item = (String, AttributeValue)> {
    properties.into_iter().map(|(k, v)| (k, to_attr(v)))
}

fn to_attr(value: Value) -> AttributeValue {
    match value {
        Value::Str(s) => AttributeValue::S(s),
        Value::Int(i) => AttributeValue::N(i.to_string()),
        // A number would read back as an integer (DynamoDB stores 1.0 as 1) and cannot hold
        // all of f64's range, so a float is its 8 bytes, big-endian.
        Value::Float(f) => AttributeValue::B(Blob::new(f.get().to_be_bytes())),
        Value::Bool(b) => AttributeValue::Bool(b),
        Value::List(items) => AttributeValue::L(items.into_iter().map(to_attr).collect()),
        Value::Map(entries) => AttributeValue::M(attributes(entries).collect()),
    }
}

fn from_attr(attr: &AttributeValue) -> Option<Value> {
    match attr {
        AttributeValue::S(s) => Some(Value::Str(s.clone())),
        AttributeValue::N(n) => n.parse().ok().map(Value::Int),
        AttributeValue::B(b) => {
            let bytes = b.as_ref().try_into().ok()?;
            Float::parse(f64::from_be_bytes(bytes))
                .ok()
                .map(Value::Float)
        }
        AttributeValue::Bool(b) => Some(Value::Bool(*b)),
        AttributeValue::L(items) => items
            .iter()
            .map(from_attr)
            .collect::<Option<_>>()
            .map(Value::List),
        AttributeValue::M(entries) => (entries.iter())
            .map(|(k, v)| Some((k.clone(), from_attr(v)?)))
            .collect::<Option<_>>()
            .map(Value::Map),
        _ => None,
    }
}

fn key_item(key: Key) -> HashMap<String, AttributeValue> {
    [
        (PK.to_owned(), AttributeValue::S(key.pk)),
        (SK.to_owned(), AttributeValue::S(key.sk)),
    ]
    .into()
}

/// Writes a vertex item and its index items; `AlreadyExists`, with nothing written, if the
/// vertex key exists. One transaction when there are index items, else a plain put.
pub async fn put_vertex(
    client: &Client,
    table: &str,
    write: VertexWrite,
) -> Result<(), StoreError> {
    let (key, record, index) = write.record(ulid().to_string());
    let mut item = key_item(key);
    item.insert(LABEL.into(), AttributeValue::S(record.label));
    item.extend(attributes(record.properties));
    let number = |n: u64| AttributeValue::N(n.to_string());
    item.insert(DEGREE.into(), number(record.degree));
    item.insert(REVISION.into(), number(record.revision));
    item.insert(BORN.into(), AttributeValue::S(record.born));
    let new = "attribute_not_exists(#pk)";

    if index.is_empty() {
        let put = client.put_item().table_name(table).set_item(Some(item));
        return put
            .condition_expression(new)
            .expression_attribute_names("#pk", PK)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| {
                let e = e.into_service_error();
                if e.is_conditional_check_failed_exception() {
                    StoreError::AlreadyExists
                } else {
                    alone(e)
                }
            });
    }

    let vertex = Put::builder()
        .table_name(table)
        .set_item(Some(item))
        .condition_expression(new)
        .expression_attribute_names("#pk", PK)
        .build()
        .map_err(other)?;
    let mut items = vec![TransactWriteItem::builder().put(vertex).build()];
    for key in index {
        items.push(put_key(table, key)?);
    }
    // Only the vertex put has a condition.
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(..) => StoreError::AlreadyExists,
        Refusal::Store(e) => e,
    })
}

fn put_key(table: &str, key: Key) -> Result<TransactWriteItem, StoreError> {
    let put = Put::builder()
        .table_name(table)
        .set_item(Some(key_item(key)))
        .build()
        .map_err(other)?;
    Ok(TransactWriteItem::builder().put(put).build())
}

fn delete_key(table: &str, key: Key) -> Result<TransactWriteItem, StoreError> {
    let delete = Delete::builder()
        .table_name(table)
        .set_key(Some(key_item(key)))
        .build()
        .map_err(other)?;
    Ok(TransactWriteItem::builder().delete(delete).build())
}

/// Applies a vertex update in one transaction (a plain update when no index or membership item
/// changes): each changed property set or removed and the
/// revision moved on, on the vertex item (its degree untouched) and each membership item, index items deleted and put. Nothing is written when it is refused:
/// `Missing` if the vertex is gone, `Conflict` if its revision or creation stamp differ from the
/// write's, `Other` if a membership item is gone.
// shortcut: all changes go in one update expression, capped at 4 KB, as in `update_edge`.
pub async fn update_vertex(
    client: &Client,
    table: &str,
    write: VertexUpdate,
) -> Result<(), StoreError> {
    let number = |n: u64| AttributeValue::N(n.to_string());
    let mut clauses = Clauses::of(write.changes);
    let copy = clauses.clone();
    clauses.set.push(format!("#{REVISION} = :next"));
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(write.key.clone())))
        .update_expression(clauses.expression())
        .condition_expression(format!("#{REVISION} = :revision AND #{BORN} = :born"))
        .set_expression_attribute_names(Some(clauses.names))
        .set_expression_attribute_values(Some(clauses.values))
        .expression_attribute_names(placeholder(REVISION), REVISION)
        .expression_attribute_names(placeholder(BORN), BORN)
        .expression_attribute_values(":born", AttributeValue::S(write.born))
        .expression_attribute_values(":next", number(write.revision + 1))
        .expression_attribute_values(":revision", number(write.revision))
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .build()
        .map_err(other)?;
    let mut items = Vec::new();
    for key in &write.membership {
        items.push(membership_update(table, key, &copy)?);
    }
    for key in write.delete {
        items.push(delete_key(table, key)?);
    }
    for key in write.put {
        items.push(put_key(table, key)?);
    }
    let sent = if items.is_empty() {
        update_alone(client, update).await
    } else {
        items.insert(0, TransactWriteItem::builder().update(update).build());
        transact(client, items).await
    };
    // The vertex update comes first, its membership items next; the item it found tells why
    // the vertex update failed.
    sent.map_err(|r| match r {
        Refusal::Condition(0, None) => StoreError::Missing(write.key),
        Refusal::Condition(0, Some(_)) => StoreError::Conflict,
        Refusal::Condition(i, _) => {
            // Not Conflict: the vertex is as read, so a retry would fail alike.
            let missing = &write.membership[i - 1];
            StoreError::Other(format!("membership item {missing:?} is missing"))
        }
        Refusal::Store(e) => e,
    })
}

/// The changes of a vertex update on one of its membership items, which must still exist.
fn membership_update(
    table: &str,
    key: &Key,
    changes: &Clauses,
) -> Result<TransactWriteItem, StoreError> {
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(key.clone())))
        .update_expression(changes.expression())
        .condition_expression("attribute_exists(#pk)")
        .set_expression_attribute_names(Some(changes.names.clone()))
        .expression_attribute_names("#pk", PK)
        // DynamoDB rejects an empty values map, as a removal-only update has.
        .set_expression_attribute_values(
            (!changes.values.is_empty()).then(|| changes.values.clone()),
        )
        .build()
        .map_err(other)?;
    Ok(TransactWriteItem::builder().update(update).build())
}

/// Deletes a vertex item and its index items in one transaction (a plain delete when it has
/// none). Nothing is written when it is
/// refused: `Missing` if the vertex is gone, `Conflict` if its revision or creation stamp differ
/// from the write's, else `HasEdges` if it counts edge items.
pub async fn delete_vertex(
    client: &Client,
    table: &str,
    write: VertexDelete,
) -> Result<(), StoreError> {
    let revision = AttributeValue::N(write.revision.to_string());
    let born = AttributeValue::S(write.born);
    let delete = Delete::builder()
        .table_name(table)
        .set_key(Some(key_item(write.key.clone())))
        .condition_expression(format!(
            "#{REVISION} = :revision AND #{BORN} = :born AND #{DEGREE} = :zero"
        ))
        .expression_attribute_names(placeholder(REVISION), REVISION)
        .expression_attribute_names(placeholder(BORN), BORN)
        .expression_attribute_names(placeholder(DEGREE), DEGREE)
        .expression_attribute_values(":revision", revision.clone())
        .expression_attribute_values(":born", born.clone())
        .expression_attribute_values(":zero", AttributeValue::N("0".into()))
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .build()
        .map_err(other)?;
    let mut items = Vec::new();
    for key in write.index {
        items.push(delete_key(table, key)?);
    }
    let sent = if items.is_empty() {
        delete_alone(client, delete).await
    } else {
        items.insert(0, TransactWriteItem::builder().delete(delete).build());
        transact(client, items).await
    };
    // Only the vertex delete has a condition; the item it found tells which part failed.
    sent.map_err(|r| match r {
        Refusal::Condition(_, None) => StoreError::Missing(write.key),
        Refusal::Condition(_, Some(old))
            if old.get(REVISION) != Some(&revision) || old.get(BORN) != Some(&born) =>
        {
            StoreError::Conflict
        }
        Refusal::Condition(..) => StoreError::HasEdges,
        Refusal::Store(e) => e,
    })
}

/// The vertex item at `key`, if there is one.
pub async fn get_vertex(
    client: &Client,
    table: &str,
    key: Key,
    read: Read,
) -> Result<Option<Record>, StoreError> {
    let out = client
        .get_item()
        .table_name(table)
        .set_key(Some(key_item(key)))
        .consistent_read(read == Read::Strong)
        .send()
        .await
        .map_err(other)?;
    out.item().map(record_of).transpose()
}

/// The attributes of a stored vertex item.
fn record_of(item: &Item) -> Result<Record, StoreError> {
    let record = || {
        let label = item.get(LABEL)?.as_s().ok()?.clone();
        let properties = properties_of(item)?;
        let number = |name| item.get(name)?.as_n().ok()?.parse().ok();
        let (degree, revision) = (number(DEGREE)?, number(REVISION)?);
        let born = item.get(BORN)?.as_s().ok()?.clone();
        let mut trees: BTreeMap<String, Place> = BTreeMap::new();
        for (name, value) in item {
            if let Some(tree) = name.strip_prefix(UP) {
                let up = ancestors_from_list(value.as_s().ok()?)?;
                trees.entry(tree.to_owned()).or_default().ancestors = up;
            } else if let Some(tree) = name.strip_prefix(KIDS) {
                trees.entry(tree.to_owned()).or_default().children = number(name)?;
            } else if let Some(tree) = name.strip_prefix(PTH) {
                let path = TreePath::parse(value.as_s().ok()?)?;
                trees.entry(tree.to_owned()).or_default().path = Some(path);
            }
        }
        Some(Record {
            label,
            properties,
            degree,
            revision,
            born,
            trees,
        })
    };
    record().ok_or_else(|| StoreError::Other(format!("malformed vertex item: {item:?}")))
}

/// Requests of one batch read before keys still unprocessed are an error.
const BATCH_ATTEMPTS: u32 = 5;
/// The wait before the first retry of unprocessed keys; it doubles with each retry.
const BATCH_BACKOFF: Duration = Duration::from_millis(50);

/// The vertex items at `keys` that exist, each with its key: one BatchGetItem (at most 100
/// distinct keys), as fresh as `read` asks, with keys DynamoDB leaves unprocessed requested again.
pub async fn get_vertices(
    client: &Client,
    table: &str,
    keys: Vec<Key>,
    read: Read,
) -> Result<Vec<(Key, Record)>, StoreError> {
    let items = batch_get(client, table, keys, read).await?;
    items
        .iter()
        .map(|item| Ok((key_of(item)?, record_of(item)?)))
        .collect()
}

/// The edge items at `keys` that exist, with their properties: one BatchGetItem (at most 100
/// distinct keys), as fresh as `read` asks, with unprocessed keys requested again.
pub async fn get_edges(
    client: &Client,
    table: &str,
    keys: Vec<Key>,
    read: Read,
) -> Result<Vec<EdgeItem>, StoreError> {
    let items = batch_get(client, table, keys, read).await?;
    items.iter().map(edge_item_of).collect()
}

/// The items at `keys` that exist, read as `until_processed` describes.
async fn batch_get(
    client: &Client,
    table: &str,
    keys: Vec<Key>,
    read: Read,
) -> Result<Vec<Item>, StoreError> {
    let sleep = (client.config().sleep_impl())
        .ok_or_else(|| StoreError::Other("the client has no sleep implementation".into()))?;
    let request = |keys: Vec<Item>| async move {
        let wanted = KeysAndAttributes::builder()
            .set_keys(Some(keys))
            .consistent_read(read == Read::Strong)
            .build()
            .map_err(other)?;
        let request = client.batch_get_item().request_items(table, wanted);
        let out = request.send().await.map_err(other)?;
        let found = out.responses.and_then(|mut r| r.remove(table));
        let unprocessed = out.unprocessed_keys.and_then(|mut u| u.remove(table));
        Ok((
            found.unwrap_or_default(),
            unprocessed.map(|u| u.keys).unwrap_or_default(),
        ))
    };
    let keys = keys.into_iter().map(key_item).collect();
    until_processed(keys, request, |wait| sleep.sleep(wait)).await
}

/// The items `request` finds for `keys`, requesting the keys it leaves unprocessed again
/// after a doubling wait, at most `BATCH_ATTEMPTS` times in all; keys still left are
/// `Throttled`, as only capacity leaves them that long (the 16 MB limit makes progress).
async fn until_processed<R, RF, S, SF>(
    mut keys: Vec<Item>,
    request: R,
    sleep: S,
) -> Result<Vec<Item>, StoreError>
where
    R: Fn(Vec<Item>) -> RF,
    RF: Future<Output = Result<(Vec<Item>, Vec<Item>), StoreError>>,
    S: Fn(Duration) -> SF,
    SF: Future<Output = ()>,
{
    let mut found = Vec::new();
    let mut wait = BATCH_BACKOFF;
    for attempt in 1..=BATCH_ATTEMPTS {
        let (items, unprocessed) = request(keys).await?;
        found.extend(items);
        if unprocessed.is_empty() {
            return Ok(found);
        }
        keys = unprocessed;
        if attempt < BATCH_ATTEMPTS {
            sleep(wait).await;
            wait *= 2;
        }
    }
    Err(StoreError::Throttled)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::RefCell;

    /// Given 100 property changes, the most a split vertex write makes at once, then their
    /// update expression with the revision bump stays far below DynamoDB's 4 KB cap.
    #[test]
    fn a_split_write_of_100_changes_fits_one_update_expression() {
        let changes = (0..100)
            .map(|i| (format!("key{i}"), Some(Value::Int(1))))
            .collect();
        let mut clauses = Clauses::of(changes);
        clauses.set.push(format!("#{REVISION} = :next"));
        assert!(
            clauses.expression().len() < 2048,
            "{}",
            clauses.expression().len()
        );
    }

    /// Given two ULIDs made one after the other
    /// Then they differ, and each starts with the time in milliseconds at which it was made.
    #[test]
    fn each_ulid_differs_and_starts_with_the_time() {
        let millis = || {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_millis() as u64
        };
        let (before, a, b, after) = (millis(), ulid(), ulid(), millis());
        assert_ne!(a, b);
        for u in [a, b] {
            let time = &u.to_string()[..10];
            let at = |m| Ulid::new(m, 0).to_string()[..10].to_owned();
            assert!(
                at(before).as_str() <= time && time <= at(after).as_str(),
                "{u}"
            );
        }
    }

    /// Given every attribute name the adapter writes, then each is reserved or holds `#`, so
    /// no property key can be one.
    #[test]
    fn every_grady_attribute_is_reserved_or_holds_the_separator() {
        let names = [
            PK, SK, LABEL, DEGREE, REVISION, BORN, PATH, SUBTREE, LABELS, CHILDREN,
        ];
        for name in names.into_iter().chain([SIBLING]) {
            assert!(RESERVED.contains(&name), "{name}");
        }
        assert!([UP, KIDS, PTH, NEXT].iter().all(|name| name.contains(SEP)));
    }

    /// Given an item with reserved attributes, per-tree ones holding `#` and two others, then
    /// only the two others are its properties.
    #[test]
    fn a_property_is_an_attribute_neither_reserved_nor_holding_the_separator() {
        let s = |text: &str| AttributeValue::S(text.into());
        let mut item = item("V#a");
        for name in RESERVED
            .into_iter()
            .chain(["up#org", "chldn#org", "nxt#org", "#nxt"])
        {
            item.insert(name.into(), s("x"));
        }
        item.extend([("name".into(), s("hall")), ("PK".into(), s("k"))]);
        let expected = [("PK", "k"), ("name", "hall")];
        let expected = expected.map(|(k, v)| (k.to_owned(), Value::Str(v.into())));
        assert_eq!(properties_of(&item), Some(expected.into()));
    }

    /// Given a list holding a map, a float and an empty list, and a map holding a list, then
    /// they are stored as DynamoDB lists and maps and read back equal.
    #[test]
    fn lists_and_maps_are_stored_as_lists_and_maps_and_read_back() {
        let float = Value::Float(Float::parse(0.5).unwrap());
        let point = Value::Map([("x".to_owned(), float.clone())].into());
        let nested = Value::List(vec![point.clone(), Value::List(vec![]), Value::Bool(true)]);
        let outer = Value::Map(
            [
                ("in".to_owned(), nested.clone()),
                ("e".to_owned(), Value::Map([].into())),
            ]
            .into(),
        );
        let stored = to_attr(nested.clone());
        let AttributeValue::L(items) = &stored else {
            panic!("not a list: {stored:?}");
        };
        assert!(matches!(&items[0], AttributeValue::M(m) if m.len() == 1));
        assert_eq!(from_attr(&stored), Some(nested));
        assert_eq!(from_attr(&to_attr(outer.clone())), Some(outer));
        let bad = AttributeValue::L(vec![AttributeValue::Ns(vec!["1".into()])]);
        assert_eq!(from_attr(&bad), None);
    }

    /// Given 1 as an integer and as a float, and the extremes of both, then an integer is
    /// stored as a number and a float as its 8 bytes, and each reads back as the same value;
    /// a number with a fraction and bytes that are not a finite float do not read.
    #[test]
    fn integers_and_floats_are_stored_apart_and_read_back_exactly() {
        let float = |f: f64| Value::Float(Float::parse(f).unwrap());
        assert_eq!(to_attr(Value::Int(1)), AttributeValue::N("1".into()));
        let one = Blob::new([0x3f, 0xf0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(to_attr(float(1.0)), AttributeValue::B(one));
        let subnormal = f64::from_bits(1);
        for value in [
            Value::Int(1),
            Value::Int(i64::MIN),
            Value::Int(i64::MAX),
            float(1.0),
            float(-0.0),
            float(f64::MAX),
            float(f64::MIN),
            float(subnormal),
            float(-subnormal),
        ] {
            assert_eq!(from_attr(&to_attr(value.clone())), Some(value));
        }
        assert_eq!(from_attr(&AttributeValue::N("1.5".into())), None);
        let nan = Blob::new(f64::NAN.to_be_bytes());
        assert_eq!(from_attr(&AttributeValue::B(nan)), None);
        assert_eq!(from_attr(&AttributeValue::B(Blob::new([0; 4]))), None);
    }

    fn item(pk: &str) -> Item {
        key_item(Key {
            pk: pk.into(),
            sk: "V".into(),
        })
    }

    /// Given a first batch read that finds a and leaves b unprocessed, then b is requested
    /// again after one wait of 50 ms, and both are returned.
    #[tokio::test]
    async fn unprocessed_keys_are_requested_again() {
        let requests = RefCell::new(Vec::new());
        let waits = RefCell::new(Vec::new());
        let request = |keys: Vec<Item>| {
            requests.borrow_mut().push(keys.clone());
            let (found, unprocessed) = (keys[..1].to_vec(), keys[1..].to_vec());
            async move { Ok((found, unprocessed)) }
        };
        let sleep = |wait| {
            waits.borrow_mut().push(wait);
            async {}
        };
        let found = until_processed(vec![item("a"), item("b")], request, sleep).await;
        assert_eq!(found, Ok(vec![item("a"), item("b")]));
        assert_eq!(
            requests.into_inner(),
            vec![vec![item("a"), item("b")], vec![item("b")]]
        );
        assert_eq!(waits.into_inner(), vec![Duration::from_millis(50)]);
    }

    /// Given batch reads that never process a key, then after 5 requests and waits of
    /// 50, 100, 200 and 400 ms the read is refused as throttled, which a caller retries.
    #[tokio::test]
    async fn keys_still_unprocessed_after_the_last_attempt_are_throttled() {
        let requests = RefCell::new(0);
        let waits = RefCell::new(Vec::new());
        let request = |keys: Vec<Item>| {
            *requests.borrow_mut() += 1;
            async move { Ok((Vec::new(), keys)) }
        };
        let sleep = |wait| {
            waits.borrow_mut().push(wait);
            async {}
        };
        let found = until_processed(vec![item("a")], request, sleep).await;
        assert_eq!(found, Err(StoreError::Throttled));
        assert_eq!(requests.into_inner(), 5);
        let ms = [50, 100, 200, 400].map(Duration::from_millis);
        assert_eq!(waits.into_inner(), ms.to_vec());
    }

    fn reasons(codes: &[&str]) -> Vec<CancellationReason> {
        codes
            .iter()
            .map(|c| CancellationReason::builder().code(*c).build())
            .collect()
    }

    /// Given a cancellation, then a failed condition wins over a conflict, and a conflict
    /// alone is the retryable `Conflict`.
    #[test]
    fn a_cancellation_is_read_as_a_failed_condition_or_a_conflict() {
        let throttled = reasons(&["None", "ThrottlingError"]);
        assert_eq!(
            refusal(&throttled),
            Some(Refusal::Store(StoreError::Throttled))
        );
        let io = |text: &str| std::io::Error::other(text.to_owned());
        assert_eq!(
            other(io(
                "ThrottlingException: Throughput exceeds the current capacity"
            )),
            StoreError::Throttled
        );
        assert!(matches!(
            other(io("ValidationException: no")),
            StoreError::Other(_)
        ));
        let conflict = reasons(&["None", "TransactionConflict"]);
        assert_eq!(
            refusal(&conflict),
            Some(Refusal::Store(StoreError::Conflict))
        );
        let both = reasons(&["TransactionConflict", "ConditionalCheckFailed"]);
        assert_eq!(refusal(&both), Some(Refusal::Condition(1, None)));
        assert_eq!(refusal(&reasons(&["None", "ValidationError"])), None);
    }
}
