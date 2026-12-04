//! DynamoDB adapter: the only module that names the AWS SDK. Wrap these in closures for `logic`.

use std::collections::{BTreeMap, HashMap};

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{
    AttributeValue, CancellationReason, Delete, Put, ReturnValuesOnConditionCheckFailure,
    TransactWriteItem, Update,
};

use crate::domain::Value;
use crate::keys::{
    EdgeDelete, EdgeItem, EdgeUpdate, EdgeWrite, Key, KeyRange, Record, VertexDelete, VertexUpdate,
    VertexWrite,
};
use crate::logic::StoreError;

fn other<E: std::error::Error>(e: E) -> StoreError {
    StoreError::Other(DisplayErrorContext(e).to_string())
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

/// The first failed condition, else a conflict with another transaction, which is retryable.
/// `reasons` has one entry per operation, in request order.
fn refusal(reasons: &[CancellationReason]) -> Option<Refusal> {
    let first = |code| reasons.iter().position(|r| r.code() == Some(code));
    if let Some(i) = first("ConditionalCheckFailed") {
        return Some(Refusal::Condition(i, reasons[i].item().cloned()));
    }
    first("TransactionConflict").map(|_| Refusal::Store(StoreError::Conflict))
}

/// Adds `n` to the degree of the vertex at `key`, which must exist.
fn add_degree(table: &str, key: &Key, n: i64) -> Result<TransactWriteItem, StoreError> {
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(key.clone())))
        .update_expression("ADD degree :n")
        .condition_expression("attribute_exists(pk)")
        .expression_attribute_values(":n", AttributeValue::N(n.to_string()))
        .build()
        .map_err(other)?;
    Ok(TransactWriteItem::builder().update(update).build())
}

/// Applies an edge write in one transaction. Nothing is written when it is refused:
/// `Missing` if a `degree` key is absent, else `AlreadyExists` if a `put` key exists.
pub async fn put_edge(client: &Client, table: &str, write: EdgeWrite) -> Result<(), StoreError> {
    // The degree updates go first, so a missing vertex is the first failure reported.
    let mut items = Vec::new();
    for (key, n) in &write.degree {
        items.push(add_degree(table, key, *n as i64)?);
    }
    for key in &write.put {
        let mut item = key_item(key.clone());
        item.insert("props".into(), props_attr(write.properties.clone()));
        let put = Put::builder()
            .table_name(table)
            .set_item(Some(item))
            .condition_expression("attribute_not_exists(pk)")
            .build()
            .map_err(other)?;
        items.push(TransactWriteItem::builder().put(put).build());
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(i, _) if i < write.degree.len() => {
            StoreError::Missing(write.degree[i].0.clone())
        }
        Refusal::Condition(..) => StoreError::AlreadyExists,
        Refusal::Store(e) => e,
    })
}

/// Applies an edge update in one transaction: each change is its own `SET` or `REMOVE` on
/// `props`, so other properties are left alone. Nothing is written when it is refused:
/// `Missing` naming the first absent key.
// shortcut: all changes go in one update expression, which DynamoDB caps at 4 KB; very large
// change sets fail as a storage error. Split them when that is needed.
pub async fn update_edge(
    client: &Client,
    table: &str,
    write: EdgeUpdate,
) -> Result<(), StoreError> {
    let (mut set, mut remove) = (Vec::new(), Vec::new());
    let (mut names, mut values) = (HashMap::new(), HashMap::new());
    // Placeholders, since a property key may be a reserved word or hold any character.
    for (i, (key, value)) in write.changes.into_iter().enumerate() {
        names.insert(format!("#p{i}"), key);
        match value {
            Some(value) => {
                values.insert(format!(":p{i}"), to_attr(value));
                set.push(format!("props.#p{i} = :p{i}"));
            }
            None => remove.push(format!("props.#p{i}")),
        }
    }
    let mut expression = Vec::new();
    if !set.is_empty() {
        expression.push(format!("SET {}", set.join(", ")));
    }
    if !remove.is_empty() {
        expression.push(format!("REMOVE {}", remove.join(", ")));
    }
    // No changes still checks that the edge exists.
    let expression = match expression.join(" ") {
        e if e.is_empty() => "SET props = props".to_owned(),
        e => e,
    };
    let mut items = Vec::new();
    for key in &write.keys {
        let update = Update::builder()
            .table_name(table)
            .set_key(Some(key_item(key.clone())))
            .update_expression(&expression)
            .condition_expression("attribute_exists(pk)")
            .set_expression_attribute_names((!names.is_empty()).then(|| names.clone()))
            .set_expression_attribute_values((!values.is_empty()).then(|| values.clone()))
            .build()
            .map_err(other)?;
        items.push(TransactWriteItem::builder().update(update).build());
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(i, _) => StoreError::Missing(write.keys[i].clone()),
        Refusal::Store(e) => e,
    })
}

/// Applies an edge delete in one transaction. Nothing is written when it is refused:
/// `Missing` naming the first absent `delete` key, else the first absent `degree` key.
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
            .condition_expression("attribute_exists(pk)")
            .build()
            .map_err(other)?;
        items.push(TransactWriteItem::builder().delete(delete).build());
    }
    for (key, n) in &write.degree {
        items.push(add_degree(table, key, -(*n as i64))?);
    }
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(i, _) => {
            let key = write
                .delete
                .get(i)
                .unwrap_or_else(|| &write.degree[i - 2].0);
            StoreError::Missing(key.clone())
        }
        Refusal::Store(e) => e,
    })
}

fn prefix_query(client: &Client, table: &str, prefix: Key) -> QueryFluentBuilder {
    client
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
        .expression_attribute_values(":pk", AttributeValue::S(prefix.pk))
        .expression_attribute_values(":sk", AttributeValue::S(prefix.sk))
}

/// Every key in the partition whose sort key starts with the prefix, across all pages.
pub async fn query_prefix(
    client: &Client,
    table: &str,
    prefix: Key,
) -> Result<Vec<Key>, StoreError> {
    query_keys(prefix_query(client, table, prefix)).await
}

/// Every edge item in the partition whose sort key starts with the prefix, with its
/// properties, across all pages.
pub async fn query_edges(
    client: &Client,
    table: &str,
    prefix: Key,
) -> Result<Vec<EdgeItem>, StoreError> {
    let items = query_items(prefix_query(client, table, prefix)).await?;
    items
        .iter()
        .map(|item| {
            let properties = item.get("props").and_then(props_of);
            let properties = properties
                .ok_or_else(|| StoreError::Other(format!("malformed edge item: {item:?}")))?;
            Ok(EdgeItem {
                key: key_of(item)?,
                properties,
            })
        })
        .collect()
}

/// Every key in the partition whose sort key lies in the range, across all pages.
pub async fn query_range(
    client: &Client,
    table: &str,
    range: KeyRange,
) -> Result<Vec<Key>, StoreError> {
    let condition = match (&range.from, &range.to) {
        (Some(_), Some(_)) => "pk = :pk AND sk BETWEEN :from AND :to",
        (Some(_), None) => "pk = :pk AND sk >= :from",
        (None, Some(_)) => "pk = :pk AND sk <= :to",
        (None, None) => "pk = :pk",
    };
    let mut query = client
        .query()
        .table_name(table)
        .key_condition_expression(condition)
        .expression_attribute_values(":pk", AttributeValue::S(range.pk));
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
    match (s("pk"), s("sk")) {
        (Some(pk), Some(sk)) => Ok(Key { pk, sk }),
        _ => Err(StoreError::Other(format!(
            "item without string pk and sk: {item:?}"
        ))),
    }
}

/// A stored `props` map; `None` if it is not a map of supported values.
fn props_of(attr: &AttributeValue) -> Option<BTreeMap<String, Value>> {
    (attr.as_m().ok()?.iter())
        .map(|(k, v)| Some((k.clone(), from_attr(v)?)))
        .collect()
}

fn to_attr(value: Value) -> AttributeValue {
    match value {
        Value::Str(s) => AttributeValue::S(s),
        Value::Int(i) => AttributeValue::N(i.to_string()),
        Value::Bool(b) => AttributeValue::Bool(b),
    }
}

fn from_attr(attr: &AttributeValue) -> Option<Value> {
    match attr {
        AttributeValue::S(s) => Some(Value::Str(s.clone())),
        AttributeValue::N(n) => n.parse().ok().map(Value::Int),
        AttributeValue::Bool(b) => Some(Value::Bool(*b)),
        _ => None,
    }
}

fn key_item(key: Key) -> HashMap<String, AttributeValue> {
    [
        ("pk".to_owned(), AttributeValue::S(key.pk)),
        ("sk".to_owned(), AttributeValue::S(key.sk)),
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
    let mut item = key_item(write.key);
    item.insert("label".into(), AttributeValue::S(write.record.label));
    item.insert("props".into(), props_attr(write.record.properties));
    let number = |n: u64| AttributeValue::N(n.to_string());
    item.insert("degree".into(), number(write.record.degree));
    item.insert("revision".into(), number(write.record.revision));
    let new = "attribute_not_exists(pk)";

    if write.index.is_empty() {
        let put = client.put_item().table_name(table).set_item(Some(item));
        return put
            .condition_expression(new)
            .send()
            .await
            .map(|_| ())
            .map_err(|e| {
                let e = e.into_service_error();
                if e.is_conditional_check_failed_exception() {
                    StoreError::AlreadyExists
                } else {
                    other(e)
                }
            });
    }

    let vertex = Put::builder()
        .table_name(table)
        .set_item(Some(item))
        .condition_expression(new)
        .build()
        .map_err(other)?;
    let mut items = vec![TransactWriteItem::builder().put(vertex).build()];
    for key in write.index {
        let put = Put::builder()
            .table_name(table)
            .set_item(Some(key_item(key)))
            .build()
            .map_err(other)?;
        items.push(TransactWriteItem::builder().put(put).build());
    }
    // Only the vertex put has a condition.
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(..) => StoreError::AlreadyExists,
        Refusal::Store(e) => e,
    })
}

fn props_attr(properties: BTreeMap<String, Value>) -> AttributeValue {
    AttributeValue::M(
        properties
            .into_iter()
            .map(|(k, v)| (k, to_attr(v)))
            .collect(),
    )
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

/// Applies a vertex update in one transaction: properties and revision on the vertex item
/// (its degree untouched), index items deleted and put. Nothing is written when it is refused:
/// `Missing` if the vertex is gone, `Conflict` if its revision moved on.
pub async fn update_vertex(
    client: &Client,
    table: &str,
    write: VertexUpdate,
) -> Result<(), StoreError> {
    let number = |n: u64| AttributeValue::N(n.to_string());
    let update = Update::builder()
        .table_name(table)
        .set_key(Some(key_item(write.key.clone())))
        .update_expression("SET props = :props, revision = :next")
        .condition_expression("revision = :revision")
        .expression_attribute_values(":props", props_attr(write.properties))
        .expression_attribute_values(":next", number(write.revision + 1))
        .expression_attribute_values(":revision", number(write.revision))
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .build()
        .map_err(other)?;
    let mut items = vec![TransactWriteItem::builder().update(update).build()];
    for key in write.delete {
        items.push(delete_key(table, key)?);
    }
    for key in write.put {
        items.push(put_key(table, key)?);
    }
    // Only the vertex update has a condition; the item it found tells why it failed.
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(_, None) => StoreError::Missing(write.key),
        Refusal::Condition(_, Some(_)) => StoreError::Conflict,
        Refusal::Store(e) => e,
    })
}

/// Deletes a vertex item and its index items in one transaction. Nothing is written when it is
/// refused: `Missing` if the vertex is gone, `Conflict` if its revision moved on, else
/// `HasEdges` if it counts edge items.
pub async fn delete_vertex(
    client: &Client,
    table: &str,
    write: VertexDelete,
) -> Result<(), StoreError> {
    let revision = AttributeValue::N(write.revision.to_string());
    let delete = Delete::builder()
        .table_name(table)
        .set_key(Some(key_item(write.key.clone())))
        .condition_expression("revision = :revision AND degree = :zero")
        .expression_attribute_values(":revision", revision.clone())
        .expression_attribute_values(":zero", AttributeValue::N("0".into()))
        .return_values_on_condition_check_failure(ReturnValuesOnConditionCheckFailure::AllOld)
        .build()
        .map_err(other)?;
    let mut items = vec![TransactWriteItem::builder().delete(delete).build()];
    for key in write.index {
        items.push(delete_key(table, key)?);
    }
    // Only the vertex delete has a condition; the item it found tells which part failed.
    transact(client, items).await.map_err(|r| match r {
        Refusal::Condition(_, None) => StoreError::Missing(write.key),
        Refusal::Condition(_, Some(old)) if old.get("revision") != Some(&revision) => {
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
) -> Result<Option<Record>, StoreError> {
    let out = client
        .get_item()
        .table_name(table)
        .key("pk", AttributeValue::S(key.pk))
        .key("sk", AttributeValue::S(key.sk))
        .send()
        .await
        .map_err(other)?;
    let Some(item) = out.item() else {
        return Ok(None);
    };
    let record = || {
        let label = item.get("label")?.as_s().ok()?.clone();
        let properties = props_of(item.get("props")?)?;
        let number = |name| item.get(name)?.as_n().ok()?.parse().ok();
        let (degree, revision) = (number("degree")?, number("revision")?);
        Some(Record {
            label,
            properties,
            degree,
            revision,
        })
    };
    record()
        .map(Some)
        .ok_or_else(|| StoreError::Other(format!("malformed vertex item: {item:?}")))
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let conflict = reasons(&["None", "TransactionConflict"]);
        assert_eq!(
            refusal(&conflict),
            Some(Refusal::Store(StoreError::Conflict))
        );
        let both = reasons(&["TransactionConflict", "ConditionalCheckFailed"]);
        assert_eq!(refusal(&both), Some(Refusal::Condition(1, None)));
        assert_eq!(refusal(&reasons(&["None", "ThrottlingError"])), None);
    }
}
