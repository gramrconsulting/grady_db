//! DynamoDB adapter: the only module that names the AWS SDK. Wrap these in closures for `logic`.

use std::collections::HashMap;

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{AttributeValue, ConditionCheck, Put, TransactWriteItem};

use crate::domain::Value;
use crate::keys::{EdgeWrite, Key, KeyRange, Record, VertexWrite};
use crate::logic::StoreError;

fn other<E: std::error::Error>(e: E) -> StoreError {
    StoreError::Other(DisplayErrorContext(e).to_string())
}

/// Applies an edge write in one transaction. Nothing is written when it is refused:
/// `Missing` if a `must_exist` key is absent, else `AlreadyExists` if a `put` key exists.
pub async fn put_edge(client: &Client, table: &str, write: EdgeWrite) -> Result<(), StoreError> {
    let key_of = |key: &Key| {
        [
            ("pk".to_owned(), AttributeValue::S(key.pk.clone())),
            ("sk".to_owned(), AttributeValue::S(key.sk.clone())),
        ]
    };
    let mut request = client.transact_write_items();
    for key in &write.put {
        let put = Put::builder()
            .table_name(table)
            .set_item(Some(key_of(key).into()))
            .condition_expression("attribute_not_exists(pk)")
            .build()
            .map_err(other)?;
        request = request.transact_items(TransactWriteItem::builder().put(put).build());
    }
    for key in &write.must_exist {
        let check = ConditionCheck::builder()
            .table_name(table)
            .set_key(Some(key_of(key).into()))
            .condition_expression("attribute_exists(pk)")
            .build()
            .map_err(other)?;
        request =
            request.transact_items(TransactWriteItem::builder().condition_check(check).build());
    }
    request.send().await.map(|_| ()).map_err(|e| {
        let e = e.into_service_error();
        let TransactWriteItemsError::TransactionCanceledException(cancelled) = &e else {
            return other(e);
        };
        // One reason per operation, in request order: the puts, then the checks.
        let failed: Vec<bool> = cancelled
            .cancellation_reasons()
            .iter()
            .map(|r| r.code() == Some("ConditionalCheckFailed"))
            .collect();
        let puts = write.put.len();
        let missing = (write.must_exist.iter().zip(failed.iter().skip(puts))).find(|(_, f)| **f);
        if let Some((key, _)) = missing {
            StoreError::Missing(key.clone())
        } else if failed.iter().take(puts).any(|f| *f) {
            StoreError::AlreadyExists
        } else {
            other(e)
        }
    })
}

/// Every key in the partition whose sort key starts with the prefix, across all pages.
pub async fn query_prefix(
    client: &Client,
    table: &str,
    prefix: Key,
) -> Result<Vec<Key>, StoreError> {
    let query = client
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
        .expression_attribute_values(":pk", AttributeValue::S(prefix.pk))
        .expression_attribute_values(":sk", AttributeValue::S(prefix.sk));
    query_keys(query).await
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

/// The keys of every item a query matches, following every page.
async fn query_keys(query: QueryFluentBuilder) -> Result<Vec<Key>, StoreError> {
    let items = query
        .into_paginator()
        .items()
        .send()
        .collect::<Result<Vec<_>, _>>()
        .await
        .map_err(other)?;
    items
        .into_iter()
        .map(|item| {
            let s = |name| item.get(name).and_then(|v| v.as_s().ok()).cloned();
            match (s("pk"), s("sk")) {
                (Some(pk), Some(sk)) => Ok(Key { pk, sk }),
                _ => Err(StoreError::Other(format!(
                    "item without string pk and sk: {item:?}"
                ))),
            }
        })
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
    let props = write
        .record
        .properties
        .into_iter()
        .map(|(k, v)| (k, to_attr(v)))
        .collect();
    let mut item = key_item(write.key);
    item.insert("label".into(), AttributeValue::S(write.record.label));
    item.insert("props".into(), AttributeValue::M(props));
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
    let mut request = client
        .transact_write_items()
        .transact_items(TransactWriteItem::builder().put(vertex).build());
    for key in write.index {
        let put = Put::builder()
            .table_name(table)
            .set_item(Some(key_item(key)))
            .build()
            .map_err(other)?;
        request = request.transact_items(TransactWriteItem::builder().put(put).build());
    }
    request.send().await.map(|_| ()).map_err(|e| {
        let e = e.into_service_error();
        // Only the vertex put has a condition, and it is the first operation.
        let exists = matches!(&e, TransactWriteItemsError::TransactionCanceledException(c)
            if c.cancellation_reasons().first().and_then(|r| r.code()) == Some("ConditionalCheckFailed"));
        if exists {
            StoreError::AlreadyExists
        } else {
            other(e)
        }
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
        let properties = item
            .get("props")?
            .as_m()
            .ok()?
            .iter()
            .map(|(k, v)| Some((k.clone(), from_attr(v)?)))
            .collect::<Option<_>>()?;
        Some(Record { label, properties })
    };
    record()
        .map(Some)
        .ok_or_else(|| StoreError::Other(format!("malformed vertex item: {item:?}")))
}
