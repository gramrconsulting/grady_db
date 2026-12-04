//! DynamoDB adapter: the only module that names the AWS SDK. Wrap these in closures for `logic`.

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::error::DisplayErrorContext;
use aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError;
use aws_sdk_dynamodb::types::{AttributeValue, Put, TransactWriteItem};

use crate::keys::Key;
use crate::logic::StoreError;

fn other<E: std::error::Error>(e: E) -> StoreError {
    StoreError::Other(DisplayErrorContext(e).to_string())
}

/// Writes both keys in one transaction; `AlreadyExists`, with nothing written, if either exists.
pub async fn put_pair(client: &Client, table: &str, pair: [Key; 2]) -> Result<(), StoreError> {
    let mut request = client.transact_write_items();
    for key in pair {
        let put = Put::builder()
            .table_name(table)
            .item("pk", AttributeValue::S(key.pk))
            .item("sk", AttributeValue::S(key.sk))
            .condition_expression("attribute_not_exists(pk)")
            .build()
            .map_err(other)?;
        request = request.transact_items(TransactWriteItem::builder().put(put).build());
    }
    request.send().await.map(|_| ()).map_err(|e| {
        let e = e.into_service_error();
        let exists = matches!(&e, TransactWriteItemsError::TransactionCanceledException(c)
            if c.cancellation_reasons().iter().any(|r| r.code() == Some("ConditionalCheckFailed")));
        if exists {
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
    let items = client
        .query()
        .table_name(table)
        .key_condition_expression("pk = :pk AND begins_with(sk, :sk)")
        .expression_attribute_values(":pk", AttributeValue::S(prefix.pk))
        .expression_attribute_values(":sk", AttributeValue::S(prefix.sk))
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
