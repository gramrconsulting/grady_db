//! Helpers shared by the emulator test targets: a client that can reach only the local
//! emulator, and the table every test shares.

use std::time::Duration;

use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::client::Waiters;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, BillingMode, GlobalSecondaryIndex, KeySchemaElement, KeyType, Projection,
    ProjectionType, ScalarAttributeType,
};
use aws_smithy_http_client::tls::rustls_provider::CryptoMode;
use aws_smithy_http_client::tls::{Provider, TlsContext, TrustStore};

/// The table every test shares: the tests keep apart by namespace, not by table.
/// test-aws.sh deletes it afterwards.
pub const TABLE: &str = "grady-db-test";

/// A client for the local emulator; it refuses any other endpoint.
pub async fn emulator_client() -> Client {
    let endpoint = std::env::var("AWS_ENDPOINT_URL")
        .expect("AWS_ENDPOINT_URL is not set: run these tests with emulator/test.sh");
    assert!(
        endpoint.starts_with("https://127.0.0.1:"),
        "refusing to run against {endpoint}: only a local emulator is allowed"
    );
    // The Rust SDK does not read AWS_CA_BUNDLE; trust only the emulator's certificate.
    let ca = std::fs::read(std::env::var("AWS_CA_BUNDLE").expect("AWS_CA_BUNDLE is not set"))
        .expect("the emulator's ca.pem is not readable");
    let tls_context = TlsContext::builder()
        .with_trust_store(TrustStore::empty().with_pem_certificate(ca))
        .build()
        .unwrap();
    let http_client = aws_smithy_http_client::Builder::new()
        .tls_provider(Provider::Rustls(CryptoMode::AwsLc))
        .tls_context(tls_context)
        .build_https();
    let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
        .endpoint_url(endpoint)
        .http_client(http_client)
        .load()
        .await;
    Client::new(&config)
}

/// The table the library expects: string `#pk` and `#sk`, on-demand. Tests start in parallel, so
/// a table that already exists or is being created counts as created.
pub async fn ensure_table(client: &Client) {
    let mut request = client
        .create_table()
        .table_name(TABLE)
        .billing_mode(BillingMode::PayPerRequest);
    for (name, key_type) in [("#pk", KeyType::Hash), ("#sk", KeyType::Range)] {
        request = request
            .attribute_definitions(
                AttributeDefinition::builder()
                    .attribute_name(name)
                    .attribute_type(ScalarAttributeType::S)
                    .build()
                    .unwrap(),
            )
            .key_schema(
                KeySchemaElement::builder()
                    .attribute_name(name)
                    .key_type(key_type)
                    .build()
                    .unwrap(),
            );
    }
    // The three indexes of a path-indexed tree (docs/storage-layout.md).
    for (index, hash, range) in [
        ("subtree", "#sub", "#path"),
        ("labels", "#lab", "#path"),
        ("children", "#kid", "#sib"),
    ] {
        let key = |name: &str, key_type| {
            KeySchemaElement::builder()
                .attribute_name(name)
                .key_type(key_type)
                .build()
                .unwrap()
        };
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
    for name in ["#sub", "#lab", "#kid", "#sib", "#path"] {
        request = request.attribute_definitions(
            AttributeDefinition::builder()
                .attribute_name(name)
                .attribute_type(ScalarAttributeType::S)
                .build()
                .unwrap(),
        );
    }
    if let Err(e) = request.send().await {
        let in_use = e
            .as_service_error()
            .is_some_and(|e| e.is_resource_in_use_exception());
        assert!(in_use, "creating {TABLE} failed: {e:?}");
    }
    client
        .wait_until_table_exists()
        .table_name(TABLE)
        .wait(Duration::from_secs(60))
        .await
        .unwrap();
}
