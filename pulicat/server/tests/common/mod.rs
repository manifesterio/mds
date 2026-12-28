//! Helpers shared by the test binaries.
#![allow(dead_code)]
pub mod mem;

use pulicat_adapters::{DynamoClient, S3Endpoint, S3Store, connect_s3};
use pulicat_core::{BucketName, CasStore, KeyPrefix, TableName, VirtualTableId, chain_key};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Once, OnceLock};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing_subscriber::EnvFilter;

static NEXT: AtomicU64 = AtomicU64::new(0);
static LOGGING: Once = Once::new();

/// Sends `tracing` events to the test output, filtered by `RUST_LOG` (default `warn`).
pub fn init_logging() {
    LOGGING.call_once(|| {
        let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("warn"));
        let _ = tracing_subscriber::fmt()
            .with_test_writer()
            .with_env_filter(filter)
            .try_init();
    });
}

/// A table name no other test, process or earlier run will produce: the test's tag, the role of
/// the table, the process id, a per-process counter and the clock. Short enough for both backends
/// (the longest backend limit is 58 bytes for Postgres).
pub fn unique_table(tag: &str, role: &str) -> TableName {
    static STAMP: OnceLock<u128> = OnceLock::new();
    let stamp = *STAMP.get_or_init(|| {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    });
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let name = format!("{tag}-{role}-{}-{n}-{stamp}", std::process::id());
    assert!(name.len() <= 58, "table name too long: {name}");
    TableName::try_from(name).unwrap()
}

/// The name of the `DynamoDB` table if `table` already exists. The setup helpers create a missing
/// table and silently reuse an existing one, so two tests that picked the same name would
/// otherwise share state without anyone noticing. Pass the answer to [`must_not_exist`].
// The service error type is not nameable here without depending on the AWS SDK directly.
#[allow(clippy::redundant_closure_for_method_calls)]
pub async fn existing_dynamo_table(client: &DynamoClient, table: &TableName) -> Option<String> {
    match client
        .describe_table()
        .table_name(table.as_str())
        .send()
        .await
    {
        Ok(_) => Some(table.as_str().to_owned()),
        Err(e)
            if e.as_service_error()
                .is_some_and(|e| e.is_resource_not_found_exception()) =>
        {
            None
        }
        Err(e) => panic!("could not check whether DynamoDB table {table:?} exists: {e:?}"),
    }
}

/// The name of the first `PostgreSQL` table of `table` (`<table>_log` or `<table>_meta`) that
/// already exists, if any. Pass the answer to [`must_not_exist`].
pub async fn existing_postgres_table(url: &str, table: &TableName) -> Option<String> {
    let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls)
        .await
        .unwrap_or_else(|e| panic!("could not connect to check for table {table:?}: {e}"));
    let driver = tokio::spawn(connection);
    let mut found = None;
    for suffix in ["log", "meta"] {
        let name = format!("{}_{suffix}", table.as_str());
        let row = client
            .query_one("select to_regclass($1)::text", &[&format!("\"{name}\"")])
            .await
            .unwrap_or_else(|e| panic!("could not check whether table {name:?} exists: {e}"));
        if row.get::<_, Option<String>>(0).is_some() {
            found = Some(name);
            break;
        }
    }
    drop(client);
    let _ = driver.await;
    found
}

/// The prefix, if the S3 store already holds a chain record under it for `virtual_table`: one GET
/// of the chain object. Pass the answer to [`must_not_exist`].
pub async fn existing_s3_prefix(
    endpoint: &S3Endpoint,
    bucket: &BucketName,
    prefix: &TableName,
    virtual_table: &str,
) -> Option<String> {
    let client = connect_s3(endpoint, bucket).unwrap();
    let store = S3Store::new(
        client,
        KeyPrefix::try_from(prefix.as_str().to_owned()).unwrap(),
        VirtualTableId::try_from(virtual_table.to_owned()).unwrap(),
    )
    .unwrap();
    match store.get(chain_key()).await.value {
        Ok(None) => None,
        Ok(Some(_)) => Some(prefix.as_str().to_owned()),
        Err(e) => panic!("could not check whether S3 prefix {prefix:?} is in use: {e:?}"),
    }
}

/// Panics, naming the table, when `existing` says a table is already there.
#[track_caller]
pub fn must_not_exist(existing: Option<String>, table: &TableName) {
    if let Some(name) = existing {
        panic!("table {name:?} (of {table:?}) already exists before the test created it");
    }
}
