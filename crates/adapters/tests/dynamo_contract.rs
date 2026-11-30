//! The `DynamoDB` store held to the shared store contract, on `DynamoDB` Local. These tests run
//! only when `DYNAMO_ENDPOINT` is set (for example `http://localhost:8000`); otherwise each test
//! says so and passes.
mod common;

use aws_sdk_dynamodb::Client;
use pulicat_adapters::{
    DynamoEndpoint, DynamoStore, StaticCredentials, connect, create_table, execute,
};
use pulicat_contract::{Stores, check_store_contract};
use pulicat_core::{
    ListLimit, PutIfAbsentOutcome, PutIfVersionOutcome, StoreKey, StoreRequest, StoreResponse,
    StoreValue, TableName, VirtualTableId,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

async fn client(url: &str, timeout: Duration) -> Client {
    connect(&DynamoEndpoint {
        endpoint_url: Some(url.to_owned()),
        region: "us-east-1".to_owned(),
        request_timeout: timeout,
        static_credentials: Some(StaticCredentials {
            access_key: "test".to_owned(),
            secret_key: "test".to_owned(),
        }),
    })
    .await
}

fn table_name() -> TableName {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    let name = format!("t{nanos}-{}", NEXT.fetch_add(1, Ordering::Relaxed));
    TableName::try_from(name).unwrap()
}

fn vt(name: &str) -> VirtualTableId {
    VirtualTableId::try_from(name.to_owned()).unwrap()
}
fn key(text: &str) -> StoreKey {
    StoreKey::try_from(text.as_bytes().to_vec()).unwrap()
}
fn slot(loglet: u64, pos: u64) -> StoreKey {
    key(&format!("{loglet:020}/{pos:020}"))
}
fn value(bytes: &[u8]) -> StoreValue {
    StoreValue::try_from(bytes.to_vec()).unwrap()
}
fn limit(n: u32) -> ListLimit {
    ListLimit::new(n.try_into().unwrap())
}

/// The endpoint, or `None` (after saying so) when the test should be skipped.
fn endpoint(test: &str) -> Option<String> {
    let url = std::env::var("DYNAMO_ENDPOINT").ok();
    if url.is_none() {
        println!("skipped {test}: DYNAMO_ENDPOINT is not set");
    }
    url
}

/// Starts a test: a fresh table and a store on it, or `None` without an endpoint.
async fn setup(test: &str) -> Option<DynamoStore> {
    let url = endpoint(test)?;
    let client = client(&url, Duration::from_secs(30)).await;
    let table = table_name();
    create_table(&client, &table).await.unwrap();
    Some(DynamoStore::new(client, table, vt("main")))
}

#[tokio::test(flavor = "multi_thread")]
async fn dynamo_store_meets_the_store_contract() {
    let test = "dynamo_store_meets_the_store_contract";
    let Some(url) = endpoint(test) else {
        return;
    };
    let patient = client(&url, Duration::from_secs(30)).await;
    let table = table_name();
    create_table(&patient, &table).await.unwrap();
    // The impatient stores talk to a server that never answers.
    let silent = common::black_hole().await;
    let impatient = client(&format!("http://{silent}"), Duration::from_millis(200)).await;
    let (open_client, open_table) = (patient.clone(), table.clone());
    let stores = Stores {
        open: Box::new(move |vt| {
            DynamoStore::new(open_client.clone(), open_table.clone(), vt.clone())
        }),
        impatient: Box::new(move |vt| {
            DynamoStore::new(impatient.clone(), table.clone(), vt.clone())
        }),
        missing: DynamoStore::new(patient, table_name(), vt("main")),
    };
    let started = std::time::Instant::now();
    let result = check_store_contract(&stores).await;
    println!("contract run took {:?}", started.elapsed());
    match result {
        Ok(observed) => {
            println!("contract met; observed {observed:?}");
            assert!(observed.short_pages > 0, "no short page was ever returned");
        }
        Err(violations) => {
            for v in &violations {
                println!("violation: {v}");
            }
            panic!("{} contract violation(s)", violations.len());
        }
    }
}

#[tokio::test]
async fn execute_runs_each_request_kind() {
    let Some(store) = setup("execute").await else {
        return;
    };
    let k = slot(1, 1);
    let put = StoreRequest::PutIfAbsent {
        key: k.clone(),
        value: value(b"a"),
    };
    let StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(v))) = execute(&store, put).await
    else {
        panic!("put");
    };
    let swap = StoreRequest::PutIfVersion {
        key: k.clone(),
        value: value(b"b"),
        expected: v,
    };
    assert!(matches!(
        execute(&store, swap).await,
        StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
    ));
    let StoreResponse::Get(Ok(Some(got))) =
        execute(&store, StoreRequest::Get { key: k.clone() }).await
    else {
        panic!("get");
    };
    assert_eq!(got.value().as_bytes(), b"b");
    let list = StoreRequest::ListFrom {
        from: k,
        limit: limit(3),
    };
    let StoreResponse::ListFrom(Ok(page)) = execute(&store, list).await else {
        panic!("list")
    };
    assert_eq!(page.items().len(), 1);
}
