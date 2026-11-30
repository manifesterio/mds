//! Tests of the `DynamoDB` store against `DynamoDB` Local. They run only when `DYNAMO_ENDPOINT` is
//! set (for example `http://localhost:8000`); otherwise each test says so and passes.
#![allow(clippy::cast_possible_truncation)]
use aws_sdk_dynamodb::Client;
use aws_sdk_dynamodb::config::retry::RetryConfig;
use aws_sdk_dynamodb::config::timeout::TimeoutConfig;
use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
use pulicat_adapters::{DynamoStore, create_table, execute};
use pulicat_core::{
    CasStore, ListLimit, PutIfAbsentOutcome, PutIfVersionOutcome, ReadError, StoreKey,
    StoreRequest, StoreResponse, StoreValue, StoreVersion, TableName, VirtualTableId, WriteError,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

const SIZE: usize = 350 * 1024;

fn client(url: &str, timeout: Duration) -> Client {
    let config = aws_sdk_dynamodb::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .endpoint_url(url)
        .credentials_provider(Credentials::new("test", "test", None, None, "static"))
        .retry_config(RetryConfig::disabled())
        .timeout_config(TimeoutConfig::builder().operation_timeout(timeout).build())
        .build();
    Client::from_conf(config)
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

/// Starts a test: a fresh table and a store on it, or `None` (after saying so) without an endpoint.
async fn setup(test: &str) -> Option<(DynamoStore, String)> {
    let Ok(url) = std::env::var("DYNAMO_ENDPOINT") else {
        println!("skipped {test}: DYNAMO_ENDPOINT is not set");
        return None;
    };
    let client = client(&url, Duration::from_secs(30));
    let table = table_name();
    create_table(&client, &table).await.unwrap();
    Some((DynamoStore::new(client, table, vt("main")), url))
}

fn written(outcome: PutIfAbsentOutcome) -> StoreVersion {
    match outcome {
        PutIfAbsentOutcome::Written(v) => v,
        other @ PutIfAbsentOutcome::AlreadyExists => panic!("{other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn racing_put_if_absent_has_one_winner() {
    let Some((store, _)) = setup("racing_put_if_absent").await else {
        return;
    };
    let k = slot(1, 7);
    let tasks: Vec<_> = (0..16_u8)
        .map(|i| {
            let (store, k) = (store.clone(), k.clone());
            tokio::spawn(async move { (i, store.put_if_absent(k, value(&[i])).await.unwrap()) })
        })
        .collect();
    let mut winners = Vec::new();
    for task in tasks {
        match task.await.unwrap() {
            (i, PutIfAbsentOutcome::Written(v)) => winners.push((i, v)),
            (_, PutIfAbsentOutcome::AlreadyExists) => {}
        }
    }
    assert_eq!(winners.len(), 1, "{winners:?}");
    let got = store.get(k).await.unwrap().unwrap();
    assert_eq!(got.value().as_bytes(), [winners[0].0]);
    assert_eq!(got.version(), &winners[0].1);
}

#[tokio::test]
async fn put_if_version_checks_the_token() {
    let Some((store, _)) = setup("put_if_version").await else {
        return;
    };
    let k = slot(1, 1);
    let v1 = written(store.put_if_absent(k.clone(), value(b"one")).await.unwrap());
    let PutIfVersionOutcome::Written(v2) = store
        .put_if_version(k.clone(), value(b"two"), v1.clone())
        .await
        .unwrap()
    else {
        panic!("a correct version must write");
    };
    assert_ne!(v1, v2);
    let got = store.get(k.clone()).await.unwrap().unwrap();
    assert_eq!((got.value().as_bytes(), got.version()), (&b"two"[..], &v2));

    let stale = store
        .put_if_version(k.clone(), value(b"x"), v1)
        .await
        .unwrap();
    assert_eq!(stale, PutIfVersionOutcome::VersionMismatch);
    let junk = StoreVersion::try_from(b"not a version".to_vec()).unwrap();
    let malformed = store
        .put_if_version(k.clone(), value(b"x"), junk)
        .await
        .unwrap();
    assert_eq!(malformed, PutIfVersionOutcome::VersionMismatch);
    let missing = store
        .put_if_version(slot(1, 2), value(b"x"), v2.clone())
        .await
        .unwrap();
    assert_eq!(missing, PutIfVersionOutcome::VersionMismatch);
    assert_eq!(
        store.get(k).await.unwrap().unwrap().value().as_bytes(),
        b"two"
    );
    assert_eq!(store.get(slot(1, 2)).await.unwrap(), None);
}

#[tokio::test]
async fn list_from_is_ordered_bounded_and_one_partition() {
    let Some((store, _)) = setup("list_from").await else {
        return;
    };
    assert!(
        store
            .list_from(slot(1, 0), limit(5))
            .await
            .unwrap()
            .exhausted()
    );
    for pos in [5, 1, 3, 2, 4] {
        store
            .put_if_absent(slot(1, pos), value(&[pos as u8]))
            .await
            .unwrap();
    }
    // Neighbouring partitions: another loglet, and the chain.
    store
        .put_if_absent(slot(0, 3), value(b"before"))
        .await
        .unwrap();
    store
        .put_if_absent(slot(2, 3), value(b"after"))
        .await
        .unwrap();
    store
        .put_if_absent(key("chain"), value(b"c"))
        .await
        .unwrap();

    let all = store.list_from(slot(1, 0), limit(10)).await.unwrap();
    let keys: Vec<_> = all.items().iter().map(|s| s.key().clone()).collect();
    assert_eq!(keys, (1..=5).map(|p| slot(1, p)).collect::<Vec<_>>());
    assert!(all.exhausted());

    let from3 = store.list_from(slot(1, 3), limit(10)).await.unwrap();
    assert_eq!(from3.items().len(), 3);
    assert_eq!(from3.items()[0].key(), &slot(1, 3));

    let two = store.list_from(slot(1, 0), limit(2)).await.unwrap();
    assert_eq!(two.items().len(), 2);
    assert_eq!(two.items()[1].key(), &slot(1, 2));
    assert!(!two.exhausted());

    let past = store.list_from(slot(1, 6), limit(3)).await.unwrap();
    assert!(past.items().is_empty() && past.exhausted());
    let chain = store.list_from(key("chain"), limit(3)).await.unwrap();
    assert_eq!(chain.items().len(), 1);
    assert_eq!(chain.items()[0].key(), &key("chain"));
}

#[tokio::test]
async fn a_full_page_is_short_of_the_limit() {
    let Some((store, _)) = setup("short_page").await else {
        return;
    };
    for pos in 1..=4 {
        let big = StoreValue::try_from(vec![pos as u8; SIZE]).unwrap();
        store.put_if_absent(slot(1, pos), big).await.unwrap();
    }
    let first = store.list_from(slot(1, 1), limit(4)).await.unwrap();
    println!(
        "short page: item size {SIZE} bytes, limit 4: page 1 has {} items ({} bytes), exhausted={}",
        first.items().len(),
        first
            .items()
            .iter()
            .map(|s| s.value().as_bytes().len())
            .sum::<usize>(),
        first.exhausted()
    );
    assert!(first.items().len() < 4 && !first.items().is_empty());
    assert!(!first.exhausted());

    let mut next = first.items().len() as u64 + 1;
    assert_eq!(first.items().last().unwrap().key(), &slot(1, next - 1));
    let second = store.list_from(slot(1, next), limit(4)).await.unwrap();
    println!(
        "short page: page 2 from position {next} has {} items, exhausted={}",
        second.items().len(),
        second.exhausted()
    );
    assert_eq!(second.items()[0].key(), &slot(1, next));
    next += second.items().len() as u64;
    assert_eq!(next, 5, "the two pages together hold all four items");
    assert!(second.exhausted());
}

#[tokio::test]
async fn reads_see_acknowledged_writes() {
    let Some((store, _)) = setup("consistent_reads").await else {
        return;
    };
    for pos in 1..=20 {
        store
            .put_if_absent(slot(3, pos), value(&[pos as u8]))
            .await
            .unwrap();
        let got = store.get(slot(3, pos)).await.unwrap();
        assert_eq!(got.unwrap().value().as_bytes(), [pos as u8]);
        let page = store.list_from(slot(3, pos), limit(5)).await.unwrap();
        assert_eq!(page.items().len(), 1, "position {pos}");
        assert_eq!(page.items()[0].key(), &slot(3, pos));
    }
}

#[tokio::test]
async fn chain_key_round_trips_and_keys_do_not_collide() {
    let Some((main, _)) = setup("keys").await else {
        return;
    };
    let other = DynamoStore::new(main.client().clone(), main.table().clone(), vt("other"));
    let chain = key("chain");
    let v1 = written(
        main.put_if_absent(chain.clone(), value(b"c1"))
            .await
            .unwrap(),
    );
    assert_eq!(
        main.put_if_absent(chain.clone(), value(b"c1"))
            .await
            .unwrap(),
        PutIfAbsentOutcome::AlreadyExists
    );
    let PutIfVersionOutcome::Written(v2) = main
        .put_if_version(chain.clone(), value(b"c2"), v1)
        .await
        .unwrap()
    else {
        panic!("chain replace");
    };
    let got = main.get(chain.clone()).await.unwrap().unwrap();
    assert_eq!(
        (got.key(), got.value().as_bytes(), got.version()),
        (&chain, &b"c2"[..], &v2)
    );

    // The same keys in two virtual tables and two loglets are four separate items.
    let stores = [&main, &other];
    for (i, store) in stores.iter().enumerate() {
        for loglet in [1, 2] {
            let tag = [i as u8, loglet as u8];
            written(
                store
                    .put_if_absent(slot(loglet, 9), value(&tag))
                    .await
                    .unwrap(),
            );
        }
    }
    written(
        other
            .put_if_absent(chain.clone(), value(b"other chain"))
            .await
            .unwrap(),
    );
    for (i, store) in stores.iter().enumerate() {
        for loglet in [1, 2] {
            let got = store.get(slot(loglet, 9)).await.unwrap().unwrap();
            assert_eq!(got.value().as_bytes(), [i as u8, loglet as u8]);
            let page = store.list_from(slot(loglet, 0), limit(10)).await.unwrap();
            assert_eq!(page.items().len(), 1);
        }
    }
    assert_eq!(
        main.get(chain).await.unwrap().unwrap().value().as_bytes(),
        b"c2"
    );
}

#[tokio::test]
async fn execute_runs_each_request_kind() {
    let Some((store, _)) = setup("execute").await else {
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

#[tokio::test]
async fn missing_table_is_unavailable() {
    let Some((store, _)) = setup("missing_table").await else {
        return;
    };
    let ghost = DynamoStore::new(store.client().clone(), table_name(), vt("main"));
    assert_eq!(
        ghost.put_if_absent(slot(1, 1), value(b"x")).await,
        Err(WriteError::Unavailable)
    );
    let version = StoreVersion::try_from(1_u64.to_be_bytes().to_vec()).unwrap();
    assert_eq!(
        ghost.put_if_version(slot(1, 1), value(b"x"), version).await,
        Err(WriteError::Unavailable)
    );
    assert_eq!(ghost.get(slot(1, 1)).await, Err(ReadError::Unavailable));
    assert_eq!(
        ghost.list_from(slot(1, 1), limit(3)).await.err(),
        Some(ReadError::Unavailable)
    );
}

#[tokio::test]
async fn a_timed_out_write_is_indeterminate() {
    let Some((store, url)) = setup("timeout").await else {
        return;
    };
    let impatient = client(&url, Duration::from_micros(1));
    let slow = DynamoStore::new(impatient, store.table().clone(), vt("main"));
    assert_eq!(
        slow.put_if_absent(slot(1, 1), value(b"x")).await,
        Err(WriteError::Indeterminate)
    );
    assert_eq!(slow.get(slot(1, 1)).await, Err(ReadError::Unavailable));
    // The write may or may not have landed; a read back with a patient client tells.
    let landed = store.get(slot(1, 1)).await.unwrap();
    println!(
        "timeout: write answered Indeterminate; item present afterwards: {}",
        landed.is_some()
    );
}
