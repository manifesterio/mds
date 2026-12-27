//! The `PostgreSQL` store held to the shared store contract. These tests run only when
//! `POSTGRES_URL` is set (for example `postgres://postgres:pulicat@localhost:5432/postgres`);
//! otherwise each test says so and passes.
mod common;

use pulicat_adapters::{
    PostgresClient, PostgresEndpoint, PostgresStore, PostgresTls, connect_postgres,
    create_postgres_tables, execute, pg_config,
};
use pulicat_contract::{Stores, check_store_contract, check_trim_contract};
use pulicat_core::{
    CasStore, ListLimit, PutIfAbsentOutcome, PutIfVersionOutcome, StoreKey, StoreRequest,
    StoreResponse, StoreValue, TableName, TrimError, TrimStore, VirtualTableId, WriteError,
};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

fn client(url: &str, timeout: Duration) -> PostgresClient {
    connect_postgres(&PostgresEndpoint {
        url: url.to_owned(),
        request_timeout: timeout,
        max_connections: 8,
        tls: PostgresTls::Off,
    })
    .unwrap()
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
    let url = std::env::var("POSTGRES_URL").ok();
    if url.is_none() {
        println!("skipped {test}: POSTGRES_URL is not set");
    }
    url
}

/// Starts a test: fresh tables and a store on them, or `None` without an endpoint.
async fn setup(test: &str) -> Option<(String, TableName, PostgresStore)> {
    let url = endpoint(test)?;
    let client = client(&url, Duration::from_secs(30));
    let table = table_name();
    create_postgres_tables(&client, &table).await.unwrap();
    let store = PostgresStore::new(client, table.clone(), vt("main")).unwrap();
    Some((url, table, store))
}

#[tokio::test(flavor = "multi_thread")]
async fn postgres_store_meets_the_store_contract() {
    let test = "postgres_store_meets_the_store_contract";
    let Some(url) = endpoint(test) else {
        return;
    };
    let patient = client(&url, Duration::from_secs(30));
    let table = table_name();
    create_postgres_tables(&patient, &table).await.unwrap();
    // The impatient stores talk to a server that never answers, so the handshake never completes.
    let silent = common::black_hole().await;
    let impatient = client(
        &format!("postgres://postgres:pulicat@{silent}/postgres"),
        Duration::from_millis(200),
    );
    let (open_client, open_table, slow_table) = (patient.clone(), table.clone(), table.clone());
    let stores = Stores {
        open: Box::new(move |vt| {
            PostgresStore::new(open_client.clone(), open_table.clone(), vt.clone()).unwrap()
        }),
        impatient: Box::new(move |vt| {
            PostgresStore::new(impatient.clone(), slow_table.clone(), vt.clone()).unwrap()
        }),
        missing: PostgresStore::new(patient, table_name(), vt("main")).unwrap(),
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

#[tokio::test(flavor = "multi_thread")]
async fn postgres_store_meets_the_trim_contract() {
    let test = "postgres_store_meets_the_trim_contract";
    let Some(url) = endpoint(test) else {
        return;
    };
    let patient = client(&url, Duration::from_secs(30));
    let table = table_name();
    create_postgres_tables(&patient, &table).await.unwrap();
    let (open_client, open_table, slow_client, slow_table) = (
        patient.clone(),
        table.clone(),
        patient.clone(),
        table.clone(),
    );
    let stores = Stores {
        open: Box::new(move |vt| {
            PostgresStore::new(open_client.clone(), open_table.clone(), vt.clone()).unwrap()
        }),
        impatient: Box::new(move |vt| {
            PostgresStore::new(slow_client.clone(), slow_table.clone(), vt.clone()).unwrap()
        }),
        missing: PostgresStore::new(patient, table_name(), vt("main")).unwrap(),
    };
    if let Err(violations) = check_trim_contract(&stores).await {
        for v in &violations {
            println!("violation: {v}");
        }
        panic!("{} trim contract violation(s)", violations.len());
    }
}

/// A role that may only read and insert in the log table is denied the delete, and nothing goes.
#[tokio::test]
async fn a_role_without_the_delete_privilege_is_denied() {
    let Some((url, table, store)) = setup("a_role_without_the_delete_privilege_is_denied").await
    else {
        return;
    };
    for pos in 0..5 {
        store
            .put_if_absent(slot(1, pos), value(b"kept"))
            .await
            .value
            .unwrap();
    }
    let (db, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let task = tokio::spawn(connection);
    let role = format!("reader{}", table.as_str().replace('-', "_"));
    let log = format!("\"{}_log\"", table.as_str());
    for statement in [
        format!("CREATE ROLE \"{role}\" LOGIN PASSWORD 'secret'"),
        format!("GRANT SELECT, INSERT ON {log} TO \"{role}\""),
    ] {
        db.batch_execute(&statement).await.unwrap();
    }
    let narrow_url = url.replacen("//postgres:pulicat@", &format!("//{role}:secret@"), 1);
    assert_ne!(narrow_url, url, "POSTGRES_URL has an unexpected shape");
    let narrow = PostgresStore::new(
        client(&narrow_url, Duration::from_secs(30)),
        table.clone(),
        vt("main"),
    )
    .unwrap();
    let denied = narrow.delete_run(slot(1, 0), slot(1, 4)).await;
    assert_eq!(denied, Err(TrimError::Denied));
    // Serving still works with those two privileges.
    let served = narrow.put_if_absent(slot(1, 5), value(b"new")).await;
    assert!(matches!(served.value, Ok(PutIfAbsentOutcome::Written(_))));
    for pos in 0..=5 {
        let got = store.get(slot(1, pos)).await.value.unwrap();
        assert!(got.is_some(), "{pos}");
    }
    for statement in [
        format!("DROP OWNED BY \"{role}\""),
        format!("DROP ROLE \"{role}\""),
    ] {
        db.batch_execute(&statement).await.unwrap();
    }
    drop(db);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn connections_commit_synchronously() {
    let Some((url, _, store)) = setup("connections_commit_synchronously").await else {
        return;
    };
    // A store built through `connect_postgres` works end to end.
    let k = slot(1, 1);
    assert!(matches!(
        store.put_if_absent(k, value(b"a")).await.value,
        Ok(PutIfAbsentOutcome::Written(_))
    ));
    let (db, connection) = pg_config(&url)
        .unwrap()
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    let task = tokio::spawn(connection);
    let row = db.query_one("SHOW synchronous_commit", &[]).await.unwrap();
    assert_eq!(row.get::<_, String>(0), "on");
    drop(db);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn a_slot_replace_is_refused() {
    let Some((_, _, store)) = setup("a_slot_replace_is_refused").await else {
        return;
    };
    let k = slot(1, 1);
    let created = store.put_if_absent(k.clone(), value(b"a")).await;
    let PutIfAbsentOutcome::Written(v) = created.value.unwrap() else {
        panic!("create");
    };
    let refused = store.put_if_version(k.clone(), value(b"b"), v).await;
    assert_eq!(refused.value, Err(WriteError::Unavailable));
    let got = store.get(k).await.value.unwrap().unwrap();
    assert_eq!(got.value().as_bytes(), b"a");
}

#[tokio::test]
async fn the_log_table_has_no_version_column() {
    let Some((url, table, _store)) = setup("the_log_table_has_no_version_column").await else {
        return;
    };
    let (db, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls)
        .await
        .unwrap();
    let task = tokio::spawn(connection);
    let columns = |suffix: &str| {
        let name = format!("{}_{suffix}", table.as_str());
        let db = &db;
        async move {
            let rows = db
                .query(
                    "SELECT column_name FROM information_schema.columns \
                     WHERE table_name = $1 ORDER BY column_name",
                    &[&name],
                )
                .await
                .unwrap();
            rows.iter()
                .map(|r| r.get::<_, String>(0))
                .collect::<Vec<_>>()
        }
    };
    assert_eq!(columns("log").await, ["pk", "sk", "val"]);
    assert_eq!(columns("meta").await, ["val", "ver", "vt"]);
    drop(db);
    task.await.unwrap().unwrap();
}

#[tokio::test]
async fn execute_runs_each_request_kind() {
    let Some((_, _, store)) = setup("execute").await else {
        return;
    };
    let chain = key("chain");
    let put = StoreRequest::PutIfAbsent {
        key: chain.clone(),
        value: value(b"a"),
    };
    let put = execute(&store, put).await.value;
    let StoreResponse::PutIfAbsent(Ok(PutIfAbsentOutcome::Written(v))) = put else {
        panic!("put");
    };
    let swap = StoreRequest::PutIfVersion {
        key: chain.clone(),
        value: value(b"b"),
        expected: v,
    };
    assert!(matches!(
        execute(&store, swap).await.value,
        StoreResponse::PutIfVersion(Ok(PutIfVersionOutcome::Written(_)))
    ));
    let get = StoreRequest::Get { key: chain.clone() };
    let StoreResponse::Get(Ok(Some(got))) = execute(&store, get).await.value else {
        panic!("get");
    };
    assert_eq!(got.value().as_bytes(), b"b");
    let list = StoreRequest::ListFrom {
        from: chain,
        limit: limit(3),
    };
    let StoreResponse::ListFrom(Ok(page)) = execute(&store, list).await.value else {
        panic!("list")
    };
    assert_eq!(page.items().len(), 1);
}
