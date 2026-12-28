//! End-to-end tests of snapshots and trim: real servers over real gRPC. The log is on
//! `DynamoDB` Local, `PostgreSQL` or an S3-compatible server (`DYNAMO_ENDPOINT`, `POSTGRES_URL`,
//! `S3_ENDPOINT`); snapshots always go to the S3-compatible server, so every test needs
//! `S3_ENDPOINT` as well (bucket `S3_BUCKET`, default `pulicat`). A test whose variables are
//! missing says so and passes. The trim grace period is zero, set in code.
#![allow(clippy::too_many_lines)]
mod common;

use pulicat_adapters::{
    DynamoEndpoint, PostgresEndpoint, PostgresTls, S3Endpoint, S3SnapshotStore, StaticCredentials,
    connect, connect_postgres, connect_s3, create_postgres_tables, create_table,
};
use pulicat_core::{
    BucketName, Chain, GarbageItem, Key, KeyPrefix, LogPos, LogletConfig, LogletId,
    ReadConsistency, ReplicaRequest, ReplicaResult, SnapshotId, SnapshotLocation, SnapshotStore,
    StoreKey, StoreRequest, StoreResponse, StoredChain, TableName, VirtualTableId,
    chain_get_request,
};
use pulicat_server::config::{BackendConfig, Config, Listen};
use pulicat_server::driver::Driver;
use pulicat_server::env::random_replica_id;
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::run::{Connections, Running, serve};
use pulicat_server::snapshots::Snapshots;
use pulicat_server::stores::{AnyStore, BackendClient, StoreFactory, Stores};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tonic::transport::Channel;
use tonic::{Code, Status};

const VIRTUAL_TABLE: &str = "e2e";

struct Tables {
    backend: BackendConfig,
    meta: TableName,
    a: TableName,
    /// The key prefix of this test's snapshot objects in the snapshot bucket.
    snapshot_prefix: String,
    snapshot_endpoint: S3Endpoint,
    snapshot_bucket: BucketName,
}

struct Node {
    running: Running,
    kv: KvClient<Channel>,
    admin: AdminClient<Channel>,
}

fn seaweed(url: &str) -> S3Endpoint {
    S3Endpoint {
        endpoint_url: Some(url.to_owned()),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "dummy".to_owned(),
            secret_key: "dummysecret".to_owned(),
        }),
    }
}

fn bucket() -> BucketName {
    BucketName::try_from(std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned()))
        .unwrap()
}

fn tables(backend: BackendConfig, tag: &str, s3: &str) -> Tables {
    Tables {
        meta: common::unique_table(tag, "meta"),
        a: common::unique_table(tag, "a"),
        snapshot_prefix: common::unique_table(tag, "snap").as_str().to_owned(),
        snapshot_endpoint: seaweed(s3),
        snapshot_bucket: bucket(),
        backend,
    }
}

async fn dynamo_tables(url: &str, s3: &str, tag: &str) -> Tables {
    common::init_logging();
    let endpoint = DynamoEndpoint {
        endpoint_url: Some(url.to_owned()),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "test".to_owned(),
            secret_key: "test".to_owned(),
        }),
    };
    let client = connect(&endpoint).await;
    let t = tables(BackendConfig::Dynamo(endpoint), tag, s3);
    for name in [&t.meta, &t.a] {
        common::must_not_exist(common::existing_dynamo_table(&client, name).await, name);
        create_table(&client, name).await.unwrap();
    }
    t
}

async fn postgres_tables(url: &str, s3: &str, tag: &str) -> Tables {
    common::init_logging();
    let endpoint = PostgresEndpoint {
        url: url.to_owned(),
        request_timeout: Duration::from_secs(10),
        max_connections: 4,
        tls: PostgresTls::Off,
    };
    let client = connect_postgres(&endpoint).unwrap();
    let t = tables(BackendConfig::Postgres(endpoint), tag, s3);
    for name in [&t.meta, &t.a] {
        common::must_not_exist(common::existing_postgres_table(url, name).await, name);
        create_postgres_tables(&client, name).await.unwrap();
    }
    t
}

async fn s3_tables(s3: &str, tag: &str) -> Tables {
    common::init_logging();
    let endpoint = seaweed(s3);
    let t = tables(
        BackendConfig::S3 {
            endpoint,
            bucket: bucket(),
        },
        tag,
        s3,
    );
    for prefix in [&t.meta, &t.a] {
        common::must_not_exist(
            common::existing_s3_prefix(
                &t.snapshot_endpoint,
                &t.snapshot_bucket,
                prefix,
                VIRTUAL_TABLE,
            )
            .await,
            prefix,
        );
    }
    t
}

fn config(t: &Tables, with_snapshots: bool) -> Config {
    let mut config = Config::new(
        VirtualTableId::try_from(VIRTUAL_TABLE.to_owned()).unwrap(),
        t.meta.clone(),
        t.a.clone(),
        t.backend.clone(),
    );
    config.tick = Duration::from_millis(20);
    if with_snapshots {
        config.snapshot_bucket = Some(t.snapshot_bucket.clone());
        config.snapshot_prefix = KeyPrefix::try_from(t.snapshot_prefix.clone()).unwrap();
        config.snapshot_endpoint = t.snapshot_endpoint.clone();
        config.trim_grace = Duration::ZERO;
    }
    config
}

async fn node(t: &Tables, with_snapshots: bool) -> Node {
    let listen = Listen {
        client: "127.0.0.1:0".parse().unwrap(),
        admin: "127.0.0.1:0".parse().unwrap(),
    };
    let (connections, bound) = Connections::bind(&listen).unwrap();
    let running = serve(connections, config(t, with_snapshots)).await.unwrap();
    let channel = |addr| async move {
        Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap()
    };
    Node {
        running,
        kv: KvClient::new(channel(bound.client_addr).await),
        admin: AdminClient::new(channel(bound.admin_addr).await),
    }
}

// ----- direct access to the backend -----

/// The backend client the test reads the log's storage through.
async fn backend_client(t: &Tables) -> BackendClient {
    match &t.backend {
        BackendConfig::Dynamo(e) => BackendClient::Dynamo(connect(e).await),
        BackendConfig::Postgres(e) => BackendClient::Postgres(connect_postgres(e).unwrap()),
        BackendConfig::S3 { endpoint, .. } => BackendClient::S3 {
            endpoint: endpoint.clone(),
        },
    }
}

fn loglet_config(t: &Tables, table: &TableName) -> LogletConfig {
    match &t.backend {
        BackendConfig::Dynamo(_) => LogletConfig::Dynamo {
            table: table.clone(),
        },
        BackendConfig::Postgres(_) => LogletConfig::Postgres {
            table: table.clone(),
        },
        BackendConfig::S3 { bucket, .. } => LogletConfig::S3 {
            bucket: bucket.clone(),
            prefix: KeyPrefix::try_from(table.as_str().to_owned()).unwrap(),
        },
    }
}

struct Backend {
    meta: AnyStore,
    log: AnyStore,
}

async fn backend(t: &Tables) -> Backend {
    let factory = StoreFactory {
        client: backend_client(t).await,
        virtual_table: VirtualTableId::try_from(VIRTUAL_TABLE.to_owned()).unwrap(),
    };
    Backend {
        meta: factory.build(&loglet_config(t, &t.meta)).unwrap(),
        log: factory.build(&loglet_config(t, &t.a)).unwrap(),
    }
}

impl Backend {
    async fn chain(&self) -> Chain {
        match self.meta.execute(chain_get_request()).await.value {
            StoreResponse::Get(Ok(Some(stored))) => {
                StoredChain::from_stored(&stored).unwrap().chain().clone()
            }
            other => panic!("the chain record cannot be read: {other:?}"),
        }
    }

    async fn slot_exists(&self, loglet: u64, pos: u64) -> bool {
        let key = StoreKey::for_slot(LogletId::new(loglet), LogPos::new(pos));
        match self.log.execute(StoreRequest::Get { key }).await.value {
            StoreResponse::Get(Ok(found)) => found.is_some(),
            other => panic!("a slot cannot be read: {other:?}"),
        }
    }
}

fn snapshot_store(t: &Tables) -> S3SnapshotStore {
    let client = connect_s3(&t.snapshot_endpoint, &t.snapshot_bucket).unwrap();
    S3SnapshotStore::new(
        client,
        VirtualTableId::try_from(VIRTUAL_TABLE.to_owned()).unwrap(),
    )
}

fn location(t: &Tables) -> SnapshotLocation {
    SnapshotLocation {
        bucket: t.snapshot_bucket.clone(),
        prefix: KeyPrefix::try_from(t.snapshot_prefix.clone()).unwrap(),
    }
}

async fn object_exists(t: &Tables, id: u64) -> bool {
    snapshot_store(t)
        .read(SnapshotId::new(id), &location(t), 0, 16)
        .await
        .unwrap()
        .is_some()
}

// ----- calls -----

fn txn_id(n: u32) -> Vec<u8> {
    let mut id = vec![0; 16];
    id[..4].copy_from_slice(&n.to_le_bytes());
    id
}

fn key_of(n: u32) -> String {
    format!("key-{n:04}")
}

fn value_of(n: u32) -> Vec<u8> {
    format!("value-{n}").into_bytes()
}

fn level(level: pb::read_consistency::Level) -> pb::ReadConsistency {
    pb::ReadConsistency { level: Some(level) }
}

impl Node {
    /// Commits the put and returns the log position of its entry.
    async fn put(&mut self, n: u32) -> u64 {
        let put = pb::Put {
            key: key_of(n).into_bytes(),
            value: value_of(n),
            cond: None,
        };
        let request = pb::SubmitRequest {
            txn_id: txn_id(n),
            ops: vec![pb::Op {
                op: Some(pb::op::Op::Put(put)),
            }],
        };
        for _ in 0..100 {
            match self.kv.submit(request.clone()).await {
                Ok(r) => match r.into_inner().outcome {
                    Some(pb::submit_response::Outcome::Committed(c)) => {
                        return c.version.unwrap().pos;
                    }
                    other => panic!("submit {n} did not commit: {other:?}"),
                },
                Err(s) if s.code() == Code::Unavailable => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(s) => panic!("submit {n} failed: {s}"),
            }
        }
        panic!("the server stayed unavailable");
    }

    async fn get(&mut self, n: u32, consistency: pb::ReadConsistency) -> Option<Vec<u8>> {
        let request = pb::GetRequest {
            key: key_of(n).into_bytes(),
            consistency: Some(consistency),
        };
        for _ in 0..100 {
            match self.kv.get(request.clone()).await {
                Ok(r) => return r.into_inner().state.unwrap().found.map(|f| f.value),
                Err(s) if s.code() == Code::Unavailable => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(s) => panic!("get {n} failed: {s}"),
            }
        }
        panic!("the server stayed unavailable");
    }

    /// Submits the ops (sending them again while the server says `UNAVAILABLE`).
    async fn submit_ops(&mut self, n: u32, ops: Vec<pb::Op>) -> pb::Committed {
        let request = pb::SubmitRequest {
            txn_id: txn_id(n),
            ops,
        };
        for _ in 0..100 {
            match self.kv.submit(request.clone()).await {
                Ok(r) => match r.into_inner().outcome {
                    Some(pb::submit_response::Outcome::Committed(c)) => return c,
                    other => panic!("submit {n} did not commit: {other:?}"),
                },
                Err(s) if s.code() == Code::Unavailable => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(s) => panic!("submit {n} failed: {s}"),
            }
        }
        panic!("the server stayed unavailable");
    }

    async fn append(&mut self, n: u32, key: &str, add: u64) -> pb::Committed {
        let append = pb::Append {
            key: key.as_bytes().to_vec(),
            value: value_of(n),
            n: add,
            ..Default::default()
        };
        let op = pb::Op {
            op: Some(pb::op::Op::Append(append)),
        };
        self.submit_ops(n, vec![op]).await
    }

    /// An append to `key` with extra counters `x` and `y` and a put of `v` to `s{n}` if it is absent.
    async fn append_with_extras(&mut self, n: u32, key: &str, extra: u64) -> pb::Committed {
        let extra_counter = |key: &str| pb::AlsoCounter {
            key: key.as_bytes().to_vec(),
            n: extra,
        };
        let append = pb::Append {
            key: key.as_bytes().to_vec(),
            value: value_of(n),
            n: 1,
            also: vec![extra_counter("x"), extra_counter("y")],
            put_if: vec![pb::PutIf {
                key: format!("s{n}").into_bytes(),
                cond: Some(pb::Condition {
                    kind: Some(pb::condition::Kind::NotExists(pb::NotExists {})),
                }),
                value: b"v".to_vec(),
            }],
        };
        let op = pb::Op {
            op: Some(pb::op::Op::Append(append)),
        };
        self.submit_ops(n, vec![op]).await
    }

    async fn value_of_key(&mut self, key: &str) -> Option<Vec<u8>> {
        let request = pb::GetRequest {
            key: key.as_bytes().to_vec(),
            consistency: Some(level(pb::read_consistency::Level::Linearizable(
                pb::Linearizable {},
            ))),
        };
        let response = self.kv.get(request).await.unwrap().into_inner();
        response.state.unwrap().found.map(|f| f.value)
    }

    /// Every item under `prefix`, two to a page.
    async fn scan_all(&mut self, prefix: &str) -> Vec<pb::ScanItem> {
        let mut items = Vec::new();
        let mut start = None;
        loop {
            let request = pb::ScanRequest {
                prefix: prefix.as_bytes().to_vec(),
                start,
                limit: 2,
                consistency: Some(level(pb::read_consistency::Level::Linearizable(
                    pb::Linearizable {},
                ))),
            };
            let page = loop {
                match self.kv.scan(request.clone()).await {
                    Ok(r) => break r.into_inner(),
                    Err(s) if s.code() == Code::Unavailable => {
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                    Err(s) => panic!("scan failed: {s}"),
                }
            };
            items.extend(page.items);
            match page.cursor {
                Some(cursor) => start = Some(pb::scan_request::Start::After(cursor)),
                None => return items,
            }
        }
    }

    async fn snapshot(&mut self) -> pb::SnapshotResponse {
        let call = self.admin.snapshot(pb::SnapshotRequest {});
        tokio::time::timeout(Duration::from_secs(120), call)
            .await
            .expect("the snapshot call did not answer in 120 s")
            .unwrap()
            .into_inner()
    }

    async fn trim(&mut self) -> pb::TrimResponse {
        let call = self.admin.trim(pb::TrimRequest {});
        tokio::time::timeout(Duration::from_secs(120), call)
            .await
            .expect("the trim call did not answer in 120 s")
            .unwrap()
            .into_inner()
    }
}

fn garbage_loglets(chain: &Chain) -> Vec<(u64, u64, u64)> {
    chain
        .garbage()
        .iter()
        .filter_map(|g| match g.item() {
            GarbageItem::Loglet(s) => Some((s.loglet().get(), s.start().get(), s.end().get())),
            GarbageItem::Snapshot { .. } => None,
        })
        .collect()
}

fn holds_snapshot(chain: &Chain, id: u64) -> bool {
    chain
        .garbage()
        .iter()
        .any(|g| matches!(g.item(), GarbageItem::Snapshot { id: i, .. } if i.get() == id))
}

// ----- the scenario, on each backend -----

async fn scenario(t: Tables) {
    let backend = backend(&t).await;
    let mut a = node(&t, true).await;

    // 1. 200 transactions.
    let mut last = 0;
    for n in 0..200 {
        last = a.put(n).await;
    }

    // 2. A snapshot covers them and says where it is.
    let first = a.snapshot().await;
    assert!(
        first.covers > last,
        "covers {} is not past {last}",
        first.covers
    );
    assert_eq!(
        first.location,
        format!(
            "s3://{}/{}/vt:{VIRTUAL_TABLE}/snap:{}",
            t.snapshot_bucket.as_str(),
            t.snapshot_prefix,
            first.snapshot_id
        )
    );
    assert!(first.bytes > 0);
    assert!(object_exists(&t, first.snapshot_id).await);
    let chain = backend.chain().await;
    assert_eq!(chain.version().get(), first.chain_version);
    let published = chain.snapshot().expect("the chain publishes the snapshot");
    assert_eq!(published.id().get(), first.snapshot_id);
    assert_eq!(published.covers().get(), first.covers);

    // 3. Fifty more.
    for n in 200..250 {
        last = a.put(n).await;
    }

    // 4. Trim deletes the loglets the snapshot dropped.
    let dropped = garbage_loglets(&chain);
    assert!(!dropped.is_empty(), "the snapshot dropped no loglet");
    for &(loglet, start, end) in &dropped {
        assert!(backend.slot_exists(loglet, start).await || start == end);
        assert!(
            backend.slot_exists(loglet, end).await,
            "the seal marker is missing"
        );
    }
    let trimmed = a.trim().await;
    for &(loglet, start, end) in &dropped {
        assert!(
            trimmed
                .deleted
                .iter()
                .any(|d| d.item == Some(pb::garbage_item::Item::Loglet(loglet))),
            "loglet {loglet} is not in {:?}",
            trimmed.deleted
        );
        assert!(!backend.slot_exists(loglet, start).await);
        assert!(!backend.slot_exists(loglet, end).await);
    }
    let after = backend.chain().await;
    assert_eq!(after.version().get(), trimmed.chain_version);
    for &(loglet, ..) in &dropped {
        assert!(after.sealed().iter().all(|s| s.loglet().get() != loglet));
        assert!(garbage_loglets(&after).iter().all(|g| g.0 != loglet));
    }
    assert!(object_exists(&t, first.snapshot_id).await);

    // 5. A second snapshot; the first object is garbage.
    let second = a.snapshot().await;
    assert!(second.covers > last);
    assert!(second.covers > first.covers);
    assert_ne!(second.snapshot_id, first.snapshot_id);
    assert!(holds_snapshot(&backend.chain().await, first.snapshot_id));

    // 6. Trim deletes the first object.
    let trimmed = a.trim().await;
    assert!(
        trimmed
            .deleted
            .iter()
            .any(|d| d.item == Some(pb::garbage_item::Item::Snapshot(first.snapshot_id)))
    );
    assert!(!object_exists(&t, first.snapshot_id).await);
    assert!(object_exists(&t, second.snapshot_id).await);
    assert!(!holds_snapshot(&backend.chain().await, first.snapshot_id));

    // 7. A new server on the same tables loads the snapshot; nothing is lost.
    let mut b = node(&t, true).await;
    let linearizable = || {
        level(pb::read_consistency::Level::Linearizable(
            pb::Linearizable {},
        ))
    };
    for n in 0..250 {
        assert_eq!(b.get(n, linearizable()).await, Some(value_of(n)), "key {n}");
    }
    assert_eq!(b.get(999, linearizable()).await, None);

    // 8. A read that waits for the last entry the snapshot covers (`AtLeast(p)` waits until
    // the entry at `p` is applied).
    let at_least = level(pb::read_consistency::Level::AtLeast(second.covers - 1));
    assert_eq!(b.get(7, at_least).await, Some(value_of(7)));

    a.running.stop().await;
    b.running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_and_trim_over_dynamodb() {
    let (Ok(url), Ok(s3)) = (
        std::env::var("DYNAMO_ENDPOINT"),
        std::env::var("S3_ENDPOINT"),
    ) else {
        println!("skipped: DYNAMO_ENDPOINT and S3_ENDPOINT are not both set");
        return;
    };
    Box::pin(scenario(dynamo_tables(&url, &s3, "snap-dyn").await)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_and_trim_over_postgres() {
    let (Ok(url), Ok(s3)) = (std::env::var("POSTGRES_URL"), std::env::var("S3_ENDPOINT")) else {
        println!("skipped: POSTGRES_URL and S3_ENDPOINT are not both set");
        return;
    };
    Box::pin(scenario(postgres_tables(&url, &s3, "snap-pg").await)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn snapshot_and_trim_over_s3() {
    let Ok(s3) = std::env::var("S3_ENDPOINT") else {
        println!("skipped: S3_ENDPOINT is not set");
        return;
    };
    Box::pin(scenario(s3_tables(&s3, "snap-s3").await)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn appends_survive_a_snapshot_and_a_trim_over_dynamodb() {
    let (Ok(url), Ok(s3)) = (
        std::env::var("DYNAMO_ENDPOINT"),
        std::env::var("S3_ENDPOINT"),
    ) else {
        println!("skipped: DYNAMO_ENDPOINT and S3_ENDPOINT are not both set");
        return;
    };
    Box::pin(appends_after_snapshot(
        dynamo_tables(&url, &s3, "snap-apd").await,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn appends_survive_a_snapshot_and_a_trim_over_postgres() {
    let (Ok(url), Ok(s3)) = (std::env::var("POSTGRES_URL"), std::env::var("S3_ENDPOINT")) else {
        println!("skipped: POSTGRES_URL and S3_ENDPOINT are not both set");
        return;
    };
    Box::pin(appends_after_snapshot(
        postgres_tables(&url, &s3, "snap-app").await,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn appends_survive_a_snapshot_and_a_trim_over_s3() {
    let Ok(s3) = std::env::var("S3_ENDPOINT") else {
        println!("skipped: S3_ENDPOINT is not set");
        return;
    };
    Box::pin(appends_after_snapshot(s3_tables(&s3, "snap-aps").await)).await;
}

/// Appends before and after a snapshot; the loglets the snapshot dropped are trimmed, so a new
/// server can only get the early appends from the snapshot.
async fn appends_after_snapshot(t: Tables) {
    let mut a = node(&t, true).await;
    let early = a.append(1, "log", 2).await;
    assert_eq!(early.counters, [2]);
    assert_eq!(a.append(2, "log", 1).await.counters, [3]);
    let extras = a.append_with_extras(10, "wide", 50).await;
    assert_eq!(extras.counters, [1, 50, 50]);
    let snapshot = a.snapshot().await;
    assert_eq!(a.append(3, "log", 1).await.counters, [4]);
    let chain = backend(&t).await.chain().await;
    assert!(!garbage_loglets(&chain).is_empty());
    a.trim().await;
    let later = a.append_with_extras(11, "wide", 1).await;
    assert_eq!(later.counters, [2, 51, 51]);
    let before = a.scan_all("log/").await;
    assert_eq!(before.len(), 3);
    a.running.stop().await;

    let mut b = node(&t, true).await;
    assert!(object_exists(&t, snapshot.snapshot_id).await);
    assert_eq!(b.scan_all("log/").await, before);
    let counter =
        b.kv.get(pb::GetRequest {
            key: b"log".to_vec(),
            consistency: Some(level(pb::read_consistency::Level::Linearizable(
                pb::Linearizable {},
            ))),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        counter.state.unwrap().found.unwrap().value,
        b"00000000000000000004"
    );
    // A retry of a transaction from before the snapshot still returns its counters.
    assert_eq!(b.append(1, "log", 2).await, early);
    assert_eq!(b.append_with_extras(10, "wide", 50).await, extras);
    assert_eq!(b.append_with_extras(11, "wide", 1).await, later);
    for (key, want) in [("x", 51), ("y", 51), ("wide", 2)] {
        assert_eq!(
            b.value_of_key(key).await.unwrap(),
            format!("{want:020}").into_bytes()
        );
    }
    assert_eq!(b.value_of_key("s10").await.unwrap(), b"v");
    assert_eq!(b.value_of_key("s11").await.unwrap(), b"v");
    assert_eq!(b.scan_all("wide/").await.len(), 2);
    assert_eq!(b.scan_all("log/").await, before);
    assert_eq!(b.append(4, "log", 1).await.counters, [5]);
    b.running.stop().await;
}

// ----- refusals -----

#[tokio::test(flavor = "multi_thread")]
async fn without_a_snapshot_bucket_snapshot_and_trim_are_failed_precondition() {
    let (Ok(url), Ok(s3)) = (
        std::env::var("DYNAMO_ENDPOINT"),
        std::env::var("S3_ENDPOINT"),
    ) else {
        println!("skipped: DYNAMO_ENDPOINT and S3_ENDPOINT are not both set");
        return;
    };
    let t = dynamo_tables(&url, &s3, "snap-nob").await;
    let mut a = node(&t, false).await;
    let status = a.admin.snapshot(pb::SnapshotRequest {}).await.unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    let status = a.admin.trim(pb::TrimRequest {}).await.unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status}");
    a.running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_snapshot_while_one_runs_is_unavailable() {
    let (Ok(url), Ok(s3)) = (
        std::env::var("DYNAMO_ENDPOINT"),
        std::env::var("S3_ENDPOINT"),
    ) else {
        println!("skipped: DYNAMO_ENDPOINT and S3_ENDPOINT are not both set");
        return;
    };
    let t = dynamo_tables(&url, &s3, "snap-two").await;
    let mut a = node(&t, true).await;
    for n in 0..20 {
        a.put(n).await;
    }
    let mut other = a.admin.clone();
    let (one, two) = tokio::join!(
        a.admin.snapshot(pb::SnapshotRequest {}),
        other.snapshot(pb::SnapshotRequest {})
    );
    let codes: Vec<Option<Code>> = [&one, &two]
        .iter()
        .map(|r| r.as_ref().err().map(Status::code))
        .collect();
    assert!(
        codes.contains(&None) && codes.contains(&Some(Code::Unavailable)),
        "{codes:?}"
    );
    a.running.stop().await;
}

// ----- reload -----

/// A replica that no longer ticks falls behind a trim, reloads from the snapshot and serves.
/// Server B is a bare driver whose timer is an hour long, so it applies nothing until the test
/// ticks it; server A snapshots and trims the log below B's position meanwhile.
#[tokio::test(flavor = "multi_thread")]
async fn a_replica_behind_a_trim_reloads_from_the_snapshot() {
    let (Ok(url), Ok(s3)) = (
        std::env::var("DYNAMO_ENDPOINT"),
        std::env::var("S3_ENDPOINT"),
    ) else {
        println!("skipped: DYNAMO_ENDPOINT and S3_ENDPOINT are not both set");
        return;
    };
    let t = dynamo_tables(&url, &s3, "snap-rel").await;
    let mut a = node(&t, true).await;
    for n in 0..20 {
        a.put(n).await;
    }

    let backend = backend(&t).await;
    let vt = VirtualTableId::try_from(VIRTUAL_TABLE.to_owned()).unwrap();
    let factory = StoreFactory {
        client: backend_client(&t).await,
        virtual_table: vt.clone(),
    };
    let stores = Stores {
        meta: Arc::new(factory.build(&loglet_config(&t, &t.meta)).unwrap()),
        loglets: BTreeMap::new(),
        factory,
    };
    let snapshots = Snapshots {
        store: Arc::new(snapshot_store(&t)),
    };
    let (driver, b) = Driver::new(random_replica_id(), stores, Duration::from_secs(3600));
    let driver = driver
        .with_chain_max_age(Duration::from_millis(200))
        .with_snapshots(snapshots);
    tokio::spawn(driver.run());
    let key = |n: u32| Key::try_from(key_of(n).into_bytes()).unwrap();
    let read = |n: u32, consistency: ReadConsistency| {
        let b = b.clone();
        async move {
            b.call(ReplicaRequest::Get {
                key: key(n),
                consistency,
            })
            .await
        }
    };

    // B catches up to the first twenty, then stops applying.
    for _ in 0..50 {
        b.tick();
        let got = tokio::time::timeout(
            Duration::from_millis(200),
            read(19, ReadConsistency::Linearizable),
        )
        .await;
        if matches!(got, Ok(Ok(ReplicaResult::Got { found: Some(_), .. }))) {
            break;
        }
    }

    for n in 20..120 {
        a.put(n).await;
    }
    a.snapshot().await;
    for n in 120..140 {
        a.put(n).await;
    }
    let dropped = garbage_loglets(&backend.chain().await);
    assert!(!dropped.is_empty());
    a.trim().await;
    for &(loglet, _, end) in &dropped {
        assert!(!backend.slot_exists(loglet, end).await);
    }

    // B asks for the newest key: the log below its position is gone, so it reloads.
    let mut found = None;
    for _ in 0..600 {
        b.tick();
        let got = tokio::time::timeout(
            Duration::from_millis(500),
            read(139, ReadConsistency::Linearizable),
        )
        .await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        if let Ok(Ok(ReplicaResult::Got {
            found: Some((_, value)),
            ..
        })) = got
        {
            found = Some(value);
            break;
        }
    }
    assert_eq!(
        found.as_ref().map(|v| v.as_bytes().to_vec()),
        Some(value_of(139))
    );
    for n in [0, 19, 20, 100, 119, 120] {
        let got = tokio::time::timeout(
            Duration::from_secs(10),
            read(n, ReadConsistency::Linearizable),
        )
        .await
        .unwrap()
        .unwrap();
        let ReplicaResult::Got {
            found: Some((_, value)),
            ..
        } = got
        else {
            panic!("key {n}: {got:?}");
        };
        assert_eq!(value.as_bytes(), value_of(n).as_slice());
    }
    a.running.stop().await;
}
