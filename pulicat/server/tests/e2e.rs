//! End-to-end tests: real servers over real gRPC, against `DynamoDB` Local, `PostgreSQL` and an
//! S3-compatible server. The `DynamoDB` tests run only when `DYNAMO_ENDPOINT` is set (for example
//! `http://localhost:8000`), the `PostgreSQL` tests only when `POSTGRES_URL` is set, the S3 tests
//! only when `S3_ENDPOINT` is set (for example `http://localhost:8333`, with the bucket `S3_BUCKET`,
//! default `pulicat`, already created); otherwise the test says so and passes.
//!
//! Every backend runs the same two-replica scenario over TCP. Two servers share the same tables,
//! which makes two replicas of one virtual table. A second scenario serves one replica on
//! in-process connections and calls it through in-process channels.
#![allow(clippy::too_many_lines)]
mod common;

use pulicat_adapters::{
    DynamoEndpoint, PostgresEndpoint, PostgresTls, S3Endpoint, StaticCredentials, connect,
    connect_postgres, create_postgres_tables, create_table,
};
use pulicat_core::{BucketName, TableName, VirtualTableId};
use pulicat_proto::in_process;
use pulicat_server::config::{BackendConfig, Config, Listen};
use pulicat_server::pb;
use pulicat_server::pb::admin_client::AdminClient;
use pulicat_server::pb::kv_client::KvClient;
use pulicat_server::run::{Connections, Running, serve};
use std::time::Duration;
use tonic::transport::Channel;
use tonic::{Code, Status};

struct Tables {
    backend: BackendConfig,
    meta: TableName,
    a: TableName,
    b: TableName,
    c: TableName,
}

struct Node {
    running: Running,
    kv: KvClient<Channel>,
    admin: AdminClient<Channel>,
}

fn names(backend: BackendConfig, tag: &str) -> Tables {
    Tables {
        meta: common::unique_table(tag, "meta"),
        a: common::unique_table(tag, "a"),
        b: common::unique_table(tag, "b"),
        c: common::unique_table(tag, "c"),
        backend,
    }
}

async fn dynamo_tables(url: &str, tag: &str) -> Tables {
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
    let tables = names(BackendConfig::Dynamo(endpoint), tag);
    for name in [&tables.meta, &tables.a, &tables.b, &tables.c] {
        common::must_not_exist(common::existing_dynamo_table(&client, name).await, name);
        create_table(&client, name).await.unwrap();
    }
    tables
}

async fn postgres_tables(url: &str, tag: &str) -> Tables {
    common::init_logging();
    let endpoint = PostgresEndpoint {
        url: url.to_owned(),
        request_timeout: Duration::from_secs(10),
        max_connections: 4,
        tls: PostgresTls::Off,
    };
    let client = connect_postgres(&endpoint).unwrap();
    let tables = names(BackendConfig::Postgres(endpoint), tag);
    for name in [&tables.meta, &tables.a, &tables.b, &tables.c] {
        common::must_not_exist(common::existing_postgres_table(url, name).await, name);
        create_postgres_tables(&client, name).await.unwrap();
    }
    tables
}

async fn s3_tables(url: &str, tag: &str) -> Tables {
    common::init_logging();
    let endpoint = S3Endpoint {
        endpoint_url: Some(url.to_owned()),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "dummy".to_owned(),
            secret_key: "dummysecret".to_owned(),
        }),
    };
    let bucket =
        BucketName::try_from(std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned()))
            .unwrap();
    let tables = names(
        BackendConfig::S3 {
            endpoint: endpoint.clone(),
            bucket: bucket.clone(),
        },
        tag,
    );
    for prefix in [&tables.meta, &tables.a, &tables.b, &tables.c] {
        common::must_not_exist(
            common::existing_s3_prefix(&endpoint, &bucket, prefix, VIRTUAL_TABLE).await,
            prefix,
        );
    }
    tables
}

const VIRTUAL_TABLE: &str = "e2e";

fn config(tables: &Tables) -> Config {
    let mut config = Config::new(
        VirtualTableId::try_from(VIRTUAL_TABLE.to_owned()).unwrap(),
        tables.meta.clone(),
        tables.a.clone(),
        tables.backend.clone(),
    );
    config.tick = Duration::from_millis(20);
    config
}

async fn node(tables: &Tables) -> Node {
    let listen = Listen {
        client: "127.0.0.1:0".parse().unwrap(),
        admin: "127.0.0.1:0".parse().unwrap(),
    };
    let (connections, bound) = Connections::bind(&listen).unwrap();
    let running = serve(connections, config(tables)).await.unwrap();
    let channel = |addr| async move {
        Channel::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect()
            .await
            .unwrap()
    };
    let kv = KvClient::new(channel(bound.client_addr).await);
    let admin = AdminClient::new(channel(bound.admin_addr).await);
    Node { running, kv, admin }
}

/// A node served on in-process connections and called through in-process channels.
async fn in_process_node(tables: &Tables) -> Node {
    let (client, kv_channel) = in_process::pair();
    let (admin, admin_channel) = in_process::pair();
    let running = serve(Connections { client, admin }, config(tables))
        .await
        .unwrap();
    Node {
        running,
        kv: KvClient::new(kv_channel),
        admin: AdminClient::new(admin_channel),
    }
}

// ----- request builders -----

fn version(v: &pb::Version) -> pb::Condition {
    cond(pb::condition::Kind::VersionEq(*v))
}
fn cond(kind: pb::condition::Kind) -> pb::Condition {
    pb::Condition { kind: Some(kind) }
}
fn exists() -> pb::Condition {
    cond(pb::condition::Kind::Exists(pb::Exists {}))
}
fn not_exists() -> pb::Condition {
    cond(pb::condition::Kind::NotExists(pb::NotExists {}))
}
fn put(key: &str, value: &[u8], cond: Option<pb::Condition>) -> pb::Op {
    let put = pb::Put {
        key: key.as_bytes().to_vec(),
        value: value.to_vec(),
        cond,
    };
    pb::Op {
        op: Some(pb::op::Op::Put(put)),
    }
}
fn check(key: &str, cond: pb::Condition) -> pb::Op {
    let check = pb::Check {
        key: key.as_bytes().to_vec(),
        cond: Some(cond),
    };
    pb::Op {
        op: Some(pb::op::Op::Check(check)),
    }
}
fn submit_request(id: u8, ops: Vec<pb::Op>) -> pb::SubmitRequest {
    pb::SubmitRequest {
        txn_id: vec![id; 16],
        ops,
    }
}
fn level(level: pb::read_consistency::Level) -> pb::ReadConsistency {
    pb::ReadConsistency { level: Some(level) }
}
fn linearizable() -> pb::ReadConsistency {
    level(pb::read_consistency::Level::Linearizable(
        pb::Linearizable {},
    ))
}

// ----- calls -----

impl Node {
    /// Sends a submit, sending it again with the same id while the server says `UNAVAILABLE`.
    async fn submit(
        &mut self,
        request: &pb::SubmitRequest,
    ) -> Result<pb::submit_response::Outcome, Status> {
        for _ in 0..50 {
            match self.kv.submit(request.clone()).await {
                Ok(response) => return Ok(response.into_inner().outcome.unwrap()),
                Err(status) if status.code() == Code::Unavailable => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(status) => return Err(status),
            }
        }
        panic!("the server stayed unavailable");
    }

    async fn commit(&mut self, request: &pb::SubmitRequest) -> pb::Version {
        match self.submit(request).await.unwrap() {
            pb::submit_response::Outcome::Committed(c) => c.version.unwrap(),
            other @ pb::submit_response::Outcome::Aborted(_) => {
                panic!("expected a commit, got {other:?}")
            }
        }
    }

    async fn abort(&mut self, request: &pb::SubmitRequest) -> pb::Aborted {
        match self.submit(request).await.unwrap() {
            pb::submit_response::Outcome::Aborted(a) => a,
            other @ pb::submit_response::Outcome::Committed(_) => {
                panic!("expected an abort, got {other:?}")
            }
        }
    }

    async fn get(&mut self, key: &str, consistency: pb::ReadConsistency) -> pb::GetResponse {
        let request = pb::GetRequest {
            key: key.as_bytes().to_vec(),
            consistency: Some(consistency),
        };
        self.kv.get(request).await.unwrap().into_inner()
    }

    async fn found(&mut self, key: &str) -> Option<pb::Found> {
        self.get(key, linearizable()).await.state.unwrap().found
    }

    async fn extend(
        &mut self,
        after: u64,
        backend: &BackendConfig,
        table: &TableName,
    ) -> pb::extend_response::Result {
        self.try_extend(after, loglet_backend(backend, table))
            .await
            .unwrap()
    }

    /// Sends an extend to `backend`; a call that does not answer within 20 s fails the test.
    async fn try_extend(
        &mut self,
        after: u64,
        backend: pb::loglet_config::Backend,
    ) -> Result<pb::extend_response::Result, Status> {
        let new = pb::LogletConfig {
            backend: Some(backend),
        };
        let request = pb::ExtendRequest {
            after,
            new: Some(new),
        };
        let call = self.admin.extend(request);
        let response = tokio::time::timeout(Duration::from_secs(20), call)
            .await
            .expect("the extend call did not answer in 20 s");
        Ok(response?.into_inner().result.unwrap())
    }
}

/// The loglet on the backend `backend` runs, named `table` (for S3, a prefix in its bucket).
fn loglet_backend(backend: &BackendConfig, table: &TableName) -> pb::loglet_config::Backend {
    let name = table.as_str().to_owned();
    match backend {
        BackendConfig::Dynamo(_) => {
            pb::loglet_config::Backend::Dynamo(pb::DynamoLoglet { table: name })
        }
        BackendConfig::Postgres(_) => {
            pb::loglet_config::Backend::Postgres(pb::PostgresLoglet { table: name })
        }
        BackendConfig::S3 { bucket, .. } => pb::loglet_config::Backend::S3(pb::S3Loglet {
            bucket: bucket.as_str().to_owned(),
            prefix: name,
        }),
    }
}

/// A loglet on a backend other than the one `backend` runs.
fn other_backend(backend: &BackendConfig) -> pb::loglet_config::Backend {
    match backend {
        BackendConfig::Dynamo(_) => pb::loglet_config::Backend::Postgres(pb::PostgresLoglet {
            table: "elsewhere".to_owned(),
        }),
        BackendConfig::Postgres(_) | BackendConfig::S3 { .. } => {
            pb::loglet_config::Backend::Dynamo(pb::DynamoLoglet {
                table: "elsewhere".to_owned(),
            })
        }
    }
}

/// A loglet on the backend `backend` runs whose table (for S3, bucket) was never created.
fn missing_storage(backend: &BackendConfig, tag: &str) -> pb::loglet_config::Backend {
    let table = common::unique_table(tag, "missing");
    match backend {
        BackendConfig::S3 { .. } => pb::loglet_config::Backend::S3(pb::S3Loglet {
            bucket: format!("pulicat-missing-{}", table.as_str()),
            prefix: "logs".to_owned(),
        }),
        _ => loglet_backend(backend, &table),
    }
}

fn reason(aborted: &pb::Aborted) -> &pb::abort_reason::Reason {
    aborted.reason.as_ref().unwrap().reason.as_ref().unwrap()
}

fn say(n: u32, what: &str) {
    println!("scenario {n}: {what}: ok");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_replicas_over_dynamodb() {
    let Ok(url) = std::env::var("DYNAMO_ENDPOINT") else {
        println!("skipped two_replicas_over_dynamodb: DYNAMO_ENDPOINT is not set");
        return;
    };
    two_replicas(dynamo_tables(&url, "two-dyn").await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_replicas_over_postgres() {
    let Ok(url) = std::env::var("POSTGRES_URL") else {
        println!("skipped two_replicas_over_postgres: POSTGRES_URL is not set");
        return;
    };
    two_replicas(postgres_tables(&url, "two-pg").await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn two_replicas_over_s3() {
    let Ok(url) = std::env::var("S3_ENDPOINT") else {
        println!("skipped two_replicas_over_s3: S3_ENDPOINT is not set");
        return;
    };
    two_replicas(s3_tables(&url, "two-s3").await).await;
}

async fn two_replicas(tables: Tables) {
    let mut one = node(&tables).await;
    let mut two = node(&tables).await;

    // 1. A write through one replica is read linearizably through the other.
    let v1 = one
        .commit(&submit_request(1, vec![put("k1", b"v1", None)]))
        .await;
    let got = two.get("k1", linearizable()).await;
    let found = got.state.unwrap().found.unwrap();
    assert_eq!(found.value, b"v1");
    assert_eq!(found.version, Some(v1));
    assert!(got.at > v1.pos);
    say(1, "put via replica 1, linearizable get via replica 2");

    // 2. A stale version aborts with the actual version; the right one commits.
    let first = one
        .commit(&submit_request(2, vec![put("k2", b"a", None)]))
        .await;
    let second = one
        .commit(&submit_request(
            3,
            vec![put("k2", b"b", Some(version(&first)))],
        ))
        .await;
    assert_ne!(first, second);
    let aborted = one
        .abort(&submit_request(
            4,
            vec![put("k2", b"c", Some(version(&first)))],
        ))
        .await;
    assert_eq!(aborted.failed_op, 0);
    assert_eq!(
        reason(&aborted),
        &pb::abort_reason::Reason::VersionMismatch(pb::VersionMismatch {
            actual: Some(second)
        })
    );
    let third = one
        .commit(&submit_request(
            5,
            vec![put("k2", b"c", Some(version(&second)))],
        ))
        .await;
    assert_eq!(two.found("k2").await.unwrap().version, Some(third));
    say(
        2,
        "conditional put: stale VersionEq aborts, current commits",
    );

    // 3. NotExists on an existing key and Check Exists on a missing key.
    let aborted = one
        .abort(&submit_request(
            6,
            vec![put("k2", b"x", Some(not_exists()))],
        ))
        .await;
    assert_eq!(
        reason(&aborted),
        &pb::abort_reason::Reason::KeyExists(pb::KeyExists {})
    );
    let aborted = one
        .abort(&submit_request(
            7,
            vec![put("k3", b"x", None), check("missing", exists())],
        ))
        .await;
    assert_eq!(aborted.failed_op, 1);
    assert_eq!(
        reason(&aborted),
        &pb::abort_reason::Reason::KeyMissing(pb::KeyMissing {})
    );
    assert_eq!(one.found("k3").await, None);
    say(3, "KeyExists and KeyMissing; an aborted txn writes nothing");

    // 4. The same request sent to both replicas is applied once.
    let retry = submit_request(8, vec![put("k4", b"once", None)]);
    let first = one.submit(&retry).await.unwrap();
    let second = two.submit(&retry).await.unwrap();
    assert_eq!(first, second);
    let pb::submit_response::Outcome::Committed(c) = first else {
        panic!("{first:?}");
    };
    assert_eq!(one.found("k4").await.unwrap().version, c.version);
    assert_eq!(two.found("k4").await.unwrap().version, c.version);
    say(
        4,
        "retry with the same txn_id on both replicas, applied once",
    );

    // 5. Read modes on replica 2.
    let stale = two
        .get(
            "k1",
            level(pb::read_consistency::Level::Stale(pb::Stale {})),
        )
        .await;
    println!("  stale read at {}", stale.at);
    let v5 = one
        .commit(&submit_request(9, vec![put("k5", b"five", None)]))
        .await;
    let at_least = two
        .get("k5", level(pb::read_consistency::Level::AtLeast(v5.pos)))
        .await;
    assert!(at_least.at > v5.pos);
    assert_eq!(at_least.state.unwrap().found.unwrap().value, b"five");
    let linear = two.get("k5", linearizable()).await;
    assert!(linear.at > v5.pos);
    let many = two
        .kv
        .transact_get(pb::TransactGetRequest {
            keys: ["k1", "k2", "missing", "k5"]
                .map(|k| k.as_bytes().to_vec())
                .to_vec(),
            consistency: Some(linearizable()),
        })
        .await
        .unwrap()
        .into_inner();
    assert!(many.at > v5.pos);
    let present: Vec<bool> = many.states.iter().map(|s| s.found.is_some()).collect();
    assert_eq!(present, [true, true, false, true]);
    say(
        5,
        "stale, linearizable, at_least and transact_get on replica 2",
    );

    // 6. Extend the chain; writes after it commit and both replicas read them.
    assert_eq!(
        one.extend(1, &tables.backend, &tables.b).await,
        pb::extend_response::Result::Extended(pb::ChainVersion { chain_version: 2 })
    );
    assert_eq!(
        one.extend(1, &tables.backend, &tables.b).await,
        pb::extend_response::Result::AlreadyExtended(pb::ChainVersion { chain_version: 2 })
    );
    assert_eq!(
        one.extend(1, &tables.backend, &tables.a).await,
        pb::extend_response::Result::Diverged(pb::ChainVersion { chain_version: 2 })
    );
    let v6 = one
        .commit(&submit_request(10, vec![put("k6", b"after", None)]))
        .await;
    let v7 = two
        .commit(&submit_request(11, vec![put("k7", b"after-2", None)]))
        .await;
    for node in [&mut one, &mut two] {
        assert_eq!(node.found("k6").await.unwrap().version, Some(v6));
        assert_eq!(node.found("k7").await.unwrap().version, Some(v7));
        assert_eq!(node.found("k1").await.unwrap().value, b"v1");
    }
    say(
        6,
        "extend: Extended, AlreadyExtended, Diverged; writes after it commit",
    );

    // 7. An extend whose loglet this process cannot serve or read is refused before anything
    // is written: the chain does not move, and the next valid extend is the next version.
    let status = one
        .try_extend(2, other_backend(&tables.backend))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument, "{status:?}");
    let status = one
        .try_extend(2, missing_storage(&tables.backend, "two"))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::FailedPrecondition, "{status:?}");
    let v8 = one
        .commit(&submit_request(13, vec![put("k9", b"still-open", None)]))
        .await;
    let v9 = two
        .commit(&submit_request(14, vec![put("k10", b"still-open-2", None)]))
        .await;
    for node in [&mut one, &mut two] {
        assert_eq!(node.found("k9").await.unwrap().version, Some(v8));
        assert_eq!(node.found("k10").await.unwrap().version, Some(v9));
    }
    assert_eq!(
        one.extend(2, &tables.backend, &tables.c).await,
        pb::extend_response::Result::Extended(pb::ChainVersion { chain_version: 3 })
    );
    say(
        7,
        "extend to another backend: INVALID_ARGUMENT; to missing storage: FAILED_PRECONDITION; nothing written",
    );

    // 8. A fresh replica on the same tables replays the whole log.
    two.running.stop().await;
    let mut three = node(&tables).await;
    for (key, value) in [
        ("k1", &b"v1"[..]),
        ("k2", b"c"),
        ("k4", b"once"),
        ("k6", b"after"),
        ("k7", b"after-2"),
    ] {
        assert_eq!(three.found(key).await.unwrap().value, value, "{key}");
    }
    assert_eq!(three.found("k3").await, None);
    say(8, "restart: a new replica replays the log");

    // 9. Bad input is INVALID_ARGUMENT.
    let short_id = pb::SubmitRequest {
        txn_id: vec![1; 15],
        ops: vec![put("k8", b"x", None)],
    };
    let status = three.kv.submit(short_id).await.unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    let big = vec![0_u8; 64 * 1024 + 1];
    let status = three
        .kv
        .submit(submit_request(12, vec![put("k8", &big, None)]))
        .await
        .unwrap_err();
    assert_eq!(status.code(), Code::InvalidArgument);
    say(9, "15-byte txn_id and 64 KiB + 1 value: INVALID_ARGUMENT");

    one.running.stop().await;
    three.running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_over_dynamodb() {
    let Ok(url) = std::env::var("DYNAMO_ENDPOINT") else {
        println!("skipped in_process_over_dynamodb: DYNAMO_ENDPOINT is not set");
        return;
    };
    in_process(dynamo_tables(&url, "inp-dyn").await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_over_postgres() {
    let Ok(url) = std::env::var("POSTGRES_URL") else {
        println!("skipped in_process_over_postgres: POSTGRES_URL is not set");
        return;
    };
    in_process(postgres_tables(&url, "inp-pg").await).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn in_process_over_s3() {
    let Ok(url) = std::env::var("S3_ENDPOINT") else {
        println!("skipped in_process_over_s3: S3_ENDPOINT is not set");
        return;
    };
    in_process(s3_tables(&url, "inp-s3").await).await;
}

async fn in_process(tables: Tables) {
    let mut node = in_process_node(&tables).await;

    let version = node
        .commit(&submit_request(1, vec![put("k1", b"v1", None)]))
        .await;
    let found = node.found("k1").await.unwrap();
    assert_eq!(found.value, b"v1");
    assert_eq!(found.version, Some(version));
    say(1, "in-process put and linearizable get");

    assert_eq!(
        node.extend(1, &tables.backend, &tables.b).await,
        pb::extend_response::Result::Extended(pb::ChainVersion { chain_version: 2 })
    );
    say(2, "in-process admin extend");

    node.running.stop().await;
}
