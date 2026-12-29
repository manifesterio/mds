//! Helpers shared by the test files: unique table names, the guard that a table must not exist
//! yet, the environment of a process that runs pulicat on a real backend, and an `ApiVersions` call
//! over TCP. Every helper panics on a failure; they are for tests.
#![allow(
    clippy::missing_errors_doc,
    clippy::missing_panics_doc,
    clippy::must_use_candidate
)]
use mds_kafka_broker_core::advertised::advertised;
use mds_kafka_conformance::{Client, ClientError};
use mds_kafka_protocol::{ApiVersionsRequest, DescribeClusterRequest, FindCoordinatorRequest};
use pulicat_adapters::{
    DynamoEndpoint, PostgresEndpoint, PostgresTls, S3Endpoint, S3Store, StaticCredentials, connect,
    connect_postgres, connect_s3, create_postgres_tables, create_table,
};
use pulicat_core::{BucketName, CasStore, KeyPrefix, TableName, VirtualTableId, chain_key};
use std::net::SocketAddr;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

static NEXT: AtomicU64 = AtomicU64::new(0);

/// The pulicat backends a test can run on.
#[derive(Clone, Copy, Debug)]
pub enum Backend {
    Postgres,
    Dynamo,
    S3,
}

impl Backend {
    fn short(self) -> &'static str {
        match self {
            Self::Postgres => "pg",
            Self::Dynamo => "dy",
            Self::S3 => "s3",
        }
    }

    fn variable(self) -> &'static str {
        match self {
            Self::Postgres => "POSTGRES_URL",
            Self::Dynamo => "DYNAMO_ENDPOINT",
            Self::S3 => "S3_ENDPOINT",
        }
    }
}

/// A table name no other test, process or earlier run will produce: the test's tag, the role of
/// the table, the process id, a per-process counter and the clock. Short enough for both backends
/// (the longest backend limit is 58 bytes for `PostgreSQL`).
#[track_caller]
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
async fn existing_dynamo_table(
    client: &pulicat_adapters::DynamoClient,
    table: &TableName,
) -> Option<String> {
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
async fn existing_postgres_table(url: &str, table: &TableName) -> Option<String> {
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
async fn existing_s3_prefix(
    endpoint: &S3Endpoint,
    bucket: &BucketName,
    prefix: &TableName,
    virtual_table: &str,
) -> Option<String> {
    let store = S3Store::new(
        connect_s3(endpoint, bucket).unwrap(),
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
fn must_not_exist(existing: Option<String>, table: &TableName) {
    if let Some(name) = existing {
        panic!("table {name:?} (of {table:?}) already exists before the test created it");
    }
}

/// The environment of a process on `backend`: the `PULICAT_*` variables of the `cluster` table and
/// the `PULICAT_GROUPS_*` ones of the `groups` table, with fresh tables created for both, and every
/// listener on a free localhost port. `None`, after
/// saying so, when the backend is not configured. Panics if a table of the same name exists.
pub async fn pulicat_variables(
    backend: Backend,
    test: &str,
    tag: &str,
) -> Option<Vec<(String, String)>> {
    let Ok(url) = std::env::var(backend.variable()) else {
        println!("skipped {test}: {} is not set", backend.variable());
        return None;
    };
    let tag = format!("{tag}-{}", backend.short());
    let meta = unique_table(&tag, "meta");
    let loglet = unique_table(&tag, "loglet");
    let groups_meta = unique_table(&tag, "gmeta");
    let groups_loglet = unique_table(&tag, "gloglet");
    let mut vars = vec![
        ("PULICAT_META_TABLE", meta.as_str().to_owned()),
        ("PULICAT_LOGLET_TABLE", loglet.as_str().to_owned()),
        ("PULICAT_LISTEN", "127.0.0.1:0".to_owned()),
        ("PULICAT_ADMIN_LISTEN", "127.0.0.1:0".to_owned()),
        ("PULICAT_GROUPS_META_TABLE", groups_meta.as_str().to_owned()),
        (
            "PULICAT_GROUPS_LOGLET_TABLE",
            groups_loglet.as_str().to_owned(),
        ),
        ("PULICAT_GROUPS_LISTEN", "127.0.0.1:0".to_owned()),
        ("PULICAT_GROUPS_ADMIN_LISTEN", "127.0.0.1:0".to_owned()),
        ("MDS_KAFKA_LISTEN", "127.0.0.1:0".to_owned()),
    ];
    vars.extend(bucket_variables());
    match backend {
        Backend::Postgres => {
            let client = connect_postgres(&PostgresEndpoint {
                url: url.clone(),
                request_timeout: Duration::from_secs(10),
                max_connections: 4,
                tls: PostgresTls::Off,
            })
            .unwrap();
            for table in [&meta, &loglet, &groups_meta, &groups_loglet] {
                must_not_exist(existing_postgres_table(&url, table).await, table);
                create_postgres_tables(&client, table).await.unwrap();
            }
            vars.push(("PULICAT_BACKEND", "postgres".to_owned()));
            vars.push(("PULICAT_POSTGRES_URL", url));
        }
        Backend::Dynamo => {
            let client = connect(&DynamoEndpoint {
                endpoint_url: Some(url.clone()),
                region: "us-east-1".to_owned(),
                request_timeout: Duration::from_secs(10),
                static_credentials: Some(StaticCredentials {
                    access_key: "test".to_owned(),
                    secret_key: "test".to_owned(),
                }),
            })
            .await;
            for table in [&meta, &loglet, &groups_meta, &groups_loglet] {
                must_not_exist(existing_dynamo_table(&client, table).await, table);
                create_table(&client, table).await.unwrap();
            }
            vars.push(("PULICAT_BACKEND", "dynamo".to_owned()));
            vars.push(("PULICAT_DYNAMO_ENDPOINT", url));
            vars.push(("PULICAT_STATIC_ACCESS_KEY", "test".to_owned()));
            vars.push(("PULICAT_STATIC_SECRET_KEY", "test".to_owned()));
        }
        Backend::S3 => {
            let bucket = std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned());
            let endpoint = s3(url.clone());
            let bucket_name = BucketName::try_from(bucket.clone()).unwrap();
            let prefixes = [
                (&meta, "cluster"),
                (&loglet, "cluster"),
                (&groups_meta, "groups"),
                (&groups_loglet, "groups"),
            ];
            for (prefix, virtual_table) in prefixes {
                let existing =
                    existing_s3_prefix(&endpoint, &bucket_name, prefix, virtual_table).await;
                must_not_exist(existing, prefix);
            }
            vars.push(("PULICAT_BACKEND", "s3".to_owned()));
            vars.push(("PULICAT_S3_ENDPOINT", url));
            vars.push(("PULICAT_S3_BUCKET", bucket));
            vars.push(("PULICAT_STATIC_ACCESS_KEY", "dummy".to_owned()));
            vars.push(("PULICAT_STATIC_SECRET_KEY", "dummysecret".to_owned()));
        }
    }
    Some(
        vars.into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect(),
    )
}

/// The S3 server at `url`, reached as the tests reach it.
pub fn s3(url: String) -> S3Endpoint {
    S3Endpoint {
        endpoint_url: Some(url),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "dummy".to_owned(),
            secret_key: "dummysecret".to_owned(),
        }),
    }
}

/// The broker's bucket: `S3_BUCKET` (default `pulicat`) at `S3_ENDPOINT`, or, when that is not
/// set, an address nobody serves, which only a produce would reach.
pub fn bucket_variables() -> Vec<(&'static str, String)> {
    let endpoint = std::env::var("S3_ENDPOINT").unwrap_or_else(|_| "http://127.0.0.1:9".to_owned());
    let bucket = std::env::var("S3_BUCKET").unwrap_or_else(|_| "pulicat".to_owned());
    vec![
        ("MDS_S3_BUCKET", bucket),
        ("MDS_S3_ENDPOINT", endpoint),
        ("MDS_STATIC_ACCESS_KEY", "dummy".to_owned()),
        ("MDS_STATIC_SECRET_KEY", "dummysecret".to_owned()),
    ]
}

/// A lookup over `vars` followed by `extra`; `extra` wins.
pub fn lookup(
    vars: &[(String, String)],
    extra: &[(&str, &str)],
) -> impl Fn(&str) -> Option<String> + use<> {
    let mut all: Vec<(String, String)> = vars.to_vec();
    all.extend(
        extra
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
    );
    move |name| {
        all.iter()
            .rev()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.clone())
    }
}

/// The keys and ranges the broker at `addr` advertises, asked with `ApiVersions` v3 over TCP.
pub async fn api_versions(addr: SocketAddr) -> Result<Vec<(i16, i16, i16)>, ClientError> {
    let mut client = Client::connect(&addr.to_string()).await?;
    let mut request = ApiVersionsRequest::default();
    request.client_software_name = Some("e2e".to_owned());
    request.client_software_version = Some("1".to_owned());
    let answer = client.call(3, request).await?;
    let keys = answer.api_keys.unwrap_or_default();
    Ok(keys
        .iter()
        .map(|k| (k.api_key, k.min_version, k.max_version))
        .collect())
}

/// What a broker advertises: the served rows of the APIs table.
pub fn served() -> Vec<(i16, i16, i16)> {
    advertised().map(|(key, v)| (key, v.min, v.max)).collect()
}

/// The node ids the broker at `addr` lists in `DescribeCluster` v1, sorted.
pub async fn described(addr: SocketAddr) -> Result<Vec<i32>, ClientError> {
    let mut client = Client::connect(&addr.to_string()).await?;
    let answer = client
        .call(1, DescribeClusterRequest::default().endpoint_type(Some(1)))
        .await?;
    let mut nodes: Vec<i32> = answer
        .brokers
        .unwrap_or_default()
        .iter()
        .map(|b| b.broker_id)
        .collect();
    nodes.sort_unstable();
    Ok(nodes)
}

/// Asks the broker at `addr` every quarter second until it lists exactly `nodes`, and returns how
/// long that took. Panics, with the last answer, when it has not after `within`.
pub async fn until_described(addr: SocketAddr, nodes: &[i32], within: Duration) -> Duration {
    let started = Instant::now();
    loop {
        let answer = described(addr).await;
        if answer.as_ref().is_ok_and(|found| found == nodes) {
            return started.elapsed();
        }
        assert!(
            started.elapsed() < within,
            "the broker at {addr} lists {answer:?} after {:?}, expected {nodes:?}",
            started.elapsed()
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

/// The node the broker at `addr` names as the coordinator of each group, in one `FindCoordinator`
/// v4. Panics when a group is answered with an error.
pub async fn owners(addr: SocketAddr, groups: &[String]) -> Vec<i32> {
    let mut client = Client::connect(&addr.to_string()).await.unwrap();
    let request = FindCoordinatorRequest::default()
        .key_type(Some(0))
        .coordinator_keys(Some(groups.to_vec()));
    let answer = client.call(4, request).await.unwrap();
    let coordinators = answer.coordinators.unwrap_or_default();
    let keys: Vec<&str> = coordinators.iter().map(|c| c.key.as_str()).collect();
    assert_eq!(keys, groups, "the keys answered by {addr}");
    for coordinator in &coordinators {
        assert_eq!(coordinator.error_code, 0, "{coordinator:?} from {addr}");
    }
    coordinators.iter().map(|c| c.node_id).collect()
}
