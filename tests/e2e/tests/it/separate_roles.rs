//! The pulicat role and the brokers started apart, each broker reaching pulicat by address: two
//! brokers that see each other, a broker restarted while pulicat runs on, and a broker that dies
//! without deregistering.
use crate::common::{self, Backend};
use manifester::{Config, Running, start};
use std::time::{Duration, Instant};

/// Where the pulicat servers of `cluster` and of `groups` are.
type Addresses = (String, String);

/// A broker-only configuration of node `node` that reaches the pulicat servers at `addresses`.
fn broker_only((cluster, groups): &Addresses, node: &str) -> Config {
    let vars = [
        ("MANIFESTER_ROLES", "broker"),
        ("MDS_CLUSTER_ADDR", cluster.as_str()),
        ("MDS_GROUPS_ADDR", groups.as_str()),
        ("MDS_KAFKA_LISTEN", "127.0.0.1:0"),
        ("MDS_BROKER_ID", node),
    ];
    let bucket = common::bucket_variables();
    let bucket: Vec<(String, String)> =
        bucket.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    Config::from_lookup(common::lookup(&bucket, &vars)).unwrap()
}

/// A pulicat-only process on `backend`, and the addresses of its servers.
async fn pulicat_only(backend: Backend, test: &str, tag: &str) -> Option<(Running, Addresses)> {
    let vars = common::pulicat_variables(backend, test, tag).await?;
    let roles = [("MANIFESTER_ROLES", "pulicat")];
    let pulicat = start(Config::from_lookup(common::lookup(&vars, &roles)).unwrap()).await;
    let pulicat = pulicat.unwrap();
    assert_eq!(
        pulicat.kafka_addr(),
        None,
        "a pulicat-only process runs a broker"
    );
    let address = |table| match pulicat.pulicat_addr(table) {
        Some(bound) => bound.client_addr.to_string(),
        None => panic!("the pulicat-only process does not serve the {table} table"),
    };
    let addresses = (address("cluster"), address("groups"));
    Some((pulicat, addresses))
}

#[track_caller]
fn kafka(running: &Running) -> std::net::SocketAddr {
    running
        .kafka_addr()
        .unwrap_or_else(|| panic!("a broker-only process runs no broker"))
}

async fn separate_roles(backend: Backend, test: &str) {
    let Some((pulicat, addresses)) = pulicat_only(backend, test, "sep").await else {
        return;
    };
    let broker = start(broker_only(&addresses, "0")).await.unwrap();
    assert!(
        broker.pulicat_addr("cluster").is_none(),
        "a broker-only process runs pulicat"
    );
    assert_eq!(
        common::api_versions(kafka(&broker)).await.unwrap(),
        common::served()
    );
    let other = start(broker_only(&addresses, "1")).await.unwrap();
    for running in [&broker, &other] {
        common::until_described(kafka(running), &[0, 1], Duration::from_secs(5)).await;
    }
    let groups: Vec<String> = (0..50).map(|n| format!("group-{n}")).collect();
    let owners = common::owners(kafka(&broker), &groups).await;
    assert_eq!(
        common::owners(kafka(&other), &groups).await,
        owners,
        "the owners named by node 1 against those named by node 0"
    );
    assert!(
        owners.contains(&0) && owners.contains(&1),
        "50 groups all owned by one node: {owners:?}"
    );
    other.stop().await;
    let cluster = broker.cluster().cloned();
    broker.stop().await;

    let broker = start(broker_only(&addresses, "0")).await.unwrap();
    assert_eq!(
        broker.cluster(),
        cluster.as_ref(),
        "the cluster record after a restart"
    );
    assert_eq!(
        common::api_versions(kafka(&broker)).await.unwrap(),
        common::served()
    );
    broker.stop().await;
    pulicat.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn separate_roles_on_postgres() {
    separate_roles(Backend::Postgres, "separate_roles_on_postgres").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn separate_roles_on_dynamo() {
    separate_roles(Backend::Dynamo, "separate_roles_on_dynamo").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn separate_roles_on_s3() {
    separate_roles(Backend::S3, "separate_roles_on_s3").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_broker_whose_pulicat_answers_nothing_fails_to_start() {
    // Connections reach the listen queue but are never accepted, so nothing ever answers.
    let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = silent.local_addr().unwrap().to_string();
    let mut config = broker_only(&(address.clone(), address.clone()), "0");
    let Some(role) = config.broker.as_mut() else {
        panic!("a broker-only configuration has no broker");
    };
    role.broker.ready_timeout = Duration::from_secs(2);
    let error = start(config).await.unwrap_err().to_string();
    assert!(
        error.contains(&address),
        "the error does not name {address}: {error}"
    );
    assert!(error.contains("did not answer"), "{error}");
}

/// One backend is enough: the time a dead broker takes to drop out comes from the brokers'
/// heartbeats, not from the store.
#[tokio::test(flavor = "multi_thread")]
async fn a_broker_that_dies_without_deregistering_drops_out_after_9_s() {
    let test = "a_broker_that_dies_without_deregistering_drops_out_after_9_s";
    let Some((pulicat, addresses)) = pulicat_only(Backend::Postgres, test, "dead").await else {
        return;
    };
    let survivor = start(broker_only(&addresses, "0")).await.unwrap();
    // The doomed broker runs on a runtime of its own: shutting that runtime down ends every task
    // of the broker at once, as a crash would, so it never deregisters.
    let config = broker_only(&addresses, "1");
    let (runtime, doomed) = std::thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let doomed = runtime.block_on(start(config)).unwrap();
        (runtime, doomed)
    })
    .join()
    .unwrap();
    common::until_described(kafka(&survivor), &[0, 1], Duration::from_secs(5)).await;
    let died = Instant::now();
    runtime.shutdown_background();
    drop(doomed);
    common::until_described(kafka(&survivor), &[0], Duration::from_secs(15)).await;
    let gone = died.elapsed();
    assert!(
        (Duration::from_secs(6)..=Duration::from_secs(14)).contains(&gone),
        "the dead broker dropped out after {gone:?}"
    );
    survivor.stop().await;
    pulicat.stop().await;
}
