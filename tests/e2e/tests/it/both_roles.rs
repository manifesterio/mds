//! One process with both roles on a real pulicat backend, started twice on the same tables: a
//! clean stop removes the broker's registration, so the restart registers at once.
use crate::common::{self, Backend};
use manifester::{Config, start};
use std::time::{Duration, Instant};

async fn both_roles(backend: Backend, test: &str) {
    let Some(vars) = common::pulicat_variables(backend, test, "both").await else {
        return;
    };
    let config = || Config::from_lookup(common::lookup(&vars, &[])).unwrap();
    let running = start(config()).await.unwrap();
    let Some(kafka) = running.kafka_addr() else {
        panic!("the process runs both roles but no broker");
    };
    assert_eq!(common::api_versions(kafka).await.unwrap(), common::served());
    common::until_described(kafka, &[0], Duration::from_secs(5)).await;
    let cluster = running.cluster().cloned();
    running.stop().await;

    let restarted = Instant::now();
    let running = start(config()).await.unwrap();
    assert_eq!(
        running.cluster(),
        cluster.as_ref(),
        "the cluster record after a restart"
    );
    let Some(kafka) = running.kafka_addr() else {
        panic!("the restarted process runs no broker");
    };
    common::until_described(kafka, &[0], Duration::from_secs(5)).await;
    assert!(
        restarted.elapsed() < Duration::from_secs(5),
        "the restart answered with itself after {:?}",
        restarted.elapsed()
    );
    assert_eq!(common::api_versions(kafka).await.unwrap(), common::served());
    running.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_roles_on_postgres() {
    both_roles(Backend::Postgres, "both_roles_on_postgres").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_roles_on_dynamo() {
    both_roles(Backend::Dynamo, "both_roles_on_dynamo").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn both_roles_on_s3() {
    both_roles(Backend::S3, "both_roles_on_s3").await;
}
