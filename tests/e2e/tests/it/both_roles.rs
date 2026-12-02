//! One process with both roles on a real pulicat backend.
use crate::common::{self, Backend};
use manifester::{Config, start};

async fn both_roles(backend: Backend, test: &str) {
    let Some(vars) = common::controller_variables(backend, test, "both").await else {
        return;
    };
    let config = Config::from_lookup(common::lookup(&vars, &[])).unwrap();
    // `start` returns only after the controller saw pulicat answer over the in-process channel.
    let running = start(config).await.unwrap();
    assert!(
        running.controller_addr().is_some(),
        "the controller is not listening"
    );
    let Some(broker) = running.broker() else {
        panic!("the process runs both roles but has no broker");
    };
    common::assert_registration_unimplemented(broker.registration());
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
