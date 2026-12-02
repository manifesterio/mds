//! The controller and the broker started apart, the broker reaching the controller by address.
use crate::common::{self, Backend};
use manifester::{Config, start};

async fn separate_roles(backend: Backend, test: &str) {
    let Some(vars) = common::controller_variables(backend, test, "sep").await else {
        return;
    };
    let controller_config =
        Config::from_lookup(common::lookup(&vars, &[("MANIFESTER_ROLES", "controller")])).unwrap();
    let controller = start(controller_config).await.unwrap();
    let Some(addr) = controller.controller_addr() else {
        panic!("the controller-only process is not listening");
    };
    assert!(
        controller.broker().is_none(),
        "a controller-only process runs a broker"
    );

    let address = addr.to_string();
    let broker_config = Config::from_lookup(common::lookup(
        &[],
        &[
            ("MANIFESTER_ROLES", "broker"),
            ("MDS_CONTROLLER_ADDR", &address),
        ],
    ))
    .unwrap();
    let broker = start(broker_config).await.unwrap();
    assert!(
        broker.controller_addr().is_none(),
        "a broker-only process runs a controller"
    );
    let Some(running) = broker.broker() else {
        panic!("the broker-only process has no broker");
    };
    common::assert_registration_unimplemented(running.registration());

    broker.stop().await;
    controller.stop().await;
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
