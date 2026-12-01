//! A host that installs its own `tracing` subscriber receives the server's log events, each
//! inside the `pulicat` span with its `virtual_table`. The test runs only when `POSTGRES_URL` or
//! `DYNAMO_ENDPOINT` is set; otherwise it says so and passes. It is its own test binary because
//! the subscriber is installed globally.
mod common;

use pulicat_adapters::{
    DynamoEndpoint, PostgresEndpoint, PostgresTls, StaticCredentials, connect, connect_postgres,
    create_postgres_tables, create_table,
};
use pulicat_core::{TableName, VirtualTableId};
use pulicat_proto::in_process;
use pulicat_server::config::{BackendConfig, Config};
use pulicat_server::run::{Connections, serve};
use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing_subscriber::fmt::MakeWriter;

#[derive(Clone, Debug, Default)]
struct Sink(Arc<Mutex<Vec<u8>>>);

impl Write for Sink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> MakeWriter<'a> for Sink {
    type Writer = Sink;
    fn make_writer(&'a self) -> Sink {
        self.clone()
    }
}

/// Creates the three tables on whichever backend the environment names.
async fn backend() -> Option<(BackendConfig, [TableName; 2])> {
    let name = |n: &str| common::unique_table("logs", n);
    let tables = [name("meta"), name("loglet")];
    if let Ok(url) = std::env::var("POSTGRES_URL") {
        let endpoint = PostgresEndpoint {
            url,
            request_timeout: Duration::from_secs(10),
            max_connections: 4,
            tls: PostgresTls::Off,
        };
        let client = connect_postgres(&endpoint).unwrap();
        for table in &tables {
            common::must_not_exist(
                common::existing_postgres_table(&endpoint.url, table).await,
                table,
            );
            create_postgres_tables(&client, table).await.unwrap();
        }
        return Some((BackendConfig::Postgres(endpoint), tables));
    }
    let url = std::env::var("DYNAMO_ENDPOINT").ok()?;
    let endpoint = DynamoEndpoint {
        endpoint_url: Some(url),
        region: "us-east-1".to_owned(),
        request_timeout: Duration::from_secs(10),
        static_credentials: Some(StaticCredentials {
            access_key: "test".to_owned(),
            secret_key: "test".to_owned(),
        }),
    };
    let client = connect(&endpoint).await;
    for table in &tables {
        common::must_not_exist(common::existing_dynamo_table(&client, table).await, table);
        create_table(&client, table).await.unwrap();
    }
    Some((BackendConfig::Dynamo(endpoint), tables))
}

#[tokio::test(flavor = "multi_thread")]
async fn serving_events_carry_the_virtual_table() {
    let Some((backend, [meta, loglet])) = backend().await else {
        println!(
            "skipped serving_events_carry_the_virtual_table: neither POSTGRES_URL nor \
             DYNAMO_ENDPOINT is set"
        );
        return;
    };
    let sink = Sink::default();
    tracing_subscriber::fmt()
        .with_writer(sink.clone())
        .with_ansi(false)
        .init();

    let virtual_table = VirtualTableId::try_from("logs-test".to_owned()).unwrap();
    let config = Config::new(virtual_table, meta, loglet, backend);
    let (client, _kv) = in_process::pair();
    let (admin, _admin_channel) = in_process::pair();
    let running = serve(Connections { client, admin }, config).await.unwrap();
    running.stop().await;

    let output = String::from_utf8(sink.0.lock().unwrap().clone()).unwrap();
    for message in ["serving", "stopped"] {
        assert!(
            output
                .lines()
                .any(|l| l.contains(r#"virtual_table="logs-test""#) && l.ends_with(message)),
            "no {message:?} event inside the span in:\n{output}"
        );
    }
}
