//! A TLS listener that asks for no client certificate: what a client gets over TLS, and what a
//! plaintext client gets. Every case fails on a target that has no TLS endpoint.

use std::{io, time::Duration};

use bytes::Bytes;
use mds_kafka_conformance::{Case, Client, Ctx, Failure, TlsEndpoint, case};
use mds_kafka_protocol::{
    ErrorCode,
    record::{Record, deflated, inflated},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

use crate::api_versions::advertised_keys;
use crate::common::{
    connect, create_topic, expect_code, expect_eq, metadata, missing, now_ms, produce, topic_id,
};
use crate::fetch::{Ask, fetch};
use crate::until;

/// An ApiVersions request, version 0, correlation id 7, client id "c".
const API_VERSIONS: [u8; 15] = [0, 0, 0, 11, 0, 18, 0, 0, 0, 0, 0, 7, 0, 1, b'c'];
/// The first byte of a TLS alert record. An answer of Kafka starts with its size, so with 0.
const TLS_ALERT: u8 = 0x15;
const VALUES: [&str; 3] = ["first", "second", "third"];

pub fn cases() -> Vec<Case> {
    vec![
        case!(
            "tls::api_versions_after_the_handshake",
            api_versions_after_the_handshake
        ),
        case!(
            "tls::a_plaintext_request_gets_no_answer_and_the_connection_closes",
            plaintext_is_closed
        ),
        case!(
            "tls::produce_then_fetch_returns_the_same_records",
            produce_then_fetch
        ),
        case!(
            "tls::metadata_names_a_broker_that_serves_tls",
            metadata_names_a_tls_broker
        ),
    ]
}

fn endpoint(ctx: &Ctx) -> Result<&TlsEndpoint, Failure> {
    ctx.target
        .tls
        .as_ref()
        .map_err(|why| Failure::new("TLS endpoint", "a TLS endpoint", why))
}

async fn connect_tls(endpoint: &TlsEndpoint) -> Result<Client, Failure> {
    Client::connect_tls(endpoint).await.map_err(|e| {
        Failure::new(
            "TLS connect",
            format!("a TLS connection to {}", endpoint.bootstrap),
            e.to_string(),
        )
    })
}

async fn api_versions_after_the_handshake(ctx: Ctx) -> Result<(), Failure> {
    let mut over_tls = connect_tls(endpoint(&ctx)?).await?;
    let mut plaintext = connect(&ctx).await?;
    let expected = advertised_keys(&mut plaintext, "ApiVersions in plaintext", 3).await?;
    let actual = advertised_keys(&mut over_tls, "ApiVersions over TLS", 3).await?;
    expect_eq("the same ranges", expected, actual)
}

/// Sends `request` in plaintext to `address` and returns what comes back until the broker closes.
async fn until_closed(address: &str, request: &[u8]) -> io::Result<Vec<u8>> {
    let mut stream = TcpStream::connect(address).await?;
    stream.write_all(request).await?;
    let mut got = Vec::new();
    match stream.read_to_end(&mut got).await {
        Err(e) if e.kind() != io::ErrorKind::ConnectionReset => Err(e),
        _ => Ok(got),
    }
}

async fn plaintext_is_closed(ctx: Ctx) -> Result<(), Failure> {
    let step = "a plaintext ApiVersions";
    let address = &endpoint(&ctx)?.bootstrap;
    let closed = timeout(
        Duration::from_secs(10),
        until_closed(address, &API_VERSIONS),
    );
    let got = closed
        .await
        .map_err(|_| Failure::new(step, "a close within 10 s", "still open"))?
        .map_err(|e| Failure::new(step, "a close", e.to_string()))?;
    if got.first().is_some_and(|&byte| byte != TLS_ALERT) {
        return Err(Failure::new(step, "nothing or a TLS alert", got));
    }
    Ok(())
}

async fn produce_then_fetch(mut ctx: Ctx) -> Result<(), Failure> {
    let mut client = connect_tls(endpoint(&ctx)?).await?;
    let topic = ctx.names.topic("tls");
    create_topic(&mut client, "create", &topic, 1).await?;
    let records = three_records()?;
    let answer = produce(&mut client, "produce", 11, (&topic, 0), -1, &records).await?;
    expect_code("produce", ErrorCode::None, answer.error_code)?;
    let id = topic_id(&mut client, "topic id", &topic).await?;
    let ask = Ask {
        partitions: &[(0, 0)],
        max_wait_ms: 500,
        max_bytes: 1_048_576,
    };
    let mut fetched;
    until!("fetch", {
        let answer = fetch(&mut client, "fetch", 17, (&topic, id), &ask).await?;
        let partition = answer
            .into_iter()
            .next()
            .ok_or_else(|| missing("fetch", "a partition answer"))?;
        expect_code("fetch", ErrorCode::None, partition.error_code)?;
        fetched = partition
            .records
            .map_or_else(Vec::new, |frame| frame.batches);
        !fetched.is_empty()
    });
    let mut got = Vec::new();
    for batch in fetched {
        let base = batch.base_offset;
        let batch = inflated::Batch::try_from(batch)
            .map_err(|e| Failure::new("fetch", "records that can be read", e.to_string()))?;
        for record in batch.records {
            got.push((base + i64::from(record.offset_delta), record.value));
        }
    }
    let sent: Vec<_> = (0..)
        .zip(VALUES)
        .map(|(offset, value)| (offset, Some(Bytes::from_static(value.as_bytes()))))
        .collect();
    expect_eq("the records", sent, got)
}

/// A batch of one record for each of [`VALUES`], from no producer id.
fn three_records() -> Result<deflated::Batch, Failure> {
    let now = now_ms();
    let mut builder = inflated::Batch::builder()
        .producer_id(-1)
        .producer_epoch(-1)
        .base_sequence(-1)
        .base_timestamp(now)
        .max_timestamp(now)
        .last_offset_delta(2);
    for (offset, value) in (0..).zip(VALUES) {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset)
                .value(Some(Bytes::from_static(value.as_bytes()))),
        );
    }
    builder
        .build()
        .and_then(deflated::Batch::try_from)
        .map_err(|e| Failure::new("produce", "a record batch", e.to_string()))
}

async fn metadata_names_a_tls_broker(ctx: Ctx) -> Result<(), Failure> {
    let first = endpoint(&ctx)?;
    let mut client = connect_tls(first).await?;
    let answer = metadata(&mut client, "Metadata", 12, &[], false).await?;
    let broker = answer
        .brokers
        .and_then(|brokers| brokers.into_iter().next())
        .ok_or_else(|| missing("Metadata", "a broker"))?;
    let named = TlsEndpoint {
        bootstrap: format!("{}:{}", broker.host, broker.port),
        ca: first.ca.clone(),
    };
    let mut client = connect_tls(&named).await?;
    advertised_keys(&mut client, "ApiVersions of the named broker", 3).await?;
    Ok(())
}
