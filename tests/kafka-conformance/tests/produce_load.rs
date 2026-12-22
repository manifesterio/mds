//! Measures produce on one broker: pulicat on in-memory stores, a bucket in memory whose puts take
//! a set time, and producers, idempotent and plain, each on its own connection with 5 requests in
//! flight, as fast as the broker answers. Each scenario prints files committed and MB stored a
//! second, the p50 and p99 of a produce, the most request bytes held against the gate's limit,
//! and the process's resident memory at its highest above where it started. Run each scenario in
//! a process of its own, so that the memory of one does not hide that of the next:
//!
//!     for s in put_20_ms put_1_s puts_fail; do cargo test --release -p mds-kafka-conformance \
//!         --test produce_load -- --ignored --nocapture --exact $s; done
//!
//! `LOAD_SECONDS` (30), `LOAD_PRODUCERS` (64, half of them idempotent) and `LOAD_LIMIT_MIB` (16,
//! the gate's limit) change the run.
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

mod load;

use bytes::Bytes;
use load::{Cluster, SlowBucket, create_topic, metrics, read_answer, resident, setting, value};
use mds_kafka_conformance::Client;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{
    ApiKey, Frame, Header, InitProducerIdRequest, InitProducerIdResponse, ProduceRequest,
    ProduceResponse,
};
use metrics_exporter_prometheus::PrometheusHandle;
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::{Instant, sleep};

/// The partitions of the topic produced to.
const PARTITIONS: i32 = 32;

/// The partitions of one request, each with one batch.
const PER_REQUEST: i32 = 4;

/// The records of a batch and the bytes of each record's value.
const RECORDS: i32 = 16;
const RECORD_BYTES: usize = 1024;

/// The requests a producer has in flight, as Kafka clients allow.
const IN_FLIGHT: usize = 5;

/// The numbers of one scenario.
#[derive(Debug, Default)]
struct Measured {
    latencies: Vec<Duration>,
    acked_bytes: u64,
    refused: u64,
}

/// What a scenario sets.
#[derive(Clone, Copy, Debug)]
struct Scenario {
    name: &'static str,
    put: Duration,
    /// Puts fail for the first this long.
    failing_for: Duration,
    seconds: u64,
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn put_20_ms() {
    measure(Scenario {
        name: "put 20 ms",
        put: Duration::from_millis(20),
        failing_for: Duration::ZERO,
        seconds: setting("LOAD_SECONDS", 30),
    });
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn put_1_s() {
    measure(Scenario {
        name: "put 1 s",
        put: Duration::from_secs(1),
        failing_for: Duration::ZERO,
        seconds: setting("LOAD_SECONDS", 30),
    });
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn puts_fail() {
    measure(Scenario {
        name: "puts of 1 s fail for 20 s",
        put: Duration::from_secs(1),
        failing_for: Duration::from_secs(20),
        seconds: 20,
    });
}

/// Runs `scenario` on a runtime of its own and prints what it measured.
fn measure(scenario: Scenario) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(run(scenario, metrics()));
}

async fn run(scenario: Scenario, metrics: &PrometheusHandle) {
    let limit = usize::try_from(setting("LOAD_LIMIT_MIB", 16)).unwrap() * 1024 * 1024;
    let failing = !scenario.failing_for.is_zero();
    let bucket = SlowBucket::new(scenario.put, Duration::ZERO, failing);
    let cluster = Cluster::start(Arc::clone(&bucket)).await;
    let bootstrap = cluster.broker(0, |c| c.request_memory_bytes = limit).await;
    let mut admin = Client::connect(&bootstrap).await.unwrap();
    create_topic(&mut admin, "load", PARTITIONS).await;
    let (files_before, bytes_before) = (
        value(metrics, "kafka_files_committed_total"),
        value(metrics, "kafka_bytes_stored_total"),
    );
    let (rss_before, _) = resident();
    // Every connection is made before the load starts: a broker that is full accepts none.
    let mut streams = Vec::new();
    for _ in 0..setting("LOAD_PRODUCERS", 64) {
        let stream = TcpStream::connect(&bootstrap).await.unwrap();
        stream.set_nodelay(true).unwrap();
        streams.push(stream);
    }
    let started = Instant::now();
    let until = started + Duration::from_secs(scenario.seconds);
    let measured = Arc::new(Mutex::new(Measured::default()));
    let mut tasks = Vec::new();
    for (producer, stream) in (0..).zip(streams) {
        let measured = Arc::clone(&measured);
        let idempotent = producer % 2 == 0;
        tasks.push(tokio::spawn(async move {
            produce(stream, producer, idempotent, until, &measured).await;
        }));
    }
    let (mut most_held, mut most_rss, mut cpu) = (0.0_f64, rss_before, Vec::new());
    while Instant::now() < until {
        sleep(Duration::from_millis(100)).await;
        most_held = most_held.max(value(metrics, "kafka_request_bytes_held"));
        let (rss, used) = resident();
        most_rss = most_rss.max(rss);
        cpu.push(used);
        if !scenario.failing_for.is_zero() && started.elapsed() >= scenario.failing_for {
            bucket.failing.store(false, Ordering::SeqCst);
        }
    }
    for task in tasks {
        task.await.unwrap();
    }
    let elapsed = started.elapsed().as_secs_f64();
    let files = value(metrics, "kafka_files_committed_total") - files_before;
    let stored = value(metrics, "kafka_bytes_stored_total") - bytes_before;
    let mut measured = measured.lock().unwrap();
    measured.latencies.sort();
    let at = |q: f64| {
        let n = measured.latencies.len();
        let i = ((n as f64 * q) as usize).min(n.saturating_sub(1));
        measured.latencies.get(i).copied().unwrap_or_default()
    };
    println!(
        "{}: {:.1} files committed/s, {:.1} MB stored/s, {:.1} MB acked/s, produce p50 {:?} p99 {:?}, \
         {} partitions refused, held at most {:.1} MiB of {:.1} MiB, resident memory at most {:.1} MiB above {:.1} MiB, \
         CPU {:.0}% of a core on average",
        scenario.name,
        files / elapsed,
        stored / elapsed / 1e6,
        measured.acked_bytes as f64 / elapsed / 1e6,
        at(0.5),
        at(0.99),
        measured.refused,
        most_held / 1_048_576.0,
        limit as f64 / 1_048_576.0,
        (most_rss - rss_before) as f64 / 1_048_576.0,
        rss_before as f64 / 1_048_576.0,
        cpu.iter().sum::<f64>() / cpu.len().max(1) as f64,
    );
}

/// A producer id and epoch for an idempotent producer, asked on its connection.
async fn init_producer(read: &mut OwnedReadHalf, write: &mut OwnedWriteHalf) -> (i64, i16) {
    let mut request = InitProducerIdRequest::default();
    request.transactional_id = None;
    request.transaction_timeout_ms = 60_000;
    request.producer_id = Some(-1);
    request.producer_epoch = Some(-1);
    let header = Header::Request {
        api_key: InitProducerIdRequest::KEY,
        api_version: 4,
        correlation_id: 0,
        client_id: Some("load".to_owned()),
    };
    let frame = Frame::request(header, request.into()).unwrap();
    write.write_all(&frame).await.unwrap();
    let frame = read_answer(read, InitProducerIdResponse::KEY, 4)
        .await
        .unwrap();
    let Ok(answer) = InitProducerIdResponse::try_from(frame.body) else {
        panic!("not an InitProducerId answer");
    };
    assert_eq!(answer.error_code, 0);
    (answer.producer_id, answer.producer_epoch)
}

/// A batch of `RECORDS` records from `producer` at `epoch`, from `sequence`; -1 for a plain one.
fn batch((producer, epoch): (i64, i16), sequence: i32) -> deflated::Frame {
    let mut builder = inflated::Batch::builder()
        .producer_id(producer)
        .producer_epoch(epoch)
        .base_sequence(sequence)
        .last_offset_delta(RECORDS - 1);
    let value = Bytes::from(vec![b'x'; RECORD_BYTES]);
    for offset in 0..RECORDS {
        let record = Record::builder()
            .offset_delta(offset)
            .value(Some(value.clone()));
        builder = builder.record(record);
    }
    let batch = deflated::Batch::try_from(builder.build().unwrap()).unwrap();
    deflated::Frame {
        batches: vec![batch],
    }
}

/// Sends produces of producer `index` until `until`, `IN_FLIGHT` at a time, and records each
/// answer. An idempotent producer that is refused takes a new producer id once its requests in
/// flight are answered, and starts its sequences again.
async fn produce(
    stream: TcpStream,
    index: u64,
    idempotent: bool,
    until: Instant,
    measured: &Mutex<Measured>,
) {
    let (mut read, mut write) = stream.into_split();
    let plain = (-1, -1);
    let mut producer = if idempotent {
        init_producer(&mut read, &mut write).await
    } else {
        plain
    };
    let first = i32::try_from(index).unwrap() * PER_REQUEST % PARTITIONS;
    let partitions: Vec<i32> = (first..first + PER_REQUEST).collect();
    let mut sequences: HashMap<i32, i32> = HashMap::new();
    let mut in_flight: VecDeque<(Instant, u64)> = VecDeque::new();
    let mut renew = false;
    let mut correlation_id = 0;
    loop {
        while in_flight.len() < IN_FLIGHT && !renew && Instant::now() < until {
            let data = partitions.iter().map(|&p| {
                let sequence = if idempotent {
                    let next = sequences.entry(p).or_insert(0);
                    *next += RECORDS;
                    *next - RECORDS
                } else {
                    -1
                };
                let records = batch(producer, sequence);
                PartitionProduceData::default()
                    .index(p)
                    .records(Some(records))
            });
            let topic = TopicProduceData::default()
                .name("load".to_owned())
                .partition_data(Some(data.collect()));
            let mut request = ProduceRequest::default().topic_data(Some(vec![topic]));
            request.acks = -1;
            request.timeout_ms = 30_000;
            correlation_id += 1;
            let header = Header::Request {
                api_key: 0,
                api_version: 11,
                correlation_id,
                client_id: Some("load".to_owned()),
            };
            let frame = Frame::request(header, request.into()).unwrap();
            write.write_all(&frame).await.unwrap();
            in_flight.push_back((Instant::now(), frame.len() as u64));
        }
        let Some((sent, bytes)) = in_flight.pop_front() else {
            if renew {
                producer = init_producer(&mut read, &mut write).await;
                sequences.clear();
                renew = false;
                continue;
            }
            return;
        };
        let frame = read_answer(&mut read, ProduceResponse::KEY, 11)
            .await
            .unwrap();
        let Ok(answer) = ProduceResponse::try_from(frame.body) else {
            panic!("not a produce answer");
        };
        let codes: Vec<i16> = answer
            .responses
            .into_iter()
            .flatten()
            .flat_map(|t| t.partition_responses.into_iter().flatten())
            .map(|p| p.error_code)
            .collect();
        let refused = codes.iter().filter(|&&code| code != 0).count() as u64;
        let mut measured = measured.lock().unwrap();
        measured.latencies.push(sent.elapsed());
        measured.refused += refused;
        if refused == 0 {
            measured.acked_bytes += bytes;
        } else if idempotent {
            renew = true;
        }
    }
}
