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

use bytes::Bytes;
use futures::stream::BoxStream;
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_server::{config::BrokerConfig, env::Env as BrokerEnv, lifecycle, listener};
use mds_kafka_broker_storage::kv::Kv;
use mds_kafka_conformance::Client;
use mds_kafka_protocol::create_topics_request::CreatableTopic;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{
    ApiKey, CreateTopicsRequest, Frame, Header, InitProducerIdRequest, InitProducerIdResponse,
    ProduceRequest, ProduceResponse,
};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use pulicat_proto::v1::kv_client::KvClient;
use pulicat_server::config::{Config, Listen};
use pulicat_server::env::{DynStore, Env, Injected};
use pulicat_server::run::{Connections, Running, serve_with};
use pulicat_server_sim::SimStore;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::time::{Instant, sleep};
use tonic::transport::Endpoint;

/// The partitions of the topic produced to.
const PARTITIONS: i32 = 32;

/// The partitions of one request, each with one batch.
const PER_REQUEST: i32 = 4;

/// The records of a batch and the bytes of each record's value.
const RECORDS: i32 = 16;
const RECORD_BYTES: usize = 1024;

/// The requests a producer has in flight, as Kafka clients allow.
const IN_FLIGHT: usize = 5;

/// A bucket in memory whose puts take `put` and fail while `failing` is set.
#[derive(Debug)]
struct SlowBucket {
    objects: InMemory,
    put: Duration,
    failing: AtomicBool,
}

impl fmt::Display for SlowBucket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SlowBucket")
    }
}

#[async_trait::async_trait]
impl ObjectStore for SlowBucket {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        sleep(self.put).await;
        if self.failing.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "SlowBucket",
                source: "the bucket is failing".into(),
            });
        }
        self.objects.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        _: &Path,
        _: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        refused("written in parts")
    }

    async fn get_opts(
        &self,
        location: &Path,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        self.objects.get_opts(location, options).await
    }

    fn delete_stream(
        &self,
        _: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        refused("deleted")
    }

    fn list(&self, _: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        refused("listed")
    }

    async fn list_with_delimiter(&self, _: Option<&Path>) -> object_store::Result<ListResult> {
        refused("listed")
    }

    async fn copy_opts(
        &self,
        _: &Path,
        _: &Path,
        _: object_store::CopyOptions,
    ) -> object_store::Result<()> {
        refused("copied")
    }
}

fn refused<T>(what: &str) -> T {
    panic!("the files of a broker are never {what}")
}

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
    static METRICS: OnceLock<PrometheusHandle> = OnceLock::new();
    let metrics = METRICS.get_or_init(|| PrometheusBuilder::new().install_recorder().unwrap());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(run(scenario, metrics));
}

/// The value of `name` from the environment, else `default`.
fn setting(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |v| v.parse().unwrap())
}

/// The value of the metric `name` without labels, 0 when it was never recorded.
fn value(metrics: &PrometheusHandle, name: &str) -> f64 {
    let text = metrics.render();
    let found = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    found.map_or(0.0, |v| v.parse().unwrap())
}

/// The resident memory of this process, in bytes, and its CPU use, in percent of one core, as
/// `ps` reports them.
fn resident() -> (u64, f64) {
    let pid = std::process::id().to_string();
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=,%cpu=", "-p", &pid])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&out.stdout);
    let mut fields = text.split_whitespace();
    let rss: u64 = fields.next().unwrap().parse().unwrap();
    let cpu: f64 = fields.next().unwrap().replace(',', ".").parse().unwrap();
    (rss * 1024, cpu)
}

async fn run(scenario: Scenario, metrics: &PrometheusHandle) {
    let limit = usize::try_from(setting("LOAD_LIMIT_MIB", 16)).unwrap() * 1024 * 1024;
    let bucket = Arc::new(SlowBucket {
        objects: InMemory::new(),
        put: scenario.put,
        failing: AtomicBool::new(!scenario.failing_for.is_zero()),
    });
    let (bootstrap, _pulicat) = start(Arc::clone(&bucket) as Arc<dyn ObjectStore>, limit).await;
    let mut admin = Client::connect(&bootstrap).await.unwrap();
    create_topic(&mut admin).await;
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

/// Starts pulicat on in-memory stores and a broker on it with `limit` bytes of requests, both on
/// localhost; returns the broker's address, and pulicat, which runs until it is dropped.
async fn start(bucket: Arc<dyn ObjectStore>, limit: usize) -> (String, Running) {
    let config = Config::from_lookup(|name| match name {
        "PULICAT_VIRTUAL_TABLE" => Some("cluster".to_owned()),
        "PULICAT_META_TABLE" => Some("meta".to_owned()),
        "PULICAT_LOGLET_TABLE" => Some("loglet".to_owned()),
        _ => None,
    })
    .unwrap();
    let loglets = SimStore::new(1);
    let injected = Injected {
        meta: Arc::new(SimStore::new(2)),
        loglets: Arc::new(move |_| Some(Arc::new(loglets.clone()) as Arc<dyn DynStore>)),
        snapshots: None,
    };
    let env = Env {
        backend: Some(injected),
        ..Env::real()
    };
    let localhost: SocketAddr = ([127, 0, 0, 1], 0).into();
    let listen = Listen {
        client: localhost,
        admin: localhost,
    };
    let (connections, bound) = Connections::bind(&listen).unwrap();
    let pulicat = serve_with(env, connections, config).await.unwrap();
    let channel = Endpoint::from_shared(format!("http://{}", bound.client_addr)).unwrap();
    let env = BrokerEnv::real();
    let kv = Kv::new(
        KvClient::new(channel.connect_lazy()),
        env.random.clone(),
        env.wall.clone(),
        Duration::from_secs(10),
    );
    let (incoming, addr) = listener::bind(localhost).await.unwrap();
    let mut config = BrokerConfig::new(NodeId(0), addr.ip().to_string(), addr.port());
    config.request_memory_bytes = limit;
    let process = lifecycle::start(config, kv, bucket, env).await.unwrap();
    tokio::spawn(process.run(incoming, std::future::pending()));
    (addr.to_string(), pulicat)
}

async fn create_topic(admin: &mut Client) {
    let mut topic = CreatableTopic::default();
    "load".clone_into(&mut topic.name);
    topic.num_partitions = PARTITIONS;
    topic.replication_factor = 1;
    topic.assignments = Some(Vec::new());
    topic.configs = Some(Vec::new());
    let mut request = CreateTopicsRequest::default().topics(Some(vec![topic]));
    request.timeout_ms = 30_000;
    request.validate_only = Some(false);
    let answer = admin.call(7, request).await.unwrap();
    assert_eq!(answer.topics.unwrap()[0].error_code, 0);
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
    let frame = read_answer(read, InitProducerIdResponse::KEY, 4).await;
    let Ok(answer) = InitProducerIdResponse::try_from(frame.body) else {
        panic!("not an InitProducerId answer");
    };
    assert_eq!(answer.error_code, 0);
    (answer.producer_id, answer.producer_epoch)
}

/// The next answer on `read`, to a request of `api_key` at `version`.
async fn read_answer(read: &mut OwnedReadHalf, api_key: i16, version: i16) -> Frame {
    let size = read.read_i32().await.unwrap();
    let mut answer = vec![0; 4 + usize::try_from(size).unwrap()];
    answer[..4].copy_from_slice(&size.to_be_bytes());
    read.read_exact(&mut answer[4..]).await.unwrap();
    Frame::response_from_bytes(Bytes::from(answer), api_key, version).unwrap()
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
        let frame = read_answer(&mut read, ProduceResponse::KEY, 11).await;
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
