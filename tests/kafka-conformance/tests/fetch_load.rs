//! Measures fetch on brokers over pulicat on in-memory stores and a bucket in memory whose puts and
//! gets each take 20 ms. One partition has one producer and one consumer, each on its own
//! connection. Run each scenario in a process of its own, so that the memory of one does not hide
//! that of the next:
//!
//!     for s in tail_same_broker tail_other_broker catch_up_cache_over_data \
//!         catch_up_cache_64_mib slow_consumers; do cargo test --release -p mds-kafka-conformance \
//!         --test fetch_load -- --ignored --nocapture --exact $s; done
//!
//! The tail scenarios produce at a steady rate and fetch at the end of each partition, on the
//! broker that takes the produce or on a second one on the same stores. `catch_up_*` produces
//! first, then reads it all from offset 0 as fast as it can, with a cache of the files larger than
//! the data or of 64 MiB. `slow_consumers` is a tail in which half the consumers stop reading
//! their sockets for 10 s, with a fetch limit of 16 MiB. Each prints what was produced and
//! consumed, the base offset mismatches and error codes, the time from a produce's answer to the
//! fetch answer that carries its batch (negative when the fetch comes first), fetch answers, file
//! reads, cache hits and polls of bounds a second, the most fetch bytes held, and the process's
//! resident memory at its highest above where it started.
//!
//! `LOAD_SECONDS` (30), `LOAD_RATE_MB` (16, all partitions together) and `LOAD_DATA_MB` (2048)
//! change the run.
#![allow(
    clippy::cast_precision_loss,
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss
)]

mod load;

use bytes::Bytes;
use load::{Cluster, SlowBucket, create_topic, metrics, read_answer, resident, setting, value};
use mds_kafka_conformance::Client;
use mds_kafka_protocol::fetch_request::{FetchPartition, FetchTopic};
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::deflated::BATCH_OVERHEAD;
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{
    ApiKey, FetchRequest, FetchResponse, Frame, Header, ProduceRequest, ProduceResponse,
};
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::mpsc;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep, timeout};

const PARTITIONS: i32 = 32;
const RECORDS: i32 = 16;
const RECORD_BYTES: usize = 1024;
const MIB: usize = 1024 * 1024;

/// The produce requests a producer has in flight.
const IN_FLIGHT: usize = 16;

/// How long a consumer may take to finish after the producers did.
const DRAIN: Duration = Duration::from_secs(120);

/// What a slow consumer does: after `at` it sends `ASKED` fetches from offset 0, reads none of
/// the answers for `PAUSE`, then connects again.
const ASKED: usize = 32;
const PAUSE: Duration = Duration::from_secs(10);

/// Where the consumers connect, and how a scenario sets the brokers.
#[derive(Clone, Copy, Debug)]
struct Scenario {
    name: &'static str,
    /// Bytes a second over all partitions, or as fast as the broker answers.
    rate: Option<u64>,
    /// The consumers fetch from a second broker on the same stores.
    other_broker: bool,
    fetch_limit: Option<usize>,
    cache: Option<usize>,
    /// Half the consumers stop reading their sockets.
    slow: bool,
    /// Produce all of this many bytes before any consumer starts.
    first: Option<u64>,
}

fn tail(name: &'static str, other_broker: bool) -> Scenario {
    Scenario {
        name,
        rate: Some(setting("LOAD_RATE_MB", 16) * 1_000_000),
        other_broker,
        fetch_limit: None,
        cache: None,
        slow: false,
        first: None,
    }
}

fn catch_up(name: &'static str, cache: usize) -> Scenario {
    Scenario {
        rate: None,
        cache: Some(cache),
        first: Some(setting("LOAD_DATA_MB", 2048) * 1_000_000),
        ..tail(name, false)
    }
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn tail_same_broker() {
    measure(tail("tail, consumers on the broker of the produce", false));
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn tail_other_broker() {
    measure(tail("tail, consumers on a second broker", true));
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn catch_up_cache_over_data() {
    measure(catch_up("catch up, cache over the data", 6 * 1024 * MIB));
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn catch_up_cache_64_mib() {
    measure(catch_up("catch up, cache of 64 MiB", 64 * MIB));
}

#[test]
#[ignore = "a measurement; run it in release, see the module's comment"]
fn slow_consumers() {
    measure(Scenario {
        fetch_limit: Some(16 * MIB),
        slow: true,
        ..tail("slow consumers, fetch limit 16 MiB", false)
    });
}

/// Runs `scenario` on a runtime of its own and prints what it measured.
fn measure(scenario: Scenario) {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(run(scenario));
}

/// What the tasks of a scenario count.
#[derive(Debug, Default)]
struct Counts {
    produced_records: AtomicU64,
    produced_bytes: AtomicU64,
    consumed_records: AtomicU64,
    consumed_bytes: AtomicU64,
    mismatches: AtomicU64,
    answers: AtomicU64,
    codes: Mutex<BTreeMap<i16, u64>>,
    /// Milliseconds from a produce's answer to the fetch answer with its batch, by partition.
    lags: Mutex<Vec<(i32, f64)>>,
    /// Seconds a fetch took from its request to its answer.
    round_trips: Mutex<Vec<f64>>,
}

impl Counts {
    fn code(&self, code: i16) {
        *self.codes.lock().unwrap().entry(code).or_default() += 1;
    }
}

/// Which side of a batch was seen first.
#[derive(Debug)]
enum Seen {
    Answered(Instant),
    Fetched(Instant),
}

/// The batches seen by one side and not yet by the other.
type Unmatched = Mutex<HashMap<(i32, i64), Seen>>;

/// Notes that one side, `seen`, of the batch at `base` of `partition` ; when the other side was seen already, records the time from the produce's answer to the fetch.
fn see(counts: &Counts, unmatched: &Unmatched, key: (i32, i64), seen: Seen) {
    let mut unmatched = unmatched.lock().unwrap();
    let other = unmatched.remove(&key);
    let (fetched, answered) = match (other, seen) {
        (Some(Seen::Answered(answered)), Seen::Fetched(fetched))
        | (Some(Seen::Fetched(fetched)), Seen::Answered(answered)) => (fetched, answered),
        (_, seen) => {
            unmatched.insert(key, seen);
            return;
        }
    };
    let millis = if fetched >= answered {
        (fetched - answered).as_secs_f64() * 1e3
    } else {
        -(answered - fetched).as_secs_f64() * 1e3
    };
    counts.lags.lock().unwrap().push((key.0, millis));
}

async fn run(scenario: Scenario) {
    let metrics = metrics();
    let seconds = setting("LOAD_SECONDS", 30);
    let bucket = SlowBucket::new(Duration::from_millis(20), Duration::from_millis(20), false);
    let cluster = Cluster::start(bucket).await;
    let configure = |config: &mut mds_kafka_broker_server::config::BrokerConfig| {
        if let Some(limit) = scenario.fetch_limit {
            config.fetch_memory_bytes = limit;
        }
        if let Some(cache) = scenario.cache {
            config.segment_cache_bytes = cache;
        }
    };
    let producing = cluster.broker(0, configure).await;
    let fetching = if scenario.other_broker {
        cluster.broker(1, configure).await
    } else {
        producing.clone()
    };
    let mut admin = Client::connect(&producing).await.unwrap();
    create_topic(&mut admin, "load", PARTITIONS).await;
    let counts = Arc::new(Counts::default());
    let unmatched = Arc::new(Unmatched::default());
    let ends: Vec<Arc<AtomicI64>> = (0..PARTITIONS)
        .map(|_| Arc::new(AtomicI64::new(-1)))
        .collect();
    let batch_bytes = (BATCH_OVERHEAD + template().batches[0].record_data.len()) as u64;
    let started = Instant::now();
    let pace = pace(&scenario, batch_bytes, started, seconds);
    let before = Gauges::read(metrics);
    let (rss_before, _) = resident();
    let mut producers = Vec::new();
    for partition in 0..PARTITIONS {
        let (counts, unmatched) = (Arc::clone(&counts), Arc::clone(&unmatched));
        let (addr, end) = (producing.clone(), Arc::clone(&ends[partition as usize]));
        producers.push(tokio::spawn(async move {
            let at = produce(&addr, partition, pace, (&counts, &unmatched), batch_bytes).await;
            end.store(at, Ordering::SeqCst);
        }));
    }
    let sampling = Arc::new(AtomicBool::new(true));
    let sampler = tokio::spawn(sample(Arc::clone(&sampling)));
    let mut read_started = started;
    if scenario.first.is_some() {
        for producer in producers.drain(..) {
            producer.await.unwrap();
        }
        // The memory of the files in the bucket is not the cost of reading them.
        read_started = Instant::now();
    }
    let (rss_read, _) = resident();
    let mut consumers = Vec::new();
    for partition in 0..PARTITIONS {
        let slow = scenario.slow && partition % 2 == 1;
        let (counts, unmatched) = (Arc::clone(&counts), Arc::clone(&unmatched));
        let (addr, end) = (fetching.clone(), Arc::clone(&ends[partition as usize]));
        consumers.push(tokio::spawn(async move {
            let tail = Tail {
                slow,
                start: started,
            };
            consume(&addr, partition, &end, tail, (&counts, &unmatched)).await;
        }));
    }
    for producer in producers {
        producer.await.unwrap();
    }
    let finished = timeout(
        Duration::from_secs(seconds) + DRAIN,
        futures::future::join_all(consumers),
    )
    .await;
    let elapsed = read_started.elapsed().as_secs_f64();
    sampling.store(false, Ordering::SeqCst);
    let peak = sampler.await.unwrap();
    let after = Gauges::read(metrics);
    let baseline = if scenario.first.is_some() {
        rss_read
    } else {
        rss_before
    };
    report(
        &scenario,
        (&counts, finished.is_err()),
        (before, after),
        (elapsed, peak, baseline),
        if scenario.other_broker { 2.0 } else { 1.0 },
    );
}

/// When each producer of `scenario` sends: at its share of the rate until `seconds` have passed,
/// or its share of the data as fast as it can.
fn pace(scenario: &Scenario, batch_bytes: u64, started: Instant, seconds: u64) -> Pace {
    match (scenario.rate, scenario.first) {
        (Some(rate), _) => {
            let per_second = rate as f64 / batch_bytes as f64 / f64::from(PARTITIONS);
            Pace {
                period: Some(Duration::from_secs_f64(1.0 / per_second)),
                batches: u64::MAX,
                until: started + Duration::from_secs(seconds),
            }
        }
        (None, data) => Pace {
            period: None,
            batches: data.unwrap_or(0) / batch_bytes / PARTITIONS as u64,
            until: started + Duration::from_hours(24),
        },
    }
}

/// The counters of the brokers, which the process's metrics hold.
#[derive(Clone, Copy, Debug)]
struct Gauges {
    gets: f64,
    hits: f64,
    polls: f64,
    files: f64,
    commit_sum: f64,
    commit_count: f64,
}

impl Gauges {
    fn read(metrics: &metrics_exporter_prometheus::PrometheusHandle) -> Self {
        Self {
            gets: value(metrics, "kafka_file_gets_total"),
            hits: value(metrics, "kafka_file_cache_hits_total"),
            polls: value(metrics, "kafka_bounds_polls_total"),
            files: value(metrics, "kafka_files_committed_total"),
            commit_sum: value(metrics, "kafka_file_commit_seconds_sum"),
            commit_count: value(metrics, "kafka_file_commit_seconds_count"),
        }
    }
}

/// What the sampler saw: the most fetch bytes held, the limit, and the highest resident memory.
#[derive(Debug)]
struct Peak {
    held: f64,
    limit: f64,
    rss: u64,
}

/// Every 50 ms until `running` is cleared, reads the fetch gauges and the resident memory.
async fn sample(running: Arc<AtomicBool>) -> Peak {
    let metrics = metrics();
    let mut peak = Peak {
        held: 0.0,
        limit: 0.0,
        rss: 0,
    };
    while running.load(Ordering::SeqCst) {
        peak.held = peak.held.max(value(metrics, "kafka_fetch_bytes_held"));
        peak.limit = value(metrics, "kafka_fetch_bytes_limit");
        peak.rss = peak.rss.max(resident().0);
        sleep(Duration::from_millis(50)).await;
    }
    peak
}

fn report(
    scenario: &Scenario,
    (counts, unfinished): (&Counts, bool),
    (before, after): (Gauges, Gauges),
    (elapsed, peak, baseline): (f64, Peak, u64),
    brokers_reading: f64,
) {
    let load = |a: &AtomicU64| a.load(Ordering::SeqCst);
    let (produced, consumed) = (
        load(&counts.produced_records),
        load(&counts.consumed_records),
    );
    let (produced_bytes, consumed_bytes) =
        (load(&counts.produced_bytes), load(&counts.consumed_bytes));
    let lags = counts.lags.lock().unwrap().clone();
    let fast: Vec<f64> = lags
        .iter()
        .filter(|(p, _)| !scenario.slow || p % 2 == 0)
        .map(|&(_, millis)| millis)
        .collect();
    let quantile = |values: &[f64], q: f64| {
        let mut sorted = values.to_vec();
        sorted.sort_by(f64::total_cmp);
        let i = ((sorted.len() as f64 * q) as usize).min(sorted.len().saturating_sub(1));
        sorted.get(i).copied().unwrap_or(f64::NAN)
    };
    let trips = counts.round_trips.lock().unwrap().clone();
    let rate = |a: f64, b: f64| (b - a) / elapsed;
    let commits = after.commit_count - before.commit_count;
    println!("{}:", scenario.name);
    println!(
        "  produced {produced} records {produced_bytes} bytes; consumed {consumed} records \
         {consumed_bytes} bytes{}; base offset mismatches {}; error codes {:?}",
        if unfinished {
            " (consumers unfinished)"
        } else {
            ""
        },
        load(&counts.mismatches),
        counts.codes.lock().unwrap(),
    );
    let lag = if scenario.first.is_some() {
        "produce answer to fetch answer: not measured, the log is read long after it was written"
            .to_owned()
    } else {
        format!(
            "produce answer to fetch answer: p50 {:.1} ms p99 {:.1} ms over {} batches{}",
            quantile(&fast, 0.5),
            quantile(&fast, 0.99),
            fast.len(),
            if scenario.slow {
                " (consumers that read)"
            } else {
                ""
            },
        )
    };
    println!(
        "  {lag}; fetch round trip p50 {:.1} ms p99 {:.1} ms",
        quantile(&trips, 0.5) * 1e3,
        quantile(&trips, 0.99) * 1e3,
    );
    println!(
        "  {:.1} fetch answers/s, {:.1} MB consumed/s; file GETs {:.1}/s, cache hits {:.1}/s, \
         bounds polls {:.1}/s; files committed {:.1}/s x {brokers_reading} brokers reading \
         (GETs {} over {} files); a file stays open {:.0} ms on average",
        load(&counts.answers) as f64 / elapsed,
        consumed_bytes as f64 / elapsed / 1e6,
        rate(before.gets, after.gets),
        rate(before.hits, after.hits),
        rate(before.polls, after.polls),
        rate(before.files, after.files),
        after.gets - before.gets,
        after.files - before.files,
        (after.commit_sum - before.commit_sum) / commits.max(1.0) * 1e3,
    );
    println!(
        "  fetch bytes held at most {:.1} MiB of {:.1} MiB; resident memory at most {:.1} MiB \
         above {:.1} MiB",
        peak.held / MIB as f64,
        peak.limit / MIB as f64,
        peak.rss.saturating_sub(baseline) as f64 / MIB as f64,
        baseline as f64 / MIB as f64,
    );
}

/// When a producer sends: every `period`, or whenever it may; until `batches` are sent or `until`.
#[derive(Clone, Copy, Debug)]
struct Pace {
    period: Option<Duration>,
    batches: u64,
    until: Instant,
}

/// The batch every produce sends.
fn template() -> deflated::Frame {
    let mut builder = inflated::Batch::builder().last_offset_delta(RECORDS - 1);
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

/// Produces to `partition` of topic `load` on its own connection, `IN_FLIGHT` requests at a time
/// as `pace` says, and returns the offset after its last stored record.
async fn produce(
    addr: &str,
    partition: i32,
    pace: Pace,
    (counts, unmatched): (&Counts, &Unmatched),
    batch_bytes: u64,
) -> i64 {
    let stream = TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    let (mut read, mut write) = stream.into_split();
    let (answers, mut received) = mpsc::unbounded_channel();
    let reader = tokio::spawn(async move {
        while let Some(frame) = read_answer(&mut read, ProduceRequest::KEY, 11).await {
            if answers.send((Instant::now(), frame)).is_err() {
                return;
            }
        }
    });
    let data = PartitionProduceData::default()
        .index(partition)
        .records(Some(template()));
    let topic = TopicProduceData::default()
        .name("load".to_owned())
        .partition_data(Some(vec![data]));
    let mut request = ProduceRequest::default().topic_data(Some(vec![topic]));
    request.acks = -1;
    request.timeout_ms = 30_000;
    let mut ticker = pace.period.map(interval);
    if let Some(ticker) = &mut ticker {
        ticker.set_missed_tick_behavior(MissedTickBehavior::Burst);
    }
    let (mut sent, mut answered) = (0_u64, 0_u64);
    loop {
        let in_flight = (sent - answered) as usize;
        let sending = in_flight < IN_FLIGHT && sent < pace.batches && Instant::now() < pace.until;
        if !sending && in_flight == 0 {
            break;
        }
        tokio::select! {
            () = async {
                if let Some(ticker) = &mut ticker {
                    ticker.tick().await;
                }
            }, if sending => {
                sent += 1;
                let header = Header::Request {
                    api_key: ProduceRequest::KEY,
                    api_version: 11,
                    correlation_id: i32::try_from(sent).unwrap_or(i32::MAX),
                    client_id: Some("load".to_owned()),
                };
                let frame = Frame::request(header, request.clone().into()).unwrap();
                write.write_all(&frame).await.unwrap();
            }
            Some((at, frame)) = received.recv(), if in_flight > 0 => {
                let Ok(response) = ProduceResponse::try_from(frame.body) else {
                    panic!("not a produce answer");
                };
                let stored = response.responses.into_iter().flatten();
                let stored = stored.flat_map(|t| t.partition_responses.into_iter().flatten());
                for partition_answer in stored {
                    if partition_answer.error_code != 0 {
                        counts.code(partition_answer.error_code);
                        continue;
                    }
                    let expected = i64::try_from(answered).unwrap() * i64::from(RECORDS);
                    if partition_answer.base_offset != expected {
                        counts.mismatches.fetch_add(1, Ordering::SeqCst);
                    }
                    counts.produced_records.fetch_add(RECORDS as u64, Ordering::SeqCst);
                    counts.produced_bytes.fetch_add(batch_bytes, Ordering::SeqCst);
                    see(counts, unmatched, (partition, partition_answer.base_offset), Seen::Answered(at));
                }
                answered += 1;
            }
            else => break,
        }
    }
    reader.abort();
    i64::try_from(answered).unwrap() * i64::from(RECORDS)
}

/// How a consumer behaves: whether it stops reading, and when the scenario started.
#[derive(Clone, Copy, Debug)]
struct Tail {
    slow: bool,
    start: Instant,
}

/// A fetch of `partition` of topic `load` from `offset`, as a consumer sends it.
fn fetch_frame(partition: i32, offset: i64, correlation_id: i32) -> Bytes {
    let mut part = FetchPartition::default();
    part.partition = partition;
    part.current_leader_epoch = Some(-1);
    part.fetch_offset = offset;
    part.last_fetched_epoch = Some(-1);
    part.log_start_offset = Some(-1);
    part.partition_max_bytes = i32::try_from(MIB).unwrap();
    part.replica_directory_id = Some([0; 16]);
    let mut topic = FetchTopic::default();
    topic.topic = Some("load".to_owned());
    topic.topic_id = Some([0; 16]);
    topic.partitions = Some(vec![part]);
    let mut request = FetchRequest::default().topics(Some(vec![topic]));
    request.replica_id = Some(-1);
    request.max_wait_ms = 500;
    request.min_bytes = 1;
    request.max_bytes = Some(50 * i32::try_from(MIB).unwrap());
    request.isolation_level = Some(0);
    request.session_id = Some(0);
    request.session_epoch = Some(-1);
    request.forgotten_topics_data = Some(Vec::new());
    request.rack_id = Some(String::new());
    let header = Header::Request {
        api_key: FetchRequest::KEY,
        api_version: 11,
        correlation_id,
        client_id: Some("load".to_owned()),
    };
    Frame::request(header, request.into()).unwrap()
}

async fn connect(addr: &str) -> (OwnedReadHalf, tokio::net::tcp::OwnedWriteHalf) {
    let stream = TcpStream::connect(addr).await.unwrap();
    stream.set_nodelay(true).unwrap();
    stream.into_split()
}

/// Fetches `partition` from offset 0 at the end of its log, from `addr`, until the producer has
/// stored `end` records (-1 while it has not finished) and all are read. A slow consumer, 5 s in,
/// asks for `ASKED` fetches from offset 0, reads none of the answers for `PAUSE`, and then
/// connects again and goes on from where it was.
async fn consume(
    addr: &str,
    partition: i32,
    end: &AtomicI64,
    tail: Tail,
    (counts, unmatched): (&Counts, &Unmatched),
) {
    let (mut read, mut write) = connect(addr).await;
    let (mut next, mut stalled, mut correlation_id) = (0_i64, !tail.slow, 0);
    loop {
        let finished = end.load(Ordering::SeqCst);
        if finished >= 0 && next >= finished {
            return;
        }
        if !stalled && tail.start.elapsed() >= Duration::from_secs(5) {
            stalled = true;
            for _ in 0..ASKED {
                correlation_id += 1;
                let _ = write
                    .write_all(&fetch_frame(partition, 0, correlation_id))
                    .await;
            }
            sleep(PAUSE).await;
            (read, write) = connect(addr).await;
            continue;
        }
        correlation_id += 1;
        let asked = Instant::now();
        if write
            .write_all(&fetch_frame(partition, next, correlation_id))
            .await
            .is_err()
        {
            (read, write) = connect(addr).await;
            continue;
        }
        let Some(frame) = read_answer(&mut read, FetchRequest::KEY, 11).await else {
            (read, write) = connect(addr).await;
            continue;
        };
        let at = Instant::now();
        counts.answers.fetch_add(1, Ordering::SeqCst);
        counts
            .round_trips
            .lock()
            .unwrap()
            .push((at - asked).as_secs_f64());
        let Ok(response) = FetchResponse::try_from(frame.body) else {
            panic!("not a fetch answer");
        };
        let answered = response.responses.into_iter().flatten();
        for answer in answered.flat_map(|t| t.partitions.into_iter().flatten()) {
            if answer.error_code != 0 {
                counts.code(answer.error_code);
                sleep(Duration::from_millis(10)).await;
                continue;
            }
            for batch in answer.records.into_iter().flat_map(|r| r.batches) {
                if batch.base_offset != next {
                    counts.mismatches.fetch_add(1, Ordering::SeqCst);
                }
                let records = i64::from(batch.last_offset_delta) + 1;
                next = batch.base_offset + records;
                counts
                    .consumed_records
                    .fetch_add(records as u64, Ordering::SeqCst);
                let bytes = (BATCH_OVERHEAD + batch.record_data.len()) as u64;
                counts.consumed_bytes.fetch_add(bytes, Ordering::SeqCst);
                see(
                    counts,
                    unmatched,
                    (partition, batch.base_offset),
                    Seen::Fetched(at),
                );
            }
        }
    }
}
