//! The background jobs stand back while clients fill the broker: each batch of a pass, a Submit or
//! at most 8 deletes, starts only when the gate of requests and the gate of fetched records are
//! both open; reads do not wait; and the jobs take no room from clients.
use crate::common::{Conn, EPOCH_MS, Serving};
use crate::gate::{answered, fetch_frame, fetched, framed, sized};
use crate::jobs::{
    FOR_EVER, MINUTE, Topic, at, delete, delete_before, produce, queued, with_topics,
};
use crate::topics::{create, creates, topic, with_configs};
use mds_kafka_broker_storage::values::{FenceValue, OwnerValue, RunValue};
use prost::Message as _;
use pulicat_proto::v1::{Op, op};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::error::Elapsed;
use tokio::time::{Instant, sleep, timeout};

const KIB: usize = 1024;

/// The room for requests of the broker here, and for fetched records.
const REQUESTS: usize = 256 * KIB;
const FETCHED: usize = 64 * KIB;

/// The bytes of a record that fills either gate alone.
const LARGE: usize = 300 * KIB;

/// The gate that a client fills.
#[derive(Clone, Copy, Debug)]
enum Gate {
    Requests,
    Fetched,
}

/// A connection that fills `gate` until it is dropped, for 10 s at most.
async fn filling(serving: &Serving, gate: Gate) -> Conn {
    let connecting = timeout(Duration::from_secs(1), serving.connect());
    let mut conn = connecting.await.expect("a broker that accepts");
    match gate {
        // The size of a request, and nothing of the request.
        Gate::Requests => {
            let size = i32::try_from(REQUESTS).unwrap();
            conn.send(&size.to_be_bytes()).await;
        }
        // A fetch of the large record, whose answer is not read.
        Gate::Fetched => conn.send(&fetch_frame(0, 0)).await,
    }
    sleep(Duration::from_millis(1)).await;
    conn
}

/// The answer to a produce of a record of `bytes`, or an error when none comes within a second.
async fn stored(producer: &mut Conn, bytes: usize) -> Result<Option<i16>, Elapsed> {
    let storing = async {
        producer.send(&framed(sized(bytes, 30_000))).await;
        answered(producer).await
    };
    timeout(Duration::from_secs(1), storing).await
}

/// A broker whose pass at 400 s has work of every kind, most of it for more than one batch. Its
/// passes are 100 s apart, a dead file and a deleted topic are kept for 150 s, and a fenced run is
/// swept after 350 s.
///
/// - `short` has 110 partitions whose starts move, and 60 file records to trim.
/// - `gone`, deleted at 220 s, has the ends of 110 partitions to clear.
/// - 10 files were trimmed at 200 s, and are due.
/// - Run 7 was fenced at the start. It had reserved 110 file numbers and owns 110 producers.
/// - Partition 0 of `t` holds one large record for ever.
async fn before_a_full_pass() -> (Serving, Instant) {
    let serving = Serving::configured(|config| {
        config.request_memory_bytes = REQUESTS;
        config.fetch_memory_bytes = FETCHED;
        config.retention_interval = Duration::from_secs(100);
        config.gc_delay = Duration::from_secs(150);
        config.orphan_sweep_delay = Duration::from_secs(350);
        config.producer_history = Duration::from_secs(50);
    })
    .await;
    let started = Instant::now();
    fence_run_7(&serving);
    let mut conn = serving.connect().await;
    let topics: [Topic<'_>; 1] = [("t", &[FOR_EVER])];
    with_topics(&mut conn, &topics).await;
    let wide = [("short", MINUTE), ("gone", FOR_EVER)];
    let wide = wide.map(|(name, config)| with_configs(topic(name, 110, 1), &[config]));
    let created = create(&mut conn, 7, creates(wide.into(), 30_000, false)).await;
    assert!(created.iter().all(|t| t.error_code == 0), "{created:?}");
    let all: Vec<i32> = (0..110).collect();
    at(started, 120).await;
    for _ in 0..10 {
        produce(&mut conn, "short", &[0], 1).await;
    }
    at(started, 210).await;
    produce(&mut conn, "gone", &all, 1).await;
    at(started, 220).await;
    delete(&mut conn, "gone").await;
    at(started, 310).await;
    produce(&mut conn, "short", &all, 1).await;
    for _ in 0..59 {
        produce(&mut conn, "short", &[0], 1).await;
    }
    let answer = stored(&mut conn, LARGE).await;
    assert_eq!(answer, Ok(Some(0)), "the large record");
    at(started, 398).await;
    (serving, started)
}

fn fence_run_7(serving: &Serving) {
    let record = RunValue {
        reserved: 110,
        ..RunValue::default()
    };
    let fence = FenceValue {
        fenced_ms: EPOCH_MS,
        by_node: 8,
    };
    let owned = OwnerValue {
        run: 7,
        earlier: Vec::new(),
    };
    serving.fake.put(b"r/7", &record.encode_to_vec());
    serving.fake.put(b"f/7", &fence.encode_to_vec());
    for producer in 1..=110 {
        let key = format!("po/{producer}");
        serving.fake.put(key.as_bytes(), &owned.encode_to_vec());
    }
}

/// The batches of each step of the pass at 400 s of [`before_a_full_pass`]: how many keys a Submit
/// writes under each prefix, and how many objects a group of deletes names.
const FULL_PASS: [(&str, &[&str]); 10] = [
    ("the starts", &["50 d", "50 d", "10 d"]),
    ("the trim", &["50 gc, 50 i", "10 gc, 10 i"]),
    ("the deleted topic", &["100 d", "10 d", "1 td"]),
    (
        "the due files",
        &["8 objects", "2 objects", "10 gc, 1 r, 10 w"],
    ),
    ("the sweep of run 7, 1 to 96", &["8 objects"; 12]),
    ("97 to 100", &["4 objects", "1 r"]),
    ("101 to 110", &["8 objects", "2 objects", "1 r"]),
    ("the end of the sweep", &["1 r"]),
    ("the cleanup of run 7", &["100 po", "10 po", "1 pt, 1 r"]),
    ("nothing more", &[""]),
];

/// The batches of jobs sent since `seen`, how many Submits and deletes had been sent then.
fn batches(serving: &Serving, seen: &mut (usize, usize)) -> Vec<String> {
    let (submits, deletes) = (serving.fake.submits(), serving.bucket.deletes());
    let mut batches = Vec::new();
    for ops in &submits[seen.0..] {
        let mut keys = BTreeMap::<String, usize>::new();
        for key in ops.iter().filter_map(written) {
            let prefix = key.split(|&byte| byte == b'/').next().unwrap();
            let prefix = String::from_utf8(prefix.to_vec()).unwrap();
            *keys.entry(prefix).or_default() += 1;
        }
        // The broker's heartbeat, which is no job.
        if !keys.contains_key("b") {
            let counts: Vec<String> = keys.iter().map(|(key, n)| format!("{n} {key}")).collect();
            batches.push(counts.join(", "));
        }
    }
    for group in deletes[seen.1..].chunk_by(|(_, a), (_, b)| a == b) {
        batches.push(format!("{} objects", group.len()));
    }
    *seen = (submits.len(), deletes.len());
    batches
}

fn written(operation: &Op) -> Option<&Vec<u8>> {
    match &operation.op {
        Some(op::Op::Put(put)) => Some(&put.key),
        Some(op::Op::Delete(delete)) => Some(&delete.key),
        _ => None,
    }
}

#[tokio::test(start_paused = true)]
async fn a_pass_makes_one_batch_each_time_a_full_gate_opens_for_a_moment() {
    for gate in [Gate::Requests, Gate::Fetched] {
        let (serving, started) = before_a_full_pass().await;
        serving.fake.slow_commits(Duration::from_millis(100));
        serving.bucket.slow_deletes(Duration::from_millis(100));
        let mut seen = (0, 0);
        batches(&serving, &mut seen);
        let reads = serving.fake.transact_reads().len();
        let mut full = filling(&serving, gate).await;
        at(started, 402).await;
        assert_eq!(batches(&serving, &mut seen), [""; 0], "{gate:?} is full");
        assert!(serving.fake.transact_reads().len() > reads, "reads go on");
        for (step, expected) in FULL_PASS {
            for expected in expected {
                drop(full);
                sleep(Duration::from_millis(1)).await;
                full = filling(&serving, gate).await;
                sleep(Duration::from_secs(1)).await;
                let made = batches(&serving, &mut seen).join(" and ");
                assert_eq!(&made, expected, "{step}, {gate:?} opened once");
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_batch_waits_until_both_gates_are_open_at_the_same_time() {
    let (serving, started) = before_a_full_pass().await;
    let mut seen = (0, 0);
    batches(&serving, &mut seen);
    let fetched = filling(&serving, Gate::Fetched).await;
    at(started, 401).await;
    let requests = filling(&serving, Gate::Requests).await;
    drop(fetched);
    at(started, 403).await;
    assert_eq!(batches(&serving, &mut seen), [""; 0], "one after the other");
    drop(requests);
    at(started, 404).await;
    let made = batches(&serving, &mut seen);
    assert_eq!(made[0], FULL_PASS[0].1[0], "nothing fills them any more");
}

#[tokio::test(start_paused = true)]
async fn a_dead_file_is_kept_for_the_gc_delay_from_its_trim_however_long_the_trim_waited() {
    let serving = Serving::limited(REQUESTS).await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[FOR_EVER])]).await;
    produce(&mut conn, "t", &[0], 1).await;
    delete_before(&mut conn, "t", 0, -1).await;
    at(started, 298).await;
    let full = filling(&serving, Gate::Requests).await;
    at(started, 305).await;
    drop(full);
    at(started, 306).await;
    assert_eq!(queued(&serving), [(1, 905)], "the pass began at 300 s");
}

#[tokio::test(start_paused = true)]
async fn the_jobs_take_no_room_from_clients() {
    let (serving, started) = before_a_full_pass().await;
    let mut producer = serving.connect().await;
    let mut consumer = serving.connect().await;
    let full = filling(&serving, Gate::Fetched).await;
    at(started, 401).await;
    // The fetch that waits for its answer to be read holds 1 KiB, and this needs all the rest.
    let answer = stored(&mut producer, REQUESTS - 2 * KIB).await;
    assert_eq!(answer, Ok(Some(0)), "while a job waits for a gate");
    serving.bucket.slow_deletes(Duration::from_secs(4));
    drop(full);
    for second in [403, 407, 411] {
        at(started, second).await;
        let answer = stored(&mut producer, LARGE).await;
        assert_eq!(answer, Ok(Some(0)), "during a batch at {second} s");
        consumer.send(&fetch_frame(0, 0)).await;
        let read = timeout(Duration::from_secs(1), fetched(&mut consumer)).await;
        assert!(matches!(read, Ok(Some((0, _)))), "{read:?} at {second} s");
    }
}
