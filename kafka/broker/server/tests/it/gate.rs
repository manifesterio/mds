//! The read gates: a broker holds at most its limit of request bytes, and at most its limit of
//! fetched record bytes in answers not yet sent. Past the first, connections wait before they read
//! the next request and new connections wait to be accepted; past the second, a connection that
//! has fetched waits likewise. Nothing is refused.
use crate::common::{Conn, Serving, api_versions_request, recorder, value};
use crate::fetch::{Asked, Limits, fetch_request};
use crate::topics::{create, creates, topic, with_configs};
use bytes::Bytes;
use futures::FutureExt as _;
use mds_kafka_broker_server::gate::ReadGate;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{FetchResponse, Frame, Header, ProduceRequest, ProduceResponse};
use metrics_exporter_prometheus::PrometheusHandle;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::{Instant, sleep, timeout};

const MIB: usize = 1024 * 1024;

/// The gate of every broker here.
const LIMIT: usize = 4 * MIB;

/// `n` bytes, as a metric counts them.
fn bytes(n: usize) -> f64 {
    f64::from(u32::try_from(n).unwrap())
}

/// A broker with the gate, and topic `t` that takes batches of up to 8 MiB.
async fn serving() -> (Serving, Conn) {
    with_topic(Serving::limited(LIMIT).await).await
}

/// `serving` with topic `t`, which takes batches of up to 8 MiB, and a connection to it.
async fn with_topic(serving: Serving) -> (Serving, Conn) {
    let mut conn = serving.connect().await;
    let configs = [("max.message.bytes", Some("8388608"))];
    let created = create(
        &mut conn,
        7,
        creates(
            vec![with_configs(topic("t", 1, 1), &configs)],
            30_000,
            false,
        ),
    )
    .await;
    assert_eq!(created[0].error_code, 0, "{created:?}");
    (serving, conn)
}

/// A produce of one record of `bytes` to partition 0 of `t`, waiting up to `timeout_ms`.
pub fn sized(bytes: usize, timeout_ms: i32) -> ProduceRequest {
    let record = Record::builder().value(Some(Bytes::from(vec![b'x'; bytes])));
    let batch = inflated::Batch::builder().record(record).build().unwrap();
    let records = deflated::Frame {
        batches: vec![deflated::Batch::try_from(batch).unwrap()],
    };
    let data = PartitionProduceData::default()
        .index(0)
        .records(Some(records));
    let topic = TopicProduceData::default()
        .name("t".to_owned())
        .partition_data(Some(vec![data]));
    let mut request = ProduceRequest::default().topic_data(Some(vec![topic]));
    request.acks = -1;
    request.timeout_ms = timeout_ms;
    request
}

/// The frame of `request` at version 11.
pub fn framed(request: ProduceRequest) -> Bytes {
    let header = Header::Request {
        api_key: 0,
        api_version: 11,
        correlation_id: 1,
        client_id: Some("app".to_owned()),
    };
    Frame::request(header, request.into()).unwrap()
}

/// The code of partition 0 of the answer read from `conn`; `None` when it closed.
pub async fn answered(conn: &mut Conn) -> Option<i16> {
    let frame = conn.read_frame().await?;
    let frame = Frame::response_from_bytes(frame, 0, 11).unwrap();
    let Ok(answer) = ProduceResponse::try_from(frame.body) else {
        panic!("not a produce answer");
    };
    let topics = answer.responses.unwrap_or_default();
    Some(topics[0].partition_responses.clone().unwrap_or_default()[0].error_code)
}

#[tokio::test]
async fn a_gate_is_closed_with_no_room_left_and_while_something_waits_for_room() {
    let gate = ReadGate::new(4 * 1024, "limit", "held");
    let closed = || {
        let waits = gate.wait().now_or_never().is_none();
        assert_eq!(gate.closed(), waits, "closed, and whether a wait waits");
        waits
    };
    assert!(!closed(), "nothing is held");
    let most = gate.admit(3 * 1024).await;
    assert!(!closed(), "1 KiB is free");
    let rest = gate.admit(1024).await;
    assert!(closed(), "no room is left");
    drop(rest);
    assert!(!closed(), "1 KiB is free again");
    let mut large = Box::pin(gate.admit(2 * 1024));
    assert!(large.as_mut().now_or_never().is_none());
    assert!(closed(), "2 KiB wait, though 1 KiB is free");
    drop(large);
    assert!(!closed(), "nothing waits any more");
    drop(most);
}

/// Reads the gauge `name` every 50 ms until aborted, and keeps the most.
fn most_held(metrics: &PrometheusHandle, name: &'static str) -> (JoinHandle<()>, Arc<Mutex<f64>>) {
    let most = Arc::new(Mutex::new(0.0_f64));
    let (metrics, kept) = (metrics.clone(), Arc::clone(&most));
    let sampling = tokio::spawn(async move {
        loop {
            let held = value(&metrics, name);
            {
                let mut kept = kept.lock().unwrap();
                *kept = kept.max(held);
            }
            sleep(Duration::from_millis(50)).await;
        }
    });
    (sampling, most)
}

#[tokio::test(start_paused = true)]
async fn fifty_producers_wait_for_room_while_s3_refuses_and_all_are_answered() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = serving().await;
    let limit = value(&metrics, "kafka_request_bytes_limit");
    assert!((limit - bytes(LIMIT)).abs() < 1.0, "the limit is {limit}");
    serving.bucket.down(true);
    let serving = Arc::new(serving);
    let connected = Arc::new(AtomicUsize::new(0));
    let mut clients = JoinSet::new();
    for client in 0..50_u64 {
        let (serving, connected) = (Arc::clone(&serving), Arc::clone(&connected));
        clients.spawn(async move {
            sleep(Duration::from_millis(100 * client)).await;
            let mut conn = serving.connect().await;
            connected.fetch_add(1, Ordering::SeqCst);
            conn.send(&framed(sized(MIB, 30_000))).await;
            answered(&mut conn).await
        });
    }
    let (sampling, most) = most_held(&metrics, "kafka_request_bytes_held");
    sleep(Duration::from_secs(3)).await;
    let early = connected.load(Ordering::SeqCst);
    assert!(
        (5..20).contains(&early),
        "{early} connections accepted while S3 refuses"
    );
    sleep(Duration::from_secs(3)).await;
    serving.bucket.down(false);
    let mut codes = Vec::new();
    while let Some(code) = clients.join_next().await {
        codes.push(code.unwrap());
    }
    sampling.abort();
    assert_eq!(codes, vec![Some(0); 50], "every produce is answered NONE");
    assert_eq!(connected.load(Ordering::SeqCst), 50, "accepting went on");
    let most = *most.lock().unwrap();
    assert!(
        (bytes(3 * MIB)..=bytes(LIMIT)).contains(&most),
        "at most {most} bytes held against {LIMIT}"
    );
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(held < 1.0, "{held} bytes still held");
}

#[tokio::test(start_paused = true)]
async fn a_request_larger_than_the_limit_waits_until_nothing_else_is_held() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = serving().await;
    let (sampling, most) = most_held(&metrics, "kafka_request_bytes_held");
    serving.bucket.slow_puts([Duration::from_secs(5)]);
    let mut small = serving.connect().await;
    small.send(&framed(sized(MIB, 30_000))).await;
    sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    let mut large = serving.connect().await;
    let request = framed(sized(5 * MIB, 30_000));
    let sending = async {
        large.send(&request).await;
        answered(&mut large).await
    };
    assert_eq!(sending.await, Some(0), "the large request is stored");
    assert!(
        started.elapsed() >= Duration::from_millis(4_900),
        "the large request was read while the small one was held, after {:?}",
        started.elapsed()
    );
    assert_eq!(answered(&mut small).await, Some(0));
    sampling.abort();
    let most = *most.lock().unwrap();
    assert!(
        (bytes(LIMIT) - most).abs() < 1.0,
        "the large request held {most} bytes, alone, against {LIMIT}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_dropped_or_stalled_connection_gives_its_room_back() {
    let (serving, _conn) = serving().await;
    let request = framed(sized(3 * MIB, 30_000));
    let mut dropped = serving.connect().await;
    dropped.send(&request[..1024]).await;
    sleep(Duration::from_millis(100)).await;
    drop(dropped);
    let mut next = serving.connect().await;
    let started = Instant::now();
    next.send(&request).await;
    assert_eq!(answered(&mut next).await, Some(0));
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "after {:?}",
        started.elapsed()
    );

    let mut stalled = serving.connect().await;
    stalled.send(&request[..1024]).await;
    sleep(Duration::from_millis(100)).await;
    let started = Instant::now();
    next.send(&request).await;
    assert_eq!(answered(&mut next).await, Some(0));
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(9)..Duration::from_secs(11)).contains(&waited),
        "the stalled request held its room for {waited:?}"
    );
    let closed = timeout(Duration::from_secs(1), stalled.read_frame()).await;
    assert_eq!(closed, Ok(None), "the stalled connection is closed");
}

#[tokio::test(start_paused = true)]
async fn a_timed_out_produce_holds_its_room_until_its_batch_is_settled() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = serving().await;
    serving.bucket.down(true);
    let started = Instant::now();
    let mut late = serving.connect().await;
    late.send(&framed(sized(3 * MIB, 0))).await;
    assert_eq!(
        answered(&mut late).await,
        Some(7),
        "REQUEST_TIMED_OUT at 5 s"
    );
    sleep(Duration::from_secs(1)).await;
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(held >= bytes(3 * MIB), "{held} bytes held after the answer");
    let mut next = serving.connect().await;
    let sending = async {
        next.send(&framed(sized(3 * MIB, 30_000))).await;
        answered(&mut next).await
    };
    let recovering = async {
        sleep(Duration::from_secs(2)).await;
        serving.bucket.down(false);
    };
    let (code, ()) = tokio::join!(sending, recovering);
    assert_eq!(code, Some(0));
    assert!(
        started.elapsed() >= Duration::from_secs(8),
        "read after {:?}, before the first batch was settled",
        started.elapsed()
    );
    sleep(Duration::from_millis(100)).await;
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(held < 1.0, "{held} bytes still held");
}

#[tokio::test(start_paused = true)]
async fn dropped_connections_keep_their_room_until_their_batches_are_settled() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = serving().await;
    let (sampling, most) = most_held(&metrics, "kafka_request_bytes_held");
    serving.bucket.down(true);
    for _ in 0..3 {
        let mut dropped = serving.connect().await;
        dropped.send(&framed(sized(MIB, 30_000))).await;
        drop(dropped);
    }
    sleep(Duration::from_secs(1)).await;
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(
        held >= bytes(3 * MIB),
        "{held} bytes held once the clients left"
    );
    let started = Instant::now();
    let mut next = serving.connect().await;
    let sending = async {
        next.send(&framed(sized(2 * MIB, 30_000))).await;
        answered(&mut next).await
    };
    let recovering = async {
        sleep(Duration::from_secs(5)).await;
        serving.bucket.down(false);
    };
    let (code, ()) = tokio::join!(sending, recovering);
    assert_eq!(code, Some(0), "the new connection is served");
    assert!(
        started.elapsed() >= Duration::from_secs(5),
        "read after {:?}, while the batches of the dropped connections were held",
        started.elapsed()
    );
    sampling.abort();
    let most = *most.lock().unwrap();
    assert!(most <= bytes(LIMIT), "{most} bytes held against {LIMIT}");
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(held < 1.0, "{held} bytes still held");
}

/// Reads one frame and forgets it; `None` when the connection is closed.
async fn skip_frame(read: &mut (impl AsyncRead + Unpin)) -> Option<()> {
    let size = read.read_i32().await.ok()?;
    let mut frame = vec![0; usize::try_from(size).ok()?];
    read.read_exact(&mut frame).await.ok()?;
    Some(())
}

#[tokio::test(start_paused = true)]
async fn a_client_that_reads_no_answer_is_closed_and_its_room_given_back() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = serving().await;
    let deaf = serving.connect().await;
    let (mut answers_in, mut requests_out) = tokio::io::split(deaf.0);
    let requests: Vec<u8> = (0..2000)
        .flat_map(|id| api_versions_request(3, id).to_vec())
        .collect();
    tokio::spawn(async move {
        let _ = requests_out.write_all(&requests).await;
    });
    sleep(Duration::from_secs(5)).await;
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(
        held > 0.0,
        "the requests whose answers cannot be sent hold room"
    );
    sleep(Duration::from_secs(6)).await;
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(held < 1.0, "{held} bytes still held");
    let mut answers = 0;
    while let Ok(Some(())) = timeout(Duration::from_secs(1), skip_frame(&mut answers_in)).await {
        answers += 1;
    }
    let closed = timeout(Duration::from_secs(1), skip_frame(&mut answers_in)).await;
    assert_eq!(
        closed,
        Ok(None),
        "after {answers} answers the connection is closed"
    );
    assert!(answers < 2000, "all {answers} answers were sent");
}

/// The gate of fetched records of every broker below.
const FETCH_LIMIT: usize = 4 * MIB;

/// The bytes of the one record of each batch below: four of them fit the fetch gate, five do not.
const BATCH: usize = 900 * 1024;

/// The gauge of the fetched bytes held.
const FETCH_HELD: &str = "kafka_fetch_bytes_held";

/// A broker with `sizes` records, one to a batch, in partition 0 of topic `t`, offsets 0 and up.
async fn logged(request_limit: usize, sizes: &[usize]) -> (Serving, Conn) {
    let (serving, mut conn) =
        with_topic(Serving::with_limits(request_limit, FETCH_LIMIT).await).await;
    for &size in sizes {
        conn.send(&framed(sized(size, 30_000))).await;
        assert_eq!(
            answered(&mut conn).await,
            Some(0),
            "a batch of {size} bytes"
        );
    }
    (serving, conn)
}

/// A fetch of the one batch at `offset`, waiting up to `max_wait_ms` for it.
pub fn fetch_frame(offset: i64, max_wait_ms: i32) -> Bytes {
    let partitions = [(0, offset, 1)];
    let asked = [Asked {
        name: "t",
        id: [0; 16],
        partitions: &partitions,
    }];
    let limits = Limits {
        max_wait_ms,
        min_bytes: 1,
        max_bytes: i32::try_from(16 * MIB).unwrap(),
    };
    let header = Header::Request {
        api_key: 1,
        api_version: 11,
        correlation_id: 1,
        client_id: Some("app".to_owned()),
    };
    Frame::request(header, fetch_request(&asked, limits, 0).into()).unwrap()
}

/// The code and the base offsets of the batches of partition 0 of the fetch answer read from
/// `conn`; `None` when it closed.
pub async fn fetched(conn: &mut Conn) -> Option<(i16, Vec<i64>)> {
    let frame = conn.read_frame().await?;
    let frame = Frame::response_from_bytes(frame, 1, 11).unwrap();
    let Ok(answer) = FetchResponse::try_from(frame.body) else {
        panic!("not a fetch answer");
    };
    let topics = answer.responses.unwrap_or_default();
    let partition = &topics[0].partitions.clone().unwrap_or_default()[0];
    let batches = partition.records.iter().flat_map(|r| &r.batches);
    Some((
        partition.error_code,
        batches.map(|batch| batch.base_offset).collect(),
    ))
}

/// New connections that each fetch the batch at one of `offsets`, 100 ms apart, and read nothing.
async fn fetching(serving: &Serving, offsets: std::ops::Range<i64>) -> Vec<Conn> {
    let mut conns = Vec::new();
    for offset in offsets {
        let mut conn = serving.connect().await;
        conn.send(&fetch_frame(offset, 0)).await;
        conns.push(conn);
        sleep(Duration::from_millis(100)).await;
    }
    conns
}

/// Whether `conn` has no answer for a second, so that nothing of one is lost by looking.
async fn waits(conn: &mut Conn) -> bool {
    timeout(Duration::from_secs(1), conn.read_frame())
        .await
        .is_err()
}

/// The answer of `conn`, which must come within `seconds`.
async fn soon(conn: &mut Conn, seconds: u64) -> Option<(i16, Vec<i64>)> {
    let answer = timeout(Duration::from_secs(seconds), fetched(conn)).await;
    answer.expect("an answer in time")
}

#[tokio::test(start_paused = true)]
async fn clients_that_read_no_answer_hold_the_fetch_limit_and_the_next_answers_wait() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = logged(128 * MIB, &[BATCH; 8]).await;
    let limit = value(&metrics, "kafka_fetch_bytes_limit");
    assert!(
        (limit - bytes(FETCH_LIMIT)).abs() < 1.0,
        "the limit is {limit}"
    );
    let (sampling, most) = most_held(&metrics, FETCH_HELD);
    let mut conns = fetching(&serving, 0..6).await;
    sleep(Duration::from_secs(2)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(
        (bytes(7 * BATCH / 2)..=bytes(FETCH_LIMIT)).contains(&held),
        "{held} bytes held against {FETCH_LIMIT}"
    );
    assert!(waits(&mut conns[4]).await, "the fifth answer waits");
    assert!(waits(&mut conns[5]).await, "the sixth answer waits");
    assert_eq!(soon(&mut conns[0], 2).await, Some((0, vec![0])));
    sleep(Duration::from_millis(200)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(
        held >= bytes(7 * BATCH / 2),
        "{held} bytes held: the fifth answer took the room"
    );
    assert!(waits(&mut conns[5]).await, "the sixth answer still waits");
    assert_eq!(soon(&mut conns[4], 2).await, Some((0, vec![4])));
    assert_eq!(soon(&mut conns[5], 2).await, Some((0, vec![5])));
    for (offset, conn) in conns.iter_mut().enumerate().take(4).skip(1) {
        let offset = i64::try_from(offset).unwrap();
        assert_eq!(soon(conn, 2).await, Some((0, vec![offset])));
    }
    sleep(Duration::from_millis(200)).await;
    sampling.abort();
    let most = *most.lock().unwrap();
    assert!(
        most <= bytes(FETCH_LIMIT),
        "{most} bytes held against {FETCH_LIMIT}"
    );
    let held = value(&metrics, FETCH_HELD);
    assert!(held < 1.0, "{held} bytes still held");
}

#[tokio::test(start_paused = true)]
async fn an_answer_larger_than_the_fetch_limit_goes_out_alone() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = logged(128 * MIB, &[BATCH, 6 * MIB]).await;
    let mut small = fetching(&serving, 0..1).await;
    let mut large = fetching(&serving, 1..2).await;
    sleep(Duration::from_secs(2)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(
        held <= bytes(BATCH + 2048),
        "{held} bytes held: the small answer only"
    );
    assert!(
        waits(&mut large[0]).await,
        "the large answer waits for the small one"
    );
    assert_eq!(soon(&mut small[0], 2).await, Some((0, vec![0])));
    sleep(Duration::from_millis(200)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(
        (bytes(FETCH_LIMIT) - held).abs() < 1.0,
        "the large answer holds {held} bytes, alone, against {FETCH_LIMIT}"
    );
    assert_eq!(soon(&mut large[0], 5).await, Some((0, vec![1])));
    sleep(Duration::from_millis(200)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(held < 1.0, "{held} bytes still held");
}

#[tokio::test(start_paused = true)]
async fn a_connection_that_closes_gives_its_fetch_room_back() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = logged(128 * MIB, &[BATCH; 8]).await;
    let conns = fetching(&serving, 0..4).await;
    sleep(Duration::from_secs(2)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(held >= bytes(7 * BATCH / 2), "{held} bytes held");
    drop(conns);
    sleep(Duration::from_secs(1)).await;
    let held = value(&metrics, FETCH_HELD);
    assert!(held < 1.0, "{held} bytes still held after the clients left");
    let mut next = fetching(&serving, 4..5).await;
    assert_eq!(soon(&mut next[0], 2).await, Some((0, vec![4])));
}

#[tokio::test(start_paused = true)]
async fn while_the_fetch_gate_is_full_a_connection_that_fetched_reads_no_request() {
    let (_recorder, _) = recorder();
    let (serving, _conn) = logged(128 * MIB, &[BATCH; 8]).await;
    let mut fetcher = serving.connect().await;
    fetcher.send(&fetch_frame(8, 0)).await;
    assert_eq!(soon(&mut fetcher, 2).await, Some((0, vec![])));
    let mut conns = fetching(&serving, 0..5).await;
    sleep(Duration::from_secs(1)).await;
    fetcher.send(&api_versions_request(3, 9)).await;
    assert!(
        waits(&mut fetcher).await,
        "the request is not read while the gate is full"
    );
    assert_eq!(soon(&mut conns[0], 2).await, Some((0, vec![0])));
    let answer = timeout(Duration::from_secs(2), fetcher.read_frame()).await;
    assert!(
        matches!(answer, Ok(Some(_))),
        "the request is read once there is room"
    );
}

#[tokio::test(start_paused = true)]
async fn an_empty_fetch_answer_is_sent_while_the_fetch_gate_is_full() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = logged(128 * MIB, &[BATCH; 8]).await;
    let mut idle = serving.connect().await;
    idle.send(&fetch_frame(8, 3_000)).await;
    let mut conns = fetching(&serving, 0..5).await;
    assert!(waits(&mut conns[4]).await, "the gate is full");
    assert_eq!(
        soon(&mut idle, 5).await,
        Some((0, vec![])),
        "the empty answer"
    );
    let held = value(&metrics, FETCH_HELD);
    assert!(
        held >= bytes(7 * BATCH / 2),
        "{held} bytes held when it was sent"
    );
    assert!(waits(&mut conns[4]).await, "the gate is still full");
}

#[tokio::test(start_paused = true)]
async fn produce_is_not_held_up_by_a_full_fetch_gate() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = logged(128 * MIB, &[BATCH; 8]).await;
    let mut producer = serving.connect().await;
    let mut conns = fetching(&serving, 0..5).await;
    assert!(waits(&mut conns[4]).await, "the gate is full");
    producer.send(&framed(sized(1024, 30_000))).await;
    let answer = timeout(Duration::from_secs(3), answered(&mut producer)).await;
    assert_eq!(
        answer,
        Ok(Some(0)),
        "the produce is stored while the gate is full"
    );
    let held = value(&metrics, FETCH_HELD);
    assert!(held >= bytes(7 * BATCH / 2), "{held} bytes held");
}

#[tokio::test(start_paused = true)]
async fn fetch_is_not_held_up_by_request_bytes_below_their_limit() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, _conn) = logged(LIMIT, &[BATCH; 2]).await;
    serving.bucket.slow_puts([Duration::from_secs(5); 3]);
    let mut producers = Vec::new();
    for _ in 0..3 {
        let mut producer = serving.connect().await;
        producer.send(&framed(sized(MIB, 30_000))).await;
        producers.push(producer);
    }
    sleep(Duration::from_millis(100)).await;
    let held = value(&metrics, "kafka_request_bytes_held");
    assert!(held >= bytes(3 * MIB), "{held} request bytes held");
    let mut consumer = serving.connect().await;
    consumer.send(&fetch_frame(0, 0)).await;
    assert_eq!(soon(&mut consumer, 1).await, Some((0, vec![0])));
    for producer in &mut producers {
        assert_eq!(answered(producer).await, Some(0));
    }
}
