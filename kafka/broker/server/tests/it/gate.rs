//! The read gate: a broker holds at most its limit of request bytes. Past it, connections wait
//! before they read the next request and new connections wait to be accepted; nothing is refused.
use crate::common::{Conn, Serving, api_versions_request};
use crate::topics::{create, creates, topic, with_configs};
use bytes::Bytes;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{Frame, Header, ProduceRequest, ProduceResponse};
use metrics_exporter_prometheus::{PrometheusBuilder, PrometheusHandle, PrometheusRecorder};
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

/// A recorder for this test's thread, and the way to read it.
fn recorder() -> (PrometheusRecorder, PrometheusHandle) {
    let recorder = PrometheusBuilder::new().build_recorder();
    let handle = recorder.handle();
    (recorder, handle)
}

/// The value of the metric `name` without labels, 0 when it was never recorded.
fn value(metrics: &PrometheusHandle, name: &str) -> f64 {
    let text = metrics.render();
    let found = text
        .lines()
        .find_map(|line| line.strip_prefix(name)?.strip_prefix(' '));
    found.map_or(0.0, |v| v.parse().unwrap())
}

/// A broker with the gate, and topic `t` that takes batches of up to 8 MiB.
async fn serving() -> (Serving, Conn) {
    let serving = Serving::limited(LIMIT).await;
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
fn sized(bytes: usize, timeout_ms: i32) -> ProduceRequest {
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
fn framed(request: ProduceRequest) -> Bytes {
    let header = Header::Request {
        api_key: 0,
        api_version: 11,
        correlation_id: 1,
        client_id: Some("app".to_owned()),
    };
    Frame::request(header, request.into()).unwrap()
}

/// The code of partition 0 of the answer read from `conn`; `None` when it closed.
async fn answered(conn: &mut Conn) -> Option<i16> {
    let frame = conn.read_frame().await?;
    let frame = Frame::response_from_bytes(frame, 0, 11).unwrap();
    let Ok(answer) = ProduceResponse::try_from(frame.body) else {
        panic!("not a produce answer");
    };
    let topics = answer.responses.unwrap_or_default();
    Some(topics[0].partition_responses.clone().unwrap_or_default()[0].error_code)
}

/// Reads the bytes held every 50 ms until aborted, and keeps the most.
fn most_held(metrics: &PrometheusHandle) -> (JoinHandle<()>, Arc<Mutex<f64>>) {
    let most = Arc::new(Mutex::new(0.0_f64));
    let (metrics, kept) = (metrics.clone(), Arc::clone(&most));
    let sampling = tokio::spawn(async move {
        loop {
            let held = value(&metrics, "kafka_request_bytes_held");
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
    let (sampling, most) = most_held(&metrics);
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
    let (sampling, most) = most_held(&metrics);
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
    let (sampling, most) = most_held(&metrics);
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
