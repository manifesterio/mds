//! Produce through a connection: pipelined requests in one file and answered in order, acks=0,
//! the codes of the whole request, how long an answer waits, the versions served, the timestamps
//! a topic asks for, and the topics of a request read together.
use crate::common::{Conn, EPOCH_MS, Serving, api_versions_request, decode_answer};
use crate::topics::{create, create_ok, creates, topic, with_configs};
use bytes::Bytes;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{ErrorCode, Frame, Header, ProduceRequest, ProduceResponse};
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// A batch of `count` records, of a producer that is not idempotent.
fn records(count: i32) -> deflated::Frame {
    let mut builder = inflated::Batch::builder().last_offset_delta(count - 1);
    for offset in 0..count {
        let value = Some(Bytes::from_static(b"value"));
        builder = builder.record(Record::builder().offset_delta(offset).value(value));
    }
    let batch = deflated::Batch::try_from(builder.build().unwrap()).unwrap();
    deflated::Frame {
        batches: vec![batch],
    }
}

/// A request with `acks` that sends `count` records to each of `partitions` of `topic`.
fn request(acks: i16, topic: &str, partitions: &[i32], count: i32) -> ProduceRequest {
    let data = partitions.iter().map(|&index| {
        PartitionProduceData::default()
            .index(index)
            .records(Some(records(count)))
    });
    let topic = TopicProduceData::default()
        .name(topic.to_owned())
        .partition_data(Some(data.collect()));
    let mut request = ProduceRequest::default().topic_data(Some(vec![topic]));
    request.acks = acks;
    request.timeout_ms = 30_000;
    request
}

/// The frame of `request` at `version`, with `correlation_id`.
fn framed(version: i16, correlation_id: i32, request: ProduceRequest) -> Bytes {
    let header = Header::Request {
        api_key: 0,
        api_version: version,
        correlation_id,
        client_id: Some("app".to_owned()),
    };
    Frame::request(header, request.into()).unwrap()
}

/// The correlation id and the answer of a produce at `version`.
async fn read_answer(conn: &mut Conn, version: i16) -> (i32, ProduceResponse) {
    let frame = conn
        .read_frame()
        .await
        .expect("an answer, not a closed connection");
    let frame = Frame::response_from_bytes(frame, 0, version).unwrap();
    let correlation_id = frame.correlation_id().unwrap();
    let Ok(answer) = ProduceResponse::try_from(frame.body) else {
        panic!("not a produce answer");
    };
    (correlation_id, answer)
}

/// Each partition's (index, code, base offset), in the answer's order.
fn codes(answer: &ProduceResponse) -> Vec<(String, i32, i16, i64)> {
    let topics = answer.responses.iter().flatten();
    topics
        .flat_map(|t| {
            let partitions = t.partition_responses.iter().flatten();
            partitions.map(|p| (t.name.clone(), p.index, p.error_code, p.base_offset))
        })
        .collect()
}

fn row(topic: &str, index: i32, code: ErrorCode, offset: i64) -> (String, i32, i16, i64) {
    (topic.to_owned(), index, code.into(), offset)
}

async fn closed(conn: &mut Conn) -> bool {
    conn.read_frame().await.is_none()
}

#[tokio::test(start_paused = true)]
async fn pipelined_produces_of_one_connection_go_in_one_file_and_are_answered_in_order() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    let mut sent = Vec::new();
    for (correlation_id, partition) in [(1, 0), (2, 1), (3, 0)] {
        sent.extend_from_slice(&framed(
            11,
            correlation_id,
            request(1, "t", &[partition], 2),
        ));
    }
    conn.send(&sent).await;
    let mut answers = Vec::new();
    for _ in 0..3 {
        let (correlation_id, answer) = read_answer(&mut conn, 11).await;
        answers.push((correlation_id, codes(&answer)));
    }
    let expected = vec![
        (1, vec![row("t", 0, ErrorCode::None, 0)]),
        (2, vec![row("t", 1, ErrorCode::None, 0)]),
        (3, vec![row("t", 0, ErrorCode::None, 2)]),
    ];
    assert_eq!(answers, expected);
    assert_eq!(serving.bucket.attempts().len(), 1, "one file");
}

#[tokio::test(start_paused = true)]
async fn a_request_after_a_produce_is_handled_while_the_produce_waits() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    serving.bucket.slow_puts([Duration::from_secs(2)]);
    let mut sent = framed(11, 1, request(-1, "t", &[0], 1)).to_vec();
    sent.extend_from_slice(&api_versions_request(3, 2));
    let started = Instant::now();
    conn.send(&sent).await;
    let (correlation_id, answer) = read_answer(&mut conn, 11).await;
    assert_eq!(
        (correlation_id, codes(&answer)),
        (1, vec![row("t", 0, ErrorCode::None, 0)])
    );
    let frame = conn.read_frame().await.unwrap();
    assert_eq!(
        decode_answer(frame, 3).0,
        2,
        "answered in order, at once after the produce"
    );
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[tokio::test(start_paused = true)]
async fn acks_0_is_not_answered_and_its_batch_is_stored() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    let mut sent = framed(11, 1, request(0, "t", &[0], 3)).to_vec();
    sent.extend_from_slice(&api_versions_request(3, 2));
    conn.send(&sent).await;
    let frame = conn.read_frame().await.unwrap();
    assert_eq!(
        decode_answer(frame, 3).0,
        2,
        "only the request after the produce is answered"
    );
    sleep(Duration::from_secs(1)).await;
    assert_eq!(serving.bucket.attempts().len(), 1);
    let produced = request(1, "t", &[0], 1);
    let answer = conn.call("app", 11, produced).await;
    assert_eq!(codes(&answer), [row("t", 0, ErrorCode::None, 3)]);
}

#[tokio::test(start_paused = true)]
async fn acks_0_with_an_error_closes_the_connection() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    conn.send(&framed(11, 1, request(0, "t", &[0, 5], 1))).await;
    assert!(closed(&mut conn).await, "the connection stays open");
}

#[tokio::test(start_paused = true)]
async fn bad_acks_and_transactions_are_refused_for_every_partition() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    let answer = conn.call("app", 11, request(2, "t", &[0, 1], 1)).await;
    let refused = |code| vec![row("t", 0, code, -1), row("t", 1, code, -1)];
    assert_eq!(codes(&answer), refused(ErrorCode::InvalidRequiredAcks));

    let mut transactional = request(1, "t", &[0, 1], 1);
    transactional.transactional_id = Some("tx".to_owned());
    let answer = conn.call("app", 11, transactional).await;
    assert_eq!(
        codes(&answer),
        refused(ErrorCode::TransactionalIdAuthorizationFailed)
    );

    let mut batch = request(1, "t", &[0, 1], 1);
    let mut frame = records(1);
    frame.batches[0].attributes |= 16;
    frame.batches[0].crc = frame.batches[0].computed_crc();
    let topics = batch.topic_data.as_mut().unwrap();
    topics[0].partition_data.as_mut().unwrap()[1].records = Some(frame);
    let answer = conn.call("app", 11, batch).await;
    assert_eq!(
        codes(&answer),
        refused(ErrorCode::TransactionalIdAuthorizationFailed)
    );
    assert!(serving.bucket.attempts().is_empty(), "nothing was stored");
}

#[tokio::test(start_paused = true)]
async fn an_answer_waits_at_least_5_s_whatever_timeout_ms_says() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    serving
        .bucket
        .slow_puts([Duration::from_secs(3), Duration::from_secs(8)]);
    let mut quick = request(1, "t", &[0], 1);
    quick.timeout_ms = 0;
    let answer = conn.call("app", 11, quick.clone()).await;
    assert_eq!(codes(&answer), [row("t", 0, ErrorCode::None, 0)]);
    let started = Instant::now();
    let answer = conn.call("app", 11, quick).await;
    assert_eq!(
        codes(&answer),
        [row("t", 0, ErrorCode::RequestTimedOut, -1)]
    );
    let waited = started.elapsed();
    assert!(
        (Duration::from_secs(5)..Duration::from_millis(5_100)).contains(&waited),
        "answered after {waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn produce_is_advertised_from_version_0_and_versions_0_to_2_close_the_connection() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let (_, answer) = conn.api_versions(3, 1).await;
    let produce = answer
        .api_keys
        .unwrap_or_default()
        .into_iter()
        .find(|k| k.api_key == 0);
    let range = produce.map(|k| (k.min_version, k.max_version));
    assert_eq!(range, Some((0, 11)));
    create_ok(&mut conn, &["t"], 1).await;
    let v3 = conn.call("app", 3, request(1, "t", &[0], 1)).await;
    assert_eq!(codes(&v3), [row("t", 0, ErrorCode::None, 0)]);
    conn.send(&framed(2, 9, request(1, "t", &[0], 1))).await;
    assert!(
        closed(&mut conn).await,
        "a produce of version 2 was answered"
    );
}

/// A batch of one record at `timestamp`.
fn timed(timestamp: i64) -> deflated::Frame {
    let record = Record::builder().value(Some(Bytes::from_static(b"value")));
    let batch = inflated::Batch::builder()
        .base_timestamp(timestamp)
        .max_timestamp(timestamp)
        .record(record)
        .build()
        .unwrap();
    deflated::Frame {
        batches: vec![deflated::Batch::try_from(batch).unwrap()],
    }
}

/// A request that sends `records` to partition 0 of `topic`.
fn sending(topic: &str, records: deflated::Frame) -> ProduceRequest {
    let mut request = request(1, topic, &[0], 1);
    let topics = request.topic_data.as_mut().unwrap();
    topics[0].partition_data.as_mut().unwrap()[0].records = Some(records);
    request
}

/// Creates topic `name` of one partition with `configs`.
async fn create_with(conn: &mut Conn, name: &str, configs: &[(&str, Option<&str>)]) {
    let created = create(
        conn,
        7,
        creates(
            vec![with_configs(topic(name, 1, 1), configs)],
            30_000,
            false,
        ),
    )
    .await;
    assert_eq!(created[0].error_code, 0, "creating {name}: {created:?}");
}

/// The broker's wall clock now, as the fake keeps it.
fn wall_ms(started: Instant) -> i64 {
    i64::try_from(EPOCH_MS + u64::try_from(started.elapsed().as_millis()).unwrap()).unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_log_append_time_topic_answers_the_time_it_stamped() {
    let started = Instant::now();
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_with(
        &mut conn,
        "stamped",
        &[("message.timestamp.type", Some("LogAppendTime"))],
    )
    .await;
    create_ok(&mut conn, &["created"], 1).await;
    let before = wall_ms(started);
    let answer = conn.call("app", 11, sending("stamped", timed(5))).await;
    let partition = &answer.responses.unwrap()[0]
        .partition_responses
        .clone()
        .unwrap()[0];
    assert_eq!(partition.error_code, 0);
    let stamped = partition.log_append_time_ms.unwrap();
    assert!(
        (before - 100..before + 300).contains(&stamped),
        "stamped {stamped}, the clock was {before}"
    );
    let answer = conn.call("app", 11, sending("created", timed(5))).await;
    let partition = &answer.responses.unwrap()[0]
        .partition_responses
        .clone()
        .unwrap()[0];
    assert_eq!(
        (partition.error_code, partition.log_append_time_ms),
        (0, Some(-1))
    );
}

#[tokio::test(start_paused = true)]
async fn a_record_out_of_bounds_is_refused_and_named_from_version_8() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_with(
        &mut conn,
        "bounded",
        &[("message.timestamp.after.max.ms", Some("1000"))],
    )
    .await;
    let future = 10_000_000;
    let answer = conn.call("app", 8, sending("bounded", timed(future))).await;
    let partition = &answer.responses.unwrap()[0]
        .partition_responses
        .clone()
        .unwrap()[0];
    assert_eq!(partition.error_code, i16::from(ErrorCode::InvalidTimestamp));
    let errors = partition.record_errors.clone().unwrap_or_default();
    let named: Vec<i32> = errors.iter().map(|e| e.batch_index).collect();
    assert_eq!(named, [0], "{errors:?}");
    let message = errors[0]
        .batch_index_error_message
        .clone()
        .unwrap_or_default();
    assert!(
        message.starts_with("Timestamp 10000000 of message with offset 0 is out of range"),
        "{message}"
    );
    assert_eq!(
        partition.error_message.as_deref(),
        Some("One or more records have been rejected due to invalid timestamp")
    );
    let answer = conn.call("app", 7, sending("bounded", timed(future))).await;
    let partition = &answer.responses.unwrap()[0]
        .partition_responses
        .clone()
        .unwrap()[0];
    assert_eq!(partition.error_code, i16::from(ErrorCode::InvalidTimestamp));
    let errors = partition.record_errors.clone().unwrap_or_default();
    assert!(
        errors.is_empty(),
        "no record errors before version 8: {errors:?}"
    );
    assert!(serving.bucket.attempts().is_empty(), "nothing was stored");
}

#[tokio::test(start_paused = true)]
async fn the_topics_of_a_request_are_read_together_and_queued_in_its_order() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["a", "b", "c"], 1).await;
    let before = serving.fake.transact_reads().len();
    let mut produced = request(1, "a", &[0], 1);
    let topics = produced.topic_data.as_mut().unwrap();
    for name in ["b", "nope", "c"] {
        let mut more = topics[0].clone();
        more.name = name.to_owned();
        topics.push(more);
    }
    let answer = conn.call("app", 11, produced).await;
    let expected = [
        row("a", 0, ErrorCode::None, 0),
        row("b", 0, ErrorCode::None, 0),
        row("nope", 0, ErrorCode::UnknownTopicOrPartition, -1),
        row("c", 0, ErrorCode::None, 0),
    ];
    assert_eq!(codes(&answer), expected);
    let reads = serving.fake.transact_reads()[before..].to_vec();
    let catalog = reads
        .iter()
        .filter(|keys| keys[0].starts_with(b"tn/") || keys[0].starts_with(b"t/"));
    let sizes: Vec<usize> = catalog.map(Vec::len).collect();
    assert_eq!(
        sizes,
        [4, 3],
        "the names, then the records, of all the topics at once"
    );
}
