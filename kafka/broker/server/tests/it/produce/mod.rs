//! Produce through a connection: pipelined requests in one file and answered in order, acks=0,
//! the codes of the whole request, how long an answer waits, the versions served, the timestamps
//! a topic asks for, the topics of a request read together, and batches that claim huge record
//! counts.
pub mod producer_ids;
pub mod writer;

use crate::common::{Conn, EPOCH_MS, Serving, api_versions_request, decode_answer};
use crate::fetch::{Asked, Limits, fetch_request};
use crate::topics::{create, create_ok, creates, delete, deletes_by_name, topic, with_configs};
use bytes::Bytes;
use mds_kafka_protocol::produce_request::{PartitionProduceData, TopicProduceData};
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{
    ErrorCode, FetchResponse, Frame, Header, ProduceRequest, ProduceResponse,
};
use producer_ids::init;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// A batch of `count` records, of a producer that is not idempotent.
pub fn records(count: i32) -> deflated::Frame {
    records_of(count, b"value")
}

/// A batch of `count` records that each hold `value`, of a producer that is not idempotent.
pub fn records_of(count: i32, value: &'static [u8]) -> deflated::Frame {
    let mut builder = inflated::Batch::builder().last_offset_delta(count - 1);
    for offset in 0..count {
        let value = Some(Bytes::from_static(value));
        builder = builder.record(Record::builder().offset_delta(offset).value(value));
    }
    let batch = deflated::Batch::try_from(builder.build().unwrap()).unwrap();
    deflated::Frame {
        batches: vec![batch],
    }
}

/// A request with `acks` that sends `count` records to each of `partitions` of `topic`.
pub fn request(acks: i16, topic: &str, partitions: &[i32], count: i32) -> ProduceRequest {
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

/// The high watermark of partition 0 of the topic numbered `num`, as stored.
fn high_watermark(serving: &Serving, num: u64) -> Option<Vec<u8>> {
    serving.fake.value(format!("d/{num}/0/l").as_bytes())
}

/// A broker keeps a topic it looked up for 2 s: a produce in that time after the topic was deleted
/// and created again may still take the deleted one. Its commit finds that topic gone, so it is
/// answered `UNKNOWN_TOPIC_OR_PARTITION` and stores nothing; sent again, it is stored in the new
/// topic.
#[tokio::test(start_paused = true)]
async fn a_produce_that_takes_a_deleted_topic_is_refused_stores_nothing_and_its_retry_is_stored() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    let answer = conn.call("app", 11, request(1, "t", &[0], 2)).await;
    assert_eq!(codes(&answer), [row("t", 0, ErrorCode::None, 0)]);
    let deleted = delete(&mut conn, 3, deletes_by_name(&["t"], 30_000)).await;
    assert_eq!(deleted[0].2, 0, "{deleted:?}");
    create_ok(&mut conn, &["t"], 1).await;
    let old = high_watermark(&serving, 1);
    assert!(old.is_some(), "the deleted topic is numbered 1");
    let refused = conn.call("app", 11, request(1, "t", &[0], 1)).await;
    assert_eq!(
        codes(&refused),
        [row("t", 0, ErrorCode::UnknownTopicOrPartition, -1)]
    );
    assert_eq!(
        high_watermark(&serving, 1),
        old,
        "nothing stored in the deleted topic"
    );
    assert_eq!(
        high_watermark(&serving, 2),
        None,
        "nothing stored in the new topic"
    );
    let again = conn.call("app", 11, request(1, "t", &[0], 1)).await;
    assert_eq!(codes(&again), [row("t", 0, ErrorCode::None, 0)]);
}

/// A batch of 2 records of the idempotent producer `producer`, from sequence `sequence`.
pub fn sequenced(producer: i64, sequence: i32) -> deflated::Frame {
    let mut frame = records(2);
    let batch = &mut frame.batches[0];
    (batch.producer_id, batch.producer_epoch) = (producer, 0);
    batch.base_sequence = sequence;
    batch.crc = batch.computed_crc();
    frame
}

/// Kafka 3.9.1 can name a leader for a new topic before it takes writes (KAFKA-14313), and a later
/// batch in flight is then stored first (KAFKA-14312).
#[tokio::test(start_paused = true)]
async fn a_new_topic_takes_its_first_write_at_once_through_a_broker_that_did_not_create_it() {
    let creating = Serving::start().await;
    let producing = creating.beside(1).await;
    let (mut admin, mut conn) = (creating.connect().await, producing.connect().await);
    let (code, producer, _) = init(&mut conn, 5, None, (-1, -1)).await;
    assert_eq!(code, 0);
    for name in ["a", "b", "c"] {
        let unknown = conn.call("app", 11, request(1, name, &[0], 1)).await;
        assert_eq!(
            codes(&unknown),
            [row(name, 0, ErrorCode::UnknownTopicOrPartition, -1)]
        );
        create_ok(&mut admin, &[name], 1).await;
        let mut sent = Vec::new();
        for (correlation_id, sequence) in [(1, 0), (2, 2)] {
            let batch = sending(name, sequenced(producer, sequence));
            sent.extend_from_slice(&framed(11, correlation_id, batch));
        }
        conn.send(&sent).await;
        for (correlation_id, offset) in [(1, 0), (2, 2)] {
            let (answered, answer) = read_answer(&mut conn, 11).await;
            assert_eq!(
                (answered, codes(&answer)),
                (correlation_id, vec![row(name, 0, ErrorCode::None, offset)])
            );
        }
    }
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

/// An entry of a message set of format `magic`, 0 or 1, at offset `offset`. Its CRC is left at 0:
/// a broker refuses such a set by its format before it reads the CRC, as Kafka does.
fn legacy(magic: u8, offset: i64, key: Option<&[u8]>, value: &[u8]) -> Vec<u8> {
    let length = |bytes: &[u8]| i32::try_from(bytes.len()).unwrap().to_be_bytes();
    let mut message = vec![0, 0, 0, 0, magic, 0];
    if magic == 1 {
        message.extend(0_i64.to_be_bytes());
    }
    match key {
        Some(key) => {
            message.extend(length(key));
            message.extend(key);
        }
        None => message.extend((-1_i32).to_be_bytes()),
    }
    message.extend(length(value));
    message.extend(value);
    let mut entry = offset.to_be_bytes().to_vec();
    entry.extend(length(&message));
    entry.extend(message);
    entry
}

/// Appends `n` as an unsigned varint.
fn uvarint(out: &mut Vec<u8>, mut n: usize) {
    while n >= 0x80 {
        out.push(u8::try_from(n & 0x7f).unwrap() | 0x80);
        n >>= 7;
    }
    out.push(u8::try_from(n).unwrap());
}

/// A produce request at `version`, 3 to 11, with `acks`, that sends each partition of `topic` its
/// record set as raw bytes, encoded by hand so that a set may be of any format.
fn raw_produce(version: i16, acks: i16, topic: &str, sets: &[(i32, Vec<u8>)]) -> Vec<u8> {
    let flexible = version >= 9;
    let count = |out: &mut Vec<u8>, n: usize| {
        if flexible {
            uvarint(out, n + 1);
        } else {
            out.extend(i32::try_from(n).unwrap().to_be_bytes());
        }
    };
    let mut body = Vec::new();
    body.extend(0_i16.to_be_bytes());
    body.extend(version.to_be_bytes());
    body.extend(1_i32.to_be_bytes());
    body.extend(3_i16.to_be_bytes());
    body.extend(b"app");
    if flexible {
        body.extend([0, 0]);
    } else {
        body.extend((-1_i16).to_be_bytes());
    }
    body.extend(acks.to_be_bytes());
    body.extend(30_000_i32.to_be_bytes());
    count(&mut body, 1);
    if flexible {
        uvarint(&mut body, topic.len() + 1);
    } else {
        body.extend(i16::try_from(topic.len()).unwrap().to_be_bytes());
    }
    body.extend(topic.as_bytes());
    count(&mut body, sets.len());
    for (index, set) in sets {
        body.extend(index.to_be_bytes());
        count(&mut body, set.len());
        body.extend(set);
        if flexible {
            body.push(0);
        }
    }
    if flexible {
        body.extend([0, 0]);
    }
    let mut frame = i32::try_from(body.len()).unwrap().to_be_bytes().to_vec();
    frame.extend(body);
    frame
}

/// The bytes of a batch of `count` records of a producer that is not idempotent.
fn v2_set(count: i32) -> Vec<u8> {
    Bytes::from(records(count).batches.remove(0)).to_vec()
}

/// Message sets of formats 0 and 1, as clients that do not know format 2 send them, by name: one
/// message of each format, with no key and with a key starting with each byte, of 66 to 75 bytes
/// and of 36 to 45 bytes (shorter than a format-2 batch header); several messages in a set; and
/// an old message before a format-2 batch.
fn legacy_sets() -> Vec<(&'static str, Vec<Vec<u8>>)> {
    let mut keys: Vec<Option<Vec<u8>>> = vec![None];
    keys.extend((0..=u8::MAX).map(|first| Some(vec![first])));
    let one = |value: &[u8]| {
        let each = |magic| {
            keys.iter()
                .map(move |key| legacy(magic, 0, key.as_deref(), value))
        };
        each(0).chain(each(1)).collect::<Vec<_>>()
    };
    let several = |magic| {
        let messages = (0..3).map(|offset| legacy(magic, offset, Some(b"t"), b"xxxxxxxxxx"));
        messages.flatten().collect::<Vec<u8>>()
    };
    let mut before_v2 = legacy(0, 0, Some(b"t"), b"xxxxxxxxxx");
    before_v2.extend(v2_set(1));
    vec![
        ("over 61 bytes", one(&[b'x'; 40])),
        ("under 61 bytes", one(b"xxxxxxxxxx")),
        ("several", vec![several(0), several(1), before_v2]),
    ]
}

#[tokio::test(start_paused = true)]
async fn old_format_message_sets_are_invalid_record_and_the_rest_of_the_request_is_stored() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let sets = legacy_sets();
    let good = i32::try_from(sets.iter().map(|(_, s)| s.len()).max().unwrap()).unwrap();
    create_ok(&mut conn, &["t"], good + 1).await;
    let mut stored = 0;
    for version in [3, 8, 11] {
        for acks in [-1, 1] {
            for (name, legacy) in &sets {
                let mut sent: Vec<(i32, Vec<u8>)> = (0..).zip(legacy.iter().cloned()).collect();
                sent.push((good, v2_set(1)));
                conn.send(&raw_produce(version, acks, "t", &sent)).await;
                let (_, answer) = read_answer(&mut conn, version).await;
                let mut expected: Vec<_> = (0..)
                    .take(legacy.len())
                    .map(|index| row("t", index, ErrorCode::InvalidRecord, -1))
                    .collect();
                expected.push(row("t", good, ErrorCode::None, stored));
                let answered = codes(&answer);
                let wrong: Vec<_> = answered.iter().filter(|a| !expected.contains(a)).collect();
                assert!(
                    answered.len() == expected.len() && wrong.is_empty(),
                    "{name}, v{version}, acks {acks}: {} answers, these wrong: {wrong:?}",
                    answered.len()
                );
                stored += 1;
            }
        }
    }
    let (correlation_id, _) = conn.api_versions(3, 5).await;
    assert_eq!(correlation_id, 5, "the connection serves the next request");
}

#[tokio::test(start_paused = true)]
async fn an_old_format_message_set_with_acks_0_closes_the_connection_and_the_rest_is_stored() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    let short = legacy(0, 0, Some(b"t"), b"xxxxxxxxxx");
    conn.send(&raw_produce(11, 0, "t", &[(0, short), (1, v2_set(1))]))
        .await;
    assert!(closed(&mut conn).await, "the connection stays open");
    let mut conn = serving.connect().await;
    let answer = conn.call("app", 11, request(1, "t", &[1], 1)).await;
    assert_eq!(
        codes(&answer),
        [row("t", 1, ErrorCode::None, 1)],
        "the batch of partition 1 was stored"
    );
}

#[tokio::test(start_paused = true)]
async fn only_the_first_batch_of_a_partition_can_make_a_request_transactional() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    let mut transactional = records(1).batches.remove(0);
    transactional.attributes |= 16;
    transactional.crc = transactional.computed_crc();
    let mut produced = request(1, "t", &[0, 1], 1);
    let topics = produced.topic_data.as_mut().unwrap();
    let partition_0 = &mut topics[0].partition_data.as_mut().unwrap()[0];
    partition_0
        .records
        .as_mut()
        .unwrap()
        .batches
        .push(transactional);
    let answer = conn.call("app", 11, produced).await;
    assert_eq!(
        codes(&answer),
        [
            row("t", 0, ErrorCode::InvalidRecord, -1),
            row("t", 1, ErrorCode::None, 0)
        ]
    );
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
pub fn sending(topic: &str, records: deflated::Frame) -> ProduceRequest {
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

/// A batch of one record whose header says it holds 2^31 - 1, with a CRC that holds.
fn boastful() -> deflated::Frame {
    let mut frame = records(1);
    let batch = &mut frame.batches[0];
    batch.record_count = u32::try_from(i32::MAX).unwrap();
    batch.last_offset_delta = i32::MAX - 1;
    batch.crc = batch.computed_crc();
    frame
}

/// The code and base offset of a produce of `records` to partition 0 of `t`.
async fn stored_at(conn: &mut Conn, records: deflated::Frame) -> (i16, i64) {
    let answer = conn.call("app", 11, sending("t", records)).await;
    let (_, _, code, base) = codes(&answer)[0].clone();
    (code, base)
}

/// Reads partition 0 of `t` from offset 0, one batch at a time: each batch's base offset and
/// record count, and the end of the log. A fetch that fails adds its offset with a count of 0.
async fn read_back(conn: &mut Conn) -> (Vec<(i64, u32)>, i64) {
    let one = Limits {
        max_wait_ms: 0,
        min_bytes: 1,
        max_bytes: 1,
    };
    let (mut offset, mut read, mut end) = (0, Vec::new(), -1);
    for _ in 0..8 {
        let partitions = [(0, offset, 1)];
        let asked = [Asked {
            name: "t",
            id: [0; 16],
            partitions: &partitions,
        }];
        let answer: FetchResponse = conn.call("app", 11, fetch_request(&asked, one, 0)).await;
        let topics = answer.responses.unwrap();
        let partition = &topics[0].partitions.as_ref().unwrap()[0];
        if partition.error_code != 0 {
            read.push((offset, 0));
            break;
        }
        end = partition.high_watermark;
        let batches = partition.records.iter().flat_map(|r| &r.batches);
        for batch in batches {
            read.push((batch.base_offset, batch.record_count));
            offset = batch.base_offset + i64::from(batch.record_count);
        }
    }
    (read, end)
}

/// Three such batches from three clients at once, as one file would hold them. Kafka 3.9.1 reads
/// the records and refuses each with `INVALID_RECORD`; this broker stores batches as sent, so
/// every offset it answers must lie below the end of the log, and what another producer stores
/// after them must be there to read.
#[tokio::test(start_paused = true)]
async fn batches_that_claim_huge_record_counts_leave_every_answered_offset_readable() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    let mut clients = Vec::new();
    for _ in 0..3 {
        clients.push(serving.connect().await);
    }
    let sent = clients.iter_mut().map(|c| stored_at(c, boastful()));
    let answers = futures::future::join_all(sent).await;
    let good = stored_at(&mut conn, records(1)).await;
    let last = stored_at(&mut conn, records(1)).await;
    let (read, end) = read_back(&mut conn).await;
    let below = answers
        .iter()
        .all(|&(code, base)| code == 0 && base + i64::from(i32::MAX) <= end);
    let found = read.contains(&(good.1, 1)) && read.contains(&(last.1, 1));
    assert!(
        below && found && good.0 == 0 && last.0 == 0,
        "answered {answers:?}; then one record at {good:?} and one at {last:?}; the end was \
         {end}; a consumer from 0 read (base, count) {read:?} (count 0: the offset of a fetch \
         that failed)"
    );
}
