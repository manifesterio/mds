//! `ListOffsets` through a connection: where a log starts and ends, the offset of a timestamp, the
//! special timestamps and the versions that answer them, and the partitions that fail on their own.
//! The answers are those a Kafka 3.9.1 broker gave to the same requests.
use crate::common::{Conn, EPOCH_MS, Serving};
use crate::produce::request;
use crate::topics::{create, create_ok, creates, topic, with_configs};
use bytes::Bytes;
use mds_kafka_broker_storage::values::encode_counter;
use mds_kafka_protocol::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use mds_kafka_protocol::list_offsets_response::ListOffsetsPartitionResponse;
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{BatchAttribute, Compression, ErrorCode, ListOffsetsRequest};

pub const EARLIEST: i64 = -2;
pub const LATEST: i64 = -1;
pub const LARGEST: i64 = -3;
const EARLIEST_LOCAL: i64 = -4;
const LATEST_TIERED: i64 = -5;

/// A time that no clock has reached.
const LATER: i64 = 1 << 50;

fn code(code: ErrorCode) -> i16 {
    code.into()
}

/// What a `ListOffsets` request asks of topics: each `(name, [(partition, timestamp)])`, the limit of
/// version 0 and the isolation level.
fn list_request(
    topics: &[(&str, &[(i32, i64)])],
    max_num_offsets: i32,
    isolation: i8,
) -> ListOffsetsRequest {
    let topics = topics.iter().map(|&(name, partitions)| {
        let partitions = partitions.iter().map(|&(index, timestamp)| {
            let mut partition = ListOffsetsPartition::default();
            partition.partition_index = index;
            partition.current_leader_epoch = Some(-1);
            partition.timestamp = timestamp;
            partition.max_num_offsets = Some(max_num_offsets);
            partition
        });
        let mut topic = ListOffsetsTopic::default();
        name.clone_into(&mut topic.name);
        topic.partitions = Some(partitions.collect());
        topic
    });
    let mut request = ListOffsetsRequest::default().topics(Some(topics.collect()));
    request.replica_id = -1;
    request.isolation_level = Some(isolation);
    request
}

/// The answers for the partitions of `t`, at `version`, to a request for each `(partition,
/// timestamp)`.
async fn list(
    conn: &mut Conn,
    version: i16,
    asked: &[(i32, i64)],
) -> Vec<ListOffsetsPartitionResponse> {
    let request = list_request(&[("t", asked)], 1, 0);
    let answer = conn.call("app", version, request).await;
    let topics = answer.topics.unwrap();
    assert_eq!(topics.len(), 1);
    topics[0].partitions.clone().unwrap()
}

/// The code, offset and timestamp of the one partition asked.
pub async fn one(conn: &mut Conn, version: i16, asked: (i32, i64)) -> (i16, i64, i64) {
    let answers = list(conn, version, &[asked]).await;
    let [answer] = &answers[..] else {
        panic!("one answer, got {answers:?}");
    };
    (
        answer.error_code,
        answer.offset.unwrap(),
        answer.timestamp.unwrap(),
    )
}

/// A batch with a record at each of `times`, with `attributes`.
fn batch_at(times: &[i64], attributes: BatchAttribute) -> deflated::Batch {
    let base = times[0];
    let mut builder = inflated::Batch::builder()
        .attributes(attributes.into())
        .base_timestamp(base)
        .max_timestamp(times.iter().copied().max().unwrap())
        .last_offset_delta(i32::try_from(times.len()).unwrap() - 1);
    for (offset, time) in (0..).zip(times) {
        builder = builder.record(
            Record::builder()
                .offset_delta(offset)
                .timestamp_delta(time - base)
                .value(Some(Bytes::from_static(b"value"))),
        );
    }
    deflated::Batch::try_from(builder.build().unwrap()).unwrap()
}

/// Produces a batch of records at `times` to `partition` of `t`, and returns its base offset.
async fn produce_at(
    conn: &mut Conn,
    partition: i32,
    times: &[i64],
    attributes: BatchAttribute,
) -> i64 {
    let mut produced = request(1, "t", &[partition], 1);
    let topics = produced.topic_data.as_mut().unwrap();
    let frame = deflated::Frame {
        batches: vec![batch_at(times, attributes)],
    };
    topics[0].partition_data.as_mut().unwrap()[0].records = Some(frame);
    let answer = conn.call("app", 11, produced).await;
    let stored = answer.responses.unwrap()[0].partition_responses.clone();
    let stored = stored.unwrap();
    assert_eq!(stored[0].error_code, 0, "{stored:?}");
    stored[0].base_offset
}

/// Produces one batch of records at `times` to partition 0 of `t`.
pub async fn produce(conn: &mut Conn, times: &[i64]) -> i64 {
    produce_at(conn, 0, times, BatchAttribute::default()).await
}

/// A topic `t` of one partition on a new broker, with the connection to it.
async fn with_topic() -> (Serving, Conn) {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 1).await;
    (serving, conn)
}

/// A topic `t` with batches of 3 records at 100, 300 and 200, and of 1 record at 400, stored one
/// produce after the other.
async fn with_records() -> (Serving, Conn) {
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[100, 300, 200]).await;
    produce(&mut conn, &[400]).await;
    (serving, conn)
}

#[tokio::test(start_paused = true)]
async fn earliest_and_latest_are_answered_at_versions_0_1_3_and_9() {
    let (_serving, mut conn) = with_records().await;
    for version in [1, 3, 9] {
        for (timestamp, offset) in [(EARLIEST, 0), (LATEST, 4)] {
            let answers = list(&mut conn, version, &[(0, timestamp)]).await;
            let answer = &answers[0];
            let step = format!("version {version}, timestamp {timestamp}");
            assert_eq!(answer.error_code, 0, "{step}");
            assert_eq!(
                (answer.offset, answer.timestamp),
                (Some(offset), Some(-1)),
                "{step}"
            );
            assert_eq!(answer.old_style_offsets, None, "{step}");
            let epoch = (version >= 4).then_some(0);
            assert_eq!(answer.leader_epoch, epoch, "{step}");
        }
    }
    let answer = conn
        .call("app", 3, list_request(&[("t", &[(0, LATEST)])], 1, 0))
        .await;
    assert_eq!(answer.throttle_time_ms, Some(0));
}

#[tokio::test(start_paused = true)]
async fn a_timestamp_gets_the_first_record_at_or_after_it() {
    let (_serving, mut conn) = with_records().await;
    // The records are at offsets 0 to 2 (100, 300, 200) and 3 (400).
    let rows = [
        ("exactly a record's time", 300, (0, 1, 300)),
        ("exactly the first", 100, (0, 0, 100)),
        ("between two records", 350, (0, 3, 400)),
        ("before the first", 0, (0, 0, 100)),
        ("inside a batch, between its records", 150, (0, 1, 300)),
        (
            "just past a record that is not the largest",
            201,
            (0, 1, 300),
        ),
        ("the last", 400, (0, 3, 400)),
        ("after the last", 401, (0, -1, -1)),
    ];
    for version in [1, 3, 9] {
        for (step, timestamp, expected) in rows {
            let found = one(&mut conn, version, (0, timestamp)).await;
            assert_eq!(found, expected, "version {version}, {step}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn compressed_batches_are_searched_through_their_records() {
    let (_serving, mut conn) = with_topic().await;
    let codecs = [
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ];
    for (n, codec) in (0..).zip(codecs) {
        let times = [10 + 20 * n, 20 + 20 * n];
        produce_at(
            &mut conn,
            0,
            &times,
            BatchAttribute::default().compression(codec),
        )
        .await;
    }
    // The batches hold the offsets 0 and 1, 2 and 3, 4 and 5, 6 and 7, at 10 to 80.
    for (timestamp, expected) in [
        (15, (0, 1, 20)),
        (25, (0, 2, 30)),
        (45, (0, 4, 50)),
        (65, (0, 6, 70)),
        (75, (0, 7, 80)),
        (81, (0, -1, -1)),
    ] {
        let found = one(&mut conn, 9, (0, timestamp)).await;
        assert_eq!(found, expected, "timestamp {timestamp}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_log_append_time_topic_answers_the_time_its_batches_were_stamped_with() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let configs = [("message.timestamp.type", Some("LogAppendTime"))];
    let created = creates(
        vec![with_configs(topic("t", 1, 1), &configs)],
        30_000,
        false,
    );
    assert_eq!(create(&mut conn, 7, created).await[0].error_code, 0);
    produce(&mut conn, &[5, 6, 7]).await;
    let (code, offset, stamped) = one(&mut conn, 9, (0, 0)).await;
    assert_eq!((code, offset), (0, 0));
    assert!(stamped >= i64::try_from(EPOCH_MS).unwrap(), "{stamped}");
    for (step, timestamp, expected) in [
        ("at the time stamped", stamped, (0, 0, stamped)),
        ("just after it", stamped + 1, (0, -1, -1)),
        ("the time of the records", 6, (0, 0, stamped)),
        ("the largest", LARGEST, (0, 0, stamped)),
    ] {
        assert_eq!(one(&mut conn, 9, (0, timestamp)).await, expected, "{step}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_largest_timestamp_is_at_the_first_offset_that_has_it() {
    let (_serving, mut conn) = with_topic().await;
    assert_eq!(one(&mut conn, 9, (0, LARGEST)).await, (0, -1, -1), "empty");
    produce(&mut conn, &[100, 300, 200]).await;
    produce(&mut conn, &[300]).await;
    produce(&mut conn, &[250]).await;
    for version in [7, 9] {
        let found = one(&mut conn, version, (0, LARGEST)).await;
        assert_eq!(found, (0, 1, 300), "version {version}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_partition_in_several_files_is_searched_in_each_and_read_by_another_broker() {
    let (serving, mut conn) = with_topic().await;
    for (n, time) in [100, 200, 300, 400].into_iter().enumerate() {
        produce(&mut conn, &[time]).await;
        assert_eq!(serving.bucket.attempts().len(), n + 1, "a file each");
    }
    let second = serving.beside(1).await;
    let mut other = second.connect().await;
    for (timestamp, expected) in [
        (0, (0, 0, 100)),
        (150, (0, 1, 200)),
        (300, (0, 2, 300)),
        (301, (0, 3, 400)),
        (401, (0, -1, -1)),
        (LARGEST, (0, 3, 400)),
    ] {
        let found = one(&mut other, 9, (0, timestamp)).await;
        assert_eq!(found, expected, "timestamp {timestamp}");
    }
}

#[tokio::test(start_paused = true)]
async fn the_start_of_the_log_hides_the_records_before_it() {
    let (serving, mut conn) = with_records().await;
    serving.fake.put(b"d/1/0/s", &encode_counter(1));
    for (timestamp, expected) in [
        (EARLIEST, (0, 1, -1)),
        (EARLIEST_LOCAL, (0, 1, -1)),
        (0, (0, 1, 300)),
        (LARGEST, (0, 3, 400)),
    ] {
        let found = one(&mut conn, 9, (0, timestamp)).await;
        assert_eq!(found, expected, "timestamp {timestamp}");
    }
    let old = list_request(&[("t", &[(0, LATEST)])], 5, 0);
    let answer = conn.call("app", 0, old).await;
    let found = answer.topics.unwrap()[0].partitions.clone().unwrap();
    assert_eq!(found[0].old_style_offsets, Some(vec![4, 1]));
}

#[tokio::test(start_paused = true)]
async fn an_empty_partition_starts_and_ends_at_0() {
    let (_serving, mut conn) = with_topic().await;
    let rows = [
        (LATEST, (0, 0, -1)),
        (EARLIEST, (0, 0, -1)),
        (LARGEST, (0, -1, -1)),
        (EARLIEST_LOCAL, (0, 0, -1)),
        (LATEST_TIERED, (0, -1, -1)),
        (0, (0, -1, -1)),
    ];
    for (timestamp, expected) in rows {
        let found = one(&mut conn, 9, (0, timestamp)).await;
        assert_eq!(found, expected, "timestamp {timestamp}");
    }
}

#[tokio::test(start_paused = true)]
async fn each_special_timestamp_is_answered_from_the_version_that_added_it() {
    let (_serving, mut conn) = with_records().await;
    let refused = (code(ErrorCode::UnsupportedVersion), -1, -1);
    let rows = [
        (LARGEST, 6, refused),
        (LARGEST, 3, refused),
        (LARGEST, 1, refused),
        (LARGEST, 7, (0, 3, 400)),
        (LARGEST, 9, (0, 3, 400)),
        (EARLIEST_LOCAL, 7, refused),
        (EARLIEST_LOCAL, 8, (0, 0, -1)),
        (EARLIEST_LOCAL, 9, (0, 0, -1)),
        (LATEST_TIERED, 8, refused),
        (LATEST_TIERED, 4, refused),
        (LATEST_TIERED, 9, (0, -1, -1)),
        (-6, 9, refused),
        (-100, 9, refused),
        (-6, 1, refused),
        (-1_000_000, 4, refused),
    ];
    for (timestamp, version, expected) in rows {
        let found = one(&mut conn, version, (0, timestamp)).await;
        assert_eq!(found, expected, "version {version}, timestamp {timestamp}");
    }
    let answers = list(&mut conn, 9, &[(0, -6)]).await;
    assert_eq!(answers[0].leader_epoch, Some(-1));
}

#[tokio::test(start_paused = true)]
async fn a_special_timestamp_before_its_version_is_refused_on_an_unknown_topic() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    for (timestamp, version) in [
        (LARGEST, 0),
        (LARGEST, 6),
        (EARLIEST_LOCAL, 7),
        (LATEST_TIERED, 8),
    ] {
        let request = list_request(&[("nope", &[(0, timestamp)])], 1, 0);
        let answer = conn.call("app", version, request).await;
        let found = answer.topics.unwrap()[0].partitions.clone().unwrap();
        assert_eq!(
            found[0].error_code,
            code(ErrorCode::UnsupportedVersion),
            "version {version}, timestamp {timestamp}"
        );
    }
}

/// The offsets that version 0 lists for a request, with the limit and the time given.
async fn old_offsets(conn: &mut Conn, topic: &str, timestamp: i64, max: i32) -> (i16, Vec<i64>) {
    let answer = conn
        .call(
            "app",
            0,
            list_request(&[(topic, &[(0, timestamp)])], max, 0),
        )
        .await;
    let found = answer.topics.unwrap()[0].partitions.clone().unwrap();
    assert_eq!((found[0].offset, found[0].timestamp), (None, None));
    (
        found[0].error_code,
        found[0].old_style_offsets.clone().unwrap(),
    )
}

#[tokio::test(start_paused = true)]
async fn version_0_lists_offsets_newest_first_up_to_the_limit() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t", "empty"], 1).await;
    produce(&mut conn, &[100, 300, 200]).await;
    produce(&mut conn, &[400]).await;
    let unknown = code(ErrorCode::UnknownServerError);
    let rows = [
        ("t", LATEST, 5, (0, vec![4, 0])),
        ("t", LATEST, 2, (0, vec![4, 0])),
        ("t", LATEST, 1, (0, vec![4])),
        ("t", LATEST, 0, (0, vec![])),
        ("t", EARLIEST, 5, (0, vec![0])),
        ("t", EARLIEST, 0, (0, vec![])),
        ("t", 0, 5, (0, vec![])),
        ("t", 250, 5, (0, vec![])),
        ("t", LATER, 5, (0, vec![4, 0])),
        ("t", LATER, 1, (0, vec![4])),
        ("t", LATEST, -1, (unknown, vec![])),
        (
            "t",
            LARGEST,
            5,
            (code(ErrorCode::UnsupportedVersion), vec![]),
        ),
        ("t", -6, 5, (code(ErrorCode::UnsupportedVersion), vec![])),
        ("empty", LATEST, 5, (0, vec![0])),
        ("empty", EARLIEST, 5, (0, vec![0])),
        ("empty", LATER, 5, (0, vec![0])),
        ("empty", 0, 5, (0, vec![])),
    ];
    for (topic, timestamp, max, expected) in rows {
        let found = old_offsets(&mut conn, topic, timestamp, max).await;
        assert_eq!(
            found, expected,
            "{topic}, timestamp {timestamp}, room for {max}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn read_committed_is_answered_as_read_uncommitted() {
    let (_serving, mut conn) = with_records().await;
    for (version, timestamp, expected) in [
        (2, LATEST, (0, 4, -1)),
        (9, LATEST, (0, 4, -1)),
        (9, EARLIEST, (0, 0, -1)),
        (9, LARGEST, (0, 3, 400)),
        (9, 300, (0, 1, 300)),
    ] {
        let request = list_request(&[("t", &[(0, timestamp)])], 1, 1);
        let answer = conn.call("app", version, request).await;
        let found = answer.topics.unwrap()[0].partitions.clone().unwrap();
        let found = (found[0].error_code, found[0].offset, found[0].timestamp);
        let expected = (expected.0, Some(expected.1), Some(expected.2));
        assert_eq!(found, expected, "version {version}, timestamp {timestamp}");
    }
}

#[tokio::test(start_paused = true)]
async fn unknown_topics_and_partitions_are_answered_on_their_own() {
    let (_serving, mut conn) = with_records().await;
    let unknown = code(ErrorCode::UnknownTopicOrPartition);
    for version in [0, 1, 9] {
        let request = list_request(
            &[
                ("t", &[(7, LATEST), (0, LATEST), (-1, LATEST)]),
                ("nope", &[(0, LATEST)]),
            ],
            5,
            0,
        );
        let answer = conn.call("app", version, request).await;
        let topics = answer.topics.unwrap();
        let names: Vec<&str> = topics.iter().map(|t| t.name.as_str()).collect();
        assert_eq!(names, ["t", "nope"], "version {version}");
        let found: Vec<(i32, i16, Option<i64>)> = topics
            .iter()
            .flat_map(|t| t.partitions.iter().flatten())
            .map(|p| {
                let offset = p
                    .offset
                    .or_else(|| p.old_style_offsets.as_ref()?.first().copied());
                (p.partition_index, p.error_code, offset)
            })
            .collect();
        let none = if version == 0 { None } else { Some(-1) };
        let expected = [
            (7, unknown, none),
            (0, 0, Some(4)),
            (-1, unknown, none),
            (0, unknown, none),
        ];
        assert_eq!(found, expected, "version {version}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_partition_named_twice_is_invalid_each_time_and_the_others_are_answered() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    produce_at(&mut conn, 1, &[100], BatchAttribute::default()).await;
    let invalid = code(ErrorCode::InvalidRequest);
    for version in [1, 9] {
        let answers = list(
            &mut conn,
            version,
            &[(0, LATEST), (0, EARLIEST), (1, LATEST)],
        )
        .await;
        let found: Vec<(i32, i16, Option<i64>)> = answers
            .iter()
            .map(|a| (a.partition_index, a.error_code, a.offset))
            .collect();
        let expected = [
            (0, invalid, Some(-1)),
            (0, invalid, Some(-1)),
            (1, 0, Some(1)),
        ];
        assert_eq!(found, expected, "version {version}");
        assert_eq!(answers[0].timestamp, Some(-1), "version {version}");
    }
}

#[tokio::test(start_paused = true)]
async fn latest_covers_every_produce_answered_before_the_call_on_another_broker() {
    let (serving, mut conn) = with_topic().await;
    let second = serving.beside(1).await;
    let mut other = second.connect().await;
    for n in 1..=5 {
        produce(&mut conn, &[n * 10, n * 10 + 1]).await;
        let found = one(&mut other, 9, (0, LATEST)).await;
        assert_eq!(found, (0, 2 * n, -1), "after produce {n}");
        let produced = one(&mut conn, 9, (0, n * 10 + 1)).await;
        assert_eq!(produced, (0, 2 * n - 1, n * 10 + 1), "the last record");
    }
}

#[tokio::test(start_paused = true)]
async fn a_file_that_cannot_be_read_fails_its_partition_only() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    produce_at(&mut conn, 0, &[100], BatchAttribute::default()).await;
    produce_at(&mut conn, 1, &[100], BatchAttribute::default()).await;
    let files = serving.bucket.attempts();
    assert_eq!(files.len(), 2, "one file each: {files:?}");
    serving.bucket.unreadable_object(&files[0], true);
    let second = serving.beside(1).await;
    let mut other = second.connect().await;
    let storage = code(ErrorCode::KafkaStorageError);
    let answers = list(&mut other, 9, &[(0, 0), (1, 0)]).await;
    let found: Vec<(i16, Option<i64>, Option<i64>)> = answers
        .iter()
        .map(|a| (a.error_code, a.offset, a.timestamp))
        .collect();
    let expected = [(storage, Some(-1), Some(-1)), (0, Some(0), Some(100))];
    assert_eq!(found, expected);
    let end = one(&mut other, 9, (0, LATEST)).await;
    assert_eq!(end, (0, 1, -1), "the end needs no file");
}

#[tokio::test(start_paused = true)]
async fn while_pulicat_cannot_be_read_every_partition_fails_and_it_works_again_after() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    produce(&mut conn, &[100, 300, 200]).await;
    serving.fake.cut_off(true);
    let storage = code(ErrorCode::KafkaStorageError);
    let answers = list(&mut conn, 9, &[(0, LATEST), (1, 0)]).await;
    let found: Vec<(i16, Option<i64>)> = answers.iter().map(|a| (a.error_code, a.offset)).collect();
    assert_eq!(found, [(storage, Some(-1)), (storage, Some(-1))]);
    serving.fake.cut_off(false);
    assert_eq!(one(&mut conn, 9, (0, LATEST)).await, (0, 3, -1));
}

#[tokio::test(start_paused = true)]
async fn the_leader_epoch_is_0_for_an_offset_and_minus_1_for_none() {
    let (_serving, mut conn) = with_records().await;
    let rows = [
        (EARLIEST, 0),
        (LATEST, 0),
        (EARLIEST_LOCAL, 0),
        (LARGEST, 0),
        (300, 0),
        (401, -1),
        (LATEST_TIERED, -1),
        (-6, -1),
    ];
    for (timestamp, epoch) in rows {
        let answers = list(&mut conn, 9, &[(0, timestamp)]).await;
        assert_eq!(
            answers[0].leader_epoch,
            Some(epoch),
            "timestamp {timestamp}"
        );
    }
    let answers = list(&mut conn, 9, &[(5, LATEST)]).await;
    assert_eq!(answers[0].leader_epoch, Some(-1), "unknown partition");
}
