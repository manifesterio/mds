//! `ListOffsets` through a connection: where a log starts and ends, the offset of a timestamp, the
//! special timestamps and the versions that answer them, and the partitions that fail on their own.
//! The answers are those a Kafka 3.9.1 broker gave to the same requests.
use crate::common::{Conn, EPOCH_MS, Serving, recorder};
use crate::compaction::reads::rows::{settle, trim};
use crate::compaction::workers::split::entries;
use crate::compaction::{WINDOW, each_file, plan_when_due};
use crate::fetch::{
    all_fast, compaction_of, gained, gets_after, left_in_place, object_name, of_t, put_object,
    stored_at, through, with_a_row, with_rows_by_hand,
};
use crate::produce::request;
use crate::ranges::counted;
use crate::topics::{create, create_ok, creates, topic, with_configs};
use bytes::Bytes;
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_storage::values::{EntryValue, encode_counter};
use mds_kafka_protocol::list_offsets_request::{ListOffsetsPartition, ListOffsetsTopic};
use mds_kafka_protocol::list_offsets_response::ListOffsetsPartitionResponse;
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{BatchAttribute, Compression, ErrorCode, ListOffsetsRequest};
use prost::Message as _;
use std::time::Duration;
use tokio::time::sleep;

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

/// The pages scanned so far of the rows of partition 0 of `t`.
fn row_scans(serving: &Serving) -> usize {
    serving.fake.scans_of(b"d/1/0/l/")
}

/// How often the bounds of partitions were read from pulicat so far.
fn bounds_reads(serving: &Serving) -> usize {
    let reads = serving.fake.transact_reads();
    reads.iter().filter(|keys| keys[0] == b"i").count()
}

#[tokio::test(start_paused = true)]
async fn a_timestamp_and_the_largest_give_the_same_answer_in_all_four_states() {
    let (serving, mut conn) = with_topic().await;
    for times in [&[100, 300, 200][..], &[400], &[350, 500], &[600]] {
        produce(&mut conn, times).await;
    }
    // The records are at 100, 300, 200; 400; 350, 500; and 600.
    let asked = [
        (0, (0, 0, 100)),
        (150, (0, 1, 300)),
        (300, (0, 1, 300)),
        (301, (0, 3, 400)),
        (401, (0, 5, 500)),
        (550, (0, 6, 600)),
        (600, (0, 6, 600)),
        (601, (0, -1, -1)),
        (LARGEST, (0, 6, 600)),
    ];
    let mut node = 0;
    let mut check = async |state: &str| {
        node += 1;
        let (_other, mut reader) = through(&serving, node).await;
        for (timestamp, expected) in asked {
            let found = one(&mut reader, 9, (0, timestamp)).await;
            assert_eq!(found, expected, "{state}, timestamp {timestamp}");
        }
    };
    check("before the split").await;
    // A slow lane: each file is split, the window is closed out, and then it is sealed.
    let (setup, compactor, mut planner) = compaction_of(&serving, each_file());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let mut rows = vec![entries(&setup, of_t(0))];
    check("after the split").await;
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    rows.push(entries(&setup, of_t(0)));
    check("after the closeout").await;
    settle(&setup, &compactor, &mut planner).await;
    rows.push(entries(&setup, of_t(0)));
    check("after the seal").await;
    let shapes: Vec<(usize, bool)> = rows
        .iter()
        .map(|rows| (rows.len(), rows[0].1.object.starts_with("ix/")))
        .collect();
    assert_eq!(shapes, [(4, false), (1, false), (1, true)]);
}

#[tokio::test(start_paused = true)]
async fn a_time_in_the_newest_of_three_sealed_windows_costs_one_scan_and_two_gets() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[100, 110]).await;
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    for times in [[200, 210], [300, 310]] {
        sleep(WINDOW).await;
        produce(&mut conn, &times).await;
        settle(&setup, &compactor, &mut planner).await;
    }
    let newest = entries(&setup, of_t(0)).pop().unwrap().1;
    assert!(newest.object.starts_with("ln/"), "{newest:?}");
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let found: Vec<(u64, &str, i64)> = rows
        .iter()
        .map(|(end, row)| (*end, &row.object[..2], row.max_timestamp_ms))
        .collect();
    assert_eq!(found, [(2, "ix", 110), (4, "ix", 210), (6, "ix", 310)]);

    let (_second, mut reader) = through(&serving, 1).await;
    let (scans, reads) = (row_scans(&serving), serving.bucket.reads().len());
    let before = counted(&metrics);
    assert_eq!(one(&mut reader, 9, (0, 305)).await, (0, 5, 310));
    assert_eq!(row_scans(&serving) - scans, 1, "one Scan of the rows");
    // The index object of the newest window and the one range: no range that is older.
    let two = [
        (rows[2].1.object.clone(), 0..u64::MAX),
        (newest.object, newest.start..newest.start + newest.len),
    ];
    assert_eq!(gets_after(&serving, reads), two);
    // A search counts its GETs, and no bytes: it sends none.
    let window = [(0, 0), (0, 0), (2, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), window);

    // A time newer than every record answers none, and no object is read for it.
    assert_eq!(one(&mut reader, 9, (0, 311)).await, (0, -1, -1));
    assert_eq!(gets_after(&serving, reads).len(), 2);
    assert_eq!(row_scans(&serving) - scans, 2, "one Scan more");
}

#[tokio::test(start_paused = true)]
async fn inside_a_window_record_the_ranges_that_are_older_than_the_time_are_not_read() {
    let (serving, mut conn) = with_topic().await;
    for time in [100, 200, 300] {
        produce(&mut conn, &[time]).await;
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    let ranges = entries(&setup, of_t(0));
    assert_eq!(ranges.len(), 3);
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let [(3, sealed)] = &rows[..] else {
        panic!("expected one window record, got {rows:?}");
    };

    let (_second, mut reader) = through(&serving, 1).await;
    let (scans, reads) = (row_scans(&serving), serving.bucket.reads().len());
    // The earliest and the latest offset read no row and no object.
    assert_eq!(one(&mut reader, 9, (0, EARLIEST)).await, (0, 0, -1));
    assert_eq!(one(&mut reader, 9, (0, LATEST)).await, (0, 3, -1));
    assert_eq!(row_scans(&serving) - scans, 0);
    assert_eq!(gets_after(&serving, reads), []);

    assert_eq!(one(&mut reader, 9, (0, 250)).await, (0, 2, 300));
    let third = &ranges[2].1;
    let two = [
        (sealed.object.clone(), 0..u64::MAX),
        (third.object.clone(), third.start..third.start + third.len),
    ];
    assert_eq!(gets_after(&serving, reads), two);
    assert_eq!(row_scans(&serving) - scans, 1);
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_and_data_not_yet_split_are_always_searched() {
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[100]).await;
    produce(&mut conn, &[50]).await;
    // The second file is gone while it is split, so its slice stays where it lies.
    let name = serving.bucket.attempts().remove(1);
    let stored = serving.bucket.object(&name).await.unwrap();
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    put_object(&serving.bucket, &name, stored).await;
    let rows = entries(&setup, of_t(0));
    let [(1, first), (2, left)] = &rows[..] else {
        panic!("expected an entry and a file left in place, got {rows:?}");
    };
    assert_eq!(
        (first.max_timestamp_ms, left.max_timestamp_ms),
        (100, i64::MAX)
    );
    // A third file is not split.
    produce(&mut conn, &[600]).await;
    let unsplit = serving.bucket.attempts().pop().unwrap();

    let (_second, mut reader) = through(&serving, 1).await;
    let reads = serving.bucket.reads().len();
    assert_eq!(one(&mut reader, 9, (0, 101)).await, (0, 2, 600));
    // The entry says that it is older; the file left in place does not say, and is read.
    let searched = [
        (left.object.clone(), left.start..left.start + left.len),
        (unsplit.split_once('/').unwrap().1.to_owned(), 0..u64::MAX),
    ];
    assert_eq!(gets_after(&serving, reads), searched);
    assert_eq!(one(&mut reader, 9, (0, 45)).await, (0, 0, 100));
    assert_eq!(one(&mut reader, 9, (0, LARGEST)).await, (0, 2, 600));
}

#[tokio::test(start_paused = true)]
async fn a_row_that_holds_the_time_only_below_the_log_start_is_passed_and_the_next_is_read() {
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[900, 100]).await;
    produce(&mut conn, &[50]).await;
    produce(&mut conn, &[600]).await;
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let newest: Vec<i64> = rows.iter().map(|row| row.1.max_timestamp_ms).collect();
    assert_eq!(newest, [900, 50, 600]);
    serving.fake.put(b"d/1/0/s", &encode_counter(1));

    let (_second, mut reader) = through(&serving, 1).await;
    let reads = serving.bucket.reads().len();
    assert_eq!(one(&mut reader, 9, (0, 500)).await, (0, 3, 600));
    // The first row is read, since it says 900; the second, which says 50, is not.
    let objects: Vec<String> = gets_after(&serving, reads)
        .into_iter()
        .map(|(name, _)| name)
        .collect();
    assert_eq!(
        objects,
        [rows[0].1.object.clone(), rows[2].1.object.clone()]
    );
    assert_eq!(one(&mut reader, 9, (0, 60)).await, (0, 1, 100));
}

#[tokio::test(start_paused = true)]
async fn times_that_fall_from_one_row_to_the_next_are_found_in_the_first_row() {
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[100]).await;
    produce(&mut conn, &[50]).await;
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let newest: Vec<i64> = rows.iter().map(|row| row.1.max_timestamp_ms).collect();
    assert_eq!(newest, [100, 50]);

    let (_second, mut reader) = through(&serving, 1).await;
    let reads = serving.bucket.reads().len();
    assert_eq!(one(&mut reader, 9, (0, 60)).await, (0, 0, 100));
    assert_eq!(one(&mut reader, 9, (0, 101)).await, (0, -1, -1));
    let gets = gets_after(&serving, reads);
    assert_eq!(gets.len(), 1, "the first row's range, once: {gets:?}");
    assert_eq!(one(&mut reader, 9, (0, 40)).await, (0, 0, 100));
}

#[tokio::test(start_paused = true)]
async fn a_search_goes_on_from_the_new_start_when_the_rows_under_it_are_deleted() {
    let (serving, mut conn) = with_topic().await;
    for time in [100, 200, 300] {
        produce(&mut conn, &[time]).await;
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    assert_eq!(entries(&setup, of_t(0)).len(), 3);

    let (_second, mut reader) = through(&serving, 1).await;
    // Each read of pulicat is answered 10 ms after it is made.
    serving.fake.lag(Duration::from_millis(10));
    let read = bounds_reads(&serving);
    let listing = tokio::spawn(async move { one(&mut reader, 9, (0, 50)).await });
    while bounds_reads(&serving) == read {
        sleep(Duration::from_millis(1)).await;
    }
    // The start moves past two rows, which go, after the search read where the log starts.
    serving.fake.put(b"d/1/0/s", &encode_counter(2));
    for end in [1, 2] {
        serving.fake.delete(format!("d/1/0/l/{end:020}").as_bytes());
    }
    assert_eq!(listing.await.unwrap(), (0, 2, 300));
}

/// A batch of 10 records at `time` with `base` stored as its base offset, as a lane file holds.
fn in_lane_file(base: i64, time: i64) -> Bytes {
    let mut batch = batch_at(&[time; 10], BatchAttribute::default());
    batch.base_offset = base;
    Bytes::from(batch)
}

#[tokio::test(start_paused = true)]
async fn a_swap_between_two_pages_of_the_scan_of_the_rows_does_not_lose_the_time() {
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[1]).await;
    let (setup, ..) = compaction_of(&serving, Knobs::default());
    trim(&setup);
    // 1,100 entries of 10 records each, the records of entry n at the time n: more than a page
    // of rows. All lead into one lane file.
    let stored: Vec<Bytes> = (0..1_100).map(|n| in_lane_file(10 * n, n + 1)).collect();
    let size = stored[0].len() as u64;
    let object = "ln/bf0/0/1/0";
    let name = object_name(&serving.bucket, object);
    put_object(&serving.bucket, &name, stored.concat().into()).await;
    let row = |n: u64| EntryValue {
        object: object.to_owned(),
        start: n * size,
        len: size,
        records: 10,
        max_timestamp_ms: i64::try_from(n).unwrap() + 1,
        base: Some(10 * n),
        ..EntryValue::default()
    };
    let key = |end: u64| format!("d/1/0/l/{end:020}").into_bytes();
    for n in 0..1_100 {
        serving.fake.put(&key(10 * n + 10), &row(n).encode_to_vec());
    }
    serving.fake.put(b"d/1/0/l", &encode_counter(11_000));

    let (_second, mut reader) = through(&serving, 1).await;
    let (scans, reads) = (row_scans(&serving), serving.bucket.reads().len());
    serving.fake.lag(Duration::from_millis(10));
    let listing = tokio::spawn(async move { one(&mut reader, 9, (0, 1_050)).await });
    while row_scans(&serving) == scans {
        sleep(Duration::from_millis(1)).await;
    }
    // After the first page: one row for all the offsets takes the place of the entries, as a
    // closeout's does. The second page shows it alone, and it begins before the rows passed.
    let joined = EntryValue {
        start: 0,
        len: 1_100 * size,
        records: 11_000,
        max_timestamp_ms: 1_100,
        base: Some(0),
        ..row(0)
    };
    serving.fake.put(&key(11_000), &joined.encode_to_vec());
    for n in 0..1_099 {
        serving.fake.delete(&key(10 * n + 10));
    }
    assert_eq!(listing.await.unwrap(), (0, 10_490, 1_050));
    assert_eq!(row_scans(&serving) - scans, 2, "two pages of one Scan");
    let whole = [(object.to_owned(), 0..1_100 * size)];
    assert_eq!(
        gets_after(&serving, reads),
        whole,
        "the new row's range alone"
    );
}

#[tokio::test(start_paused = true)]
async fn after_a_file_left_in_place_at_the_log_start_no_row_is_looked_up_again() {
    let (serving, mut conn) = with_topic().await;
    produce(&mut conn, &[5]).await;
    // The first file is gone while it is split, so its slice stays where it lies.
    let name = serving.bucket.attempts().remove(0);
    let stored = serving.bucket.object(&name).await.unwrap();
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    setup
        .files
        .delete_object(name.split_once('/').unwrap().1)
        .await
        .unwrap();
    settle(&setup, &compactor, &mut planner).await;
    put_object(&serving.bucket, &name, stored).await;
    for n in 1..=30 {
        produce(&mut conn, &[10 * n]).await;
    }
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    assert_eq!(rows.len(), 31);
    let (left, last) = (&rows[0].1, &rows[30].1);
    assert!(left.left_in_lane.is_some(), "{left:?}");

    let (_second, mut reader) = through(&serving, 1).await;
    let (scans, reads) = (row_scans(&serving), serving.bucket.reads().len());
    assert_eq!(one(&mut reader, 9, (0, 295)).await, (0, 30, 300));
    assert_eq!(
        row_scans(&serving) - scans,
        1,
        "one Scan, and no lookup a row"
    );
    // The file left in place, which does not say how old it is, and the range of the time.
    let two = [
        (left.object.clone(), left.start..left.start + left.len),
        (last.object.clone(), last.start..last.start + last.len),
    ];
    assert_eq!(gets_after(&serving, reads), two);
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_of_another_number_of_records_fails_a_search_of_its_partition() {
    let storage = code(ErrorCode::KafkaStorageError);
    // The row says 30 records, and its bytes hold 40, or 20.
    for held in [&[10, 10, 20][..], &[10, 10]] {
        let (serving, mut conn, _) = with_rows_by_hand().await;
        let stored: Vec<Bytes> = held.iter().map(|&count| stored_at(0, count)).collect();
        with_a_row(&serving, left_in_place("wal/9/9"), 30, &stored).await;
        for timestamp in [0, LARGEST] {
            let answers = list(&mut conn, 9, &[(0, timestamp), (1, timestamp)]).await;
            let found: Vec<(i32, i16)> = answers
                .iter()
                .map(|answer| (answer.partition_index, answer.error_code))
                .collect();
            assert_eq!(found, [(0, storage), (1, 0)], "{held:?} at {timestamp}");
            assert_eq!(answers[0].offset, Some(-1), "{held:?} at {timestamp}");
        }
    }
}
