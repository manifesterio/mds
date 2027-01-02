//! Fetch through a connection: what a consumer reads of what Produce stored, the limits on its
//! size, how long it waits, the codes of offsets and partitions that cannot be read, files that
//! hang, entries, and a second broker on the same stores.
use crate::common::{Bucket, Conn, Serving, recorder, value};
use crate::compaction::read::{settle, trim};
use crate::compaction::split::entries;
use crate::compaction::{Setup, WINDOW, at, each_file, fast, plan_when_due};
use crate::list_offsets::{LATEST, one};
use crate::produce::{records_of, request, sending};
use crate::ranges::counted;
use crate::topics::{create_ok, delete, deletes_by_name};
use bytes::Bytes;
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use mds_kafka_broker_core::lanes::Knobs;
use mds_kafka_broker_server::compaction::{Compactor, Planner};
use mds_kafka_broker_storage::values::{EntryValue, RowLevel, encode_counter};
use mds_kafka_protocol::fetch_request::{FetchPartition, FetchTopic};
use mds_kafka_protocol::fetch_response::PartitionData;
use mds_kafka_protocol::record::{Record, deflated, inflated};
use mds_kafka_protocol::{BatchAttribute, ErrorCode, FetchRequest, FetchResponse};
use metrics_exporter_prometheus::PrometheusHandle;
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode, PutPayload};
use prost::Message as _;
use std::time::Duration;
use tokio::task::JoinSet;
use tokio::time::{Instant, sleep};

/// What a fetch asks of one topic: its name and id, and each partition's `(index, offset,
/// partition_max_bytes)`.
#[derive(Debug)]
pub struct Asked<'a> {
    pub name: &'a str,
    pub id: [u8; 16],
    pub partitions: &'a [(i32, i64, i32)],
}

/// How long a fetch waits, and how many bytes it wants and may take.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    pub max_wait_ms: i32,
    pub min_bytes: i32,
    pub max_bytes: i32,
}

pub const ROOMY: Limits = Limits {
    max_wait_ms: 0,
    min_bytes: 1,
    max_bytes: 1 << 20,
};

pub const ROOM: i32 = 1 << 20;

pub fn fetch_request(topics: &[Asked<'_>], limits: Limits, isolation: i8) -> FetchRequest {
    let topics = topics.iter().map(|asked| {
        let partitions = asked.partitions.iter().map(|&(index, offset, max)| {
            let mut partition = FetchPartition::default();
            partition.partition = index;
            partition.current_leader_epoch = Some(-1);
            partition.fetch_offset = offset;
            partition.last_fetched_epoch = Some(-1);
            partition.log_start_offset = Some(-1);
            partition.partition_max_bytes = max;
            partition.replica_directory_id = Some([0; 16]);
            partition
        });
        let mut topic = FetchTopic::default();
        topic.topic = Some(asked.name.to_owned());
        topic.topic_id = Some(asked.id);
        topic.partitions = Some(partitions.collect());
        topic
    });
    let mut request = FetchRequest::default().topics(Some(topics.collect()));
    request.replica_id = Some(-1);
    request.max_wait_ms = limits.max_wait_ms;
    request.min_bytes = limits.min_bytes;
    request.max_bytes = Some(limits.max_bytes);
    request.isolation_level = Some(isolation);
    request.session_id = Some(0);
    request.session_epoch = Some(-1);
    request.forgotten_topics_data = Some(Vec::new());
    request.rack_id = Some(String::new());
    request
}

/// A fetch of one topic at `version`, as a consumer sends it.
pub async fn fetch(
    conn: &mut Conn,
    version: i16,
    topic: (&str, [u8; 16]),
    partitions: &[(i32, i64, i32)],
    limits: Limits,
) -> FetchResponse {
    let (name, id) = topic;
    let asked = [Asked {
        name,
        id,
        partitions,
    }];
    let request = fetch_request(&asked, limits, 0);
    conn.call("app", version, request).await
}

/// The partitions of an answer, in its order.
pub fn partitions(answer: &FetchResponse) -> Vec<&PartitionData> {
    let topics = answer.responses.iter().flatten();
    topics.flat_map(|t| t.partitions.iter().flatten()).collect()
}

/// The partition indexes and codes of an answer.
pub fn codes(answer: &FetchResponse) -> Vec<(i32, i16)> {
    let found = partitions(answer);
    found
        .iter()
        .map(|p| (p.partition_index, p.error_code))
        .collect()
}

pub fn batches(partition: &PartitionData) -> &[deflated::Batch] {
    partition.records.as_ref().map_or(&[], |r| &r.batches)
}

/// The base offsets of the batches of a partition.
fn bases(partition: &PartitionData) -> Vec<i64> {
    batches(partition).iter().map(|b| b.base_offset).collect()
}

fn code(code: ErrorCode) -> i16 {
    code.into()
}

/// The bytes of a batch, with its base offset put back to 0 as a producer sent it.
fn as_sent(batch: &deflated::Batch) -> Bytes {
    let mut batch = batch.clone();
    batch.base_offset = 0;
    Bytes::from(batch)
}

/// Produces `count` records to `partition` of `topic`, and returns their base offset and the bytes
/// of the batch sent.
pub async fn produce(conn: &mut Conn, topic: &str, partition: i32, count: i32) -> (i64, Bytes) {
    let produced = request(1, topic, &[partition], count);
    let data = produced.topic_data.as_ref().unwrap()[0]
        .partition_data
        .as_ref();
    let sent = as_sent(&data.unwrap()[0].records.as_ref().unwrap().batches[0]);
    let answer = conn.call("app", 11, produced).await;
    let stored = answer.responses.unwrap();
    let stored = stored[0].partition_responses.as_ref().unwrap();
    assert_eq!(stored[0].error_code, 0, "{stored:?}");
    (stored[0].base_offset, sent)
}

/// A topic `t` of one partition on a new broker, with the connection to it.
pub async fn with_topic() -> (Serving, Conn, [u8; 16]) {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 1).await[0];
    (serving, conn, id)
}

#[tokio::test(start_paused = true)]
async fn a_consumer_reads_what_was_produced_at_versions_4_11_and_17() {
    let (_serving, mut conn, id) = with_topic().await;
    let mut expected = Vec::new();
    for count in [2, 3, 1] {
        expected.push(produce(&mut conn, "t", 0, count).await.1);
    }
    for version in [4, 11, 13, 17] {
        let answer = fetch(&mut conn, version, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
        let step = format!("version {version}");
        assert_eq!(codes(&answer), [(0, 0)], "{step}");
        let partition = partitions(&answer)[0];
        assert_eq!(bases(partition), [0, 2, 5], "{step}");
        for (batch, sent) in batches(partition).iter().zip(&expected) {
            assert_eq!(&as_sent(batch), sent, "{step}: the bytes produced");
            assert_eq!(batch.computed_crc(), batch.crc, "{step}: the CRC holds");
        }
        assert_eq!(
            (partition.high_watermark, partition.last_stable_offset),
            (6, Some(6)),
            "{step}"
        );
        assert_eq!(
            partition.log_start_offset,
            (version >= 5).then_some(0),
            "{step}"
        );
        let replica = (version >= 11).then_some(-1);
        assert_eq!(partition.preferred_read_replica, replica, "{step}");
        assert_eq!(partition.aborted_transactions, None, "{step}");
        assert_eq!(
            (
                answer.error_code,
                answer.session_id,
                answer.throttle_time_ms
            ),
            (
                (version >= 7).then_some(0),
                (version >= 7).then_some(0),
                Some(0)
            ),
            "{step}"
        );
        let topic = &answer.responses.as_ref().unwrap()[0];
        if version >= 13 {
            assert_eq!(topic.topic_id, Some(id), "{step}");
        } else {
            assert_eq!(topic.topic.as_deref(), Some("t"), "{step}");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_inside_a_batch_returns_the_whole_batch() {
    let (_serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 1] {
        produce(&mut conn, "t", 0, count).await;
    }
    for (offset, expected) in [
        (1, vec![0, 2, 5]),
        (2, vec![2, 5]),
        (4, vec![2, 5]),
        (5, vec![5]),
    ] {
        let answer = fetch(&mut conn, 17, ("t", id), &[(0, offset, ROOM)], ROOMY).await;
        let partition = partitions(&answer)[0];
        assert_eq!(bases(partition), expected, "from offset {offset}");
    }
}

#[tokio::test(start_paused = true)]
async fn read_committed_has_an_empty_list_of_aborted_transactions() {
    let (_serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 1).await;
    let asked = [Asked {
        name: "t",
        id,
        partitions: &[(0, 0, ROOM)],
    }];
    let answer = conn.call("app", 17, fetch_request(&asked, ROOMY, 1)).await;
    let partition = partitions(&answer)[0];
    assert_eq!(partition.aborted_transactions, Some(Vec::new()));
    assert_eq!(bases(partition), [0]);
}

#[tokio::test(start_paused = true)]
async fn topics_and_partitions_are_answered_in_the_order_of_the_request() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let ids = create_ok(&mut conn, &["a", "b"], 3).await;
    for topic in ["a", "b"] {
        for partition in 0..3 {
            produce(&mut conn, topic, partition, 1).await;
        }
    }
    let asked = [
        Asked {
            name: "b",
            id: ids[1],
            partitions: &[(2, 0, ROOM), (0, 0, ROOM), (1, 0, ROOM)],
        },
        Asked {
            name: "a",
            id: ids[0],
            partitions: &[(1, 0, ROOM), (2, 0, ROOM)],
        },
    ];
    let answer = conn.call("app", 17, fetch_request(&asked, ROOMY, 0)).await;
    let topics = answer.responses.as_ref().unwrap();
    let order: Vec<_> = topics.iter().map(|t| t.topic_id.unwrap()).collect();
    assert_eq!(order, [ids[1], ids[0]]);
    assert_eq!(
        codes(&answer),
        [(2, 0), (0, 0), (1, 0), (1, 0), (2, 0)],
        "partitions in the order asked"
    );
}

/// What a request of three partitions of a topic gets: the partitions that came back with batches.
struct Limited {
    step: &'static str,
    asked: Vec<(i32, i64, i32)>,
    max_bytes: i32,
    with_batches: Vec<i32>,
}

#[tokio::test(start_paused = true)]
async fn only_the_first_partition_with_data_may_pass_the_limits_and_only_with_its_first_batch() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 3).await[0];
    for partition in [1, 2] {
        produce(&mut conn, "t", partition, 1).await;
    }
    produce(&mut conn, "t", 0, 1).await;
    produce(&mut conn, "t", 0, 1).await;
    let big = fetch(&mut conn, 17, ("t", id), &[(1, 0, ROOM)], ROOMY).await;
    let size = i32::try_from(Bytes::from(batches(partitions(&big)[0])[0].clone()).len()).unwrap();
    assert!(size > 60, "a batch is {size} bytes");
    let rows = [
        Limited {
            step: "p0 p1 p2, the whole answer may hold less than a batch",
            asked: vec![(0, 0, ROOM), (1, 0, ROOM), (2, 0, ROOM)],
            max_bytes: 10,
            with_batches: vec![0],
        },
        Limited {
            step: "p2 p1 p0",
            asked: vec![(2, 0, ROOM), (1, 0, ROOM), (0, 0, ROOM)],
            max_bytes: 10,
            with_batches: vec![2],
        },
        Limited {
            step: "max_bytes 0 is a small limit",
            asked: vec![(1, 0, ROOM), (2, 0, ROOM)],
            max_bytes: 0,
            with_batches: vec![1],
        },
        Limited {
            step: "the first partition passes its own limit, the next does not",
            asked: vec![(1, 0, 1), (2, 0, 1)],
            max_bytes: ROOM,
            with_batches: vec![1],
        },
        Limited {
            step: "a limit of the partition that holds one batch but not two",
            asked: vec![(0, 0, size + size / 2)],
            max_bytes: ROOM,
            with_batches: vec![0],
        },
        Limited {
            step: "the answer holds one batch and a half",
            asked: vec![(1, 0, ROOM), (2, 0, ROOM)],
            max_bytes: size + size / 2,
            with_batches: vec![1],
        },
        Limited {
            step: "room for both",
            asked: vec![(1, 0, ROOM), (2, 0, ROOM)],
            max_bytes: 2 * size,
            with_batches: vec![1, 2],
        },
    ];
    for row in rows {
        let limits = Limits {
            max_bytes: row.max_bytes,
            ..ROOMY
        };
        let answer = fetch(&mut conn, 17, ("t", id), &row.asked, limits).await;
        let with_batches: Vec<i32> = partitions(&answer)
            .iter()
            .filter(|p| !batches(p).is_empty())
            .map(|p| p.partition_index)
            .collect();
        assert_eq!(with_batches, row.with_batches, "{}", row.step);
        assert!(
            partitions(&answer).iter().all(|p| p.error_code == 0),
            "{}",
            row.step
        );
    }
    let one = fetch(&mut conn, 17, ("t", id), &[(0, 0, size + size / 2)], ROOMY).await;
    assert_eq!(bases(partitions(&one)[0]), [0], "one batch of the two");
}

/// How long `wait` takes on the paused clock.
pub async fn timed<T>(wait: impl Future<Output = T>) -> (T, Duration) {
    let started = Instant::now();
    let answered = wait.await;
    (answered, started.elapsed())
}

#[tokio::test(start_paused = true)]
async fn an_empty_fetch_at_the_end_answers_after_max_wait_and_not_before() {
    let (_serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let limits = Limits {
        max_wait_ms: 1000,
        ..ROOMY
    };
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &[(0, 2, ROOM)], limits)).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(bases(partitions(&answer)[0]), Vec::<i64>::new());
    assert!(
        took >= Duration::from_millis(1000),
        "answered after {took:?}"
    );
    assert!(
        took < Duration::from_millis(1300),
        "answered after {took:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_produce_that_arrives_meanwhile_ends_the_wait() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let mut other = serving.connect().await;
    let limits = Limits {
        max_wait_ms: 20_000,
        ..ROOMY
    };
    let waiting = timed(fetch(&mut conn, 17, ("t", id), &[(0, 2, ROOM)], limits));
    let producing = async {
        sleep(Duration::from_millis(200)).await;
        produce(&mut other, "t", 0, 3).await.0
    };
    let ((answer, took), base) = tokio::join!(waiting, producing);
    assert_eq!(base, 2);
    assert_eq!(bases(partitions(&answer)[0]), [2]);
    assert!(took < Duration::from_secs(3), "answered after {took:?}");
}

#[tokio::test(start_paused = true)]
async fn max_wait_0_and_enough_bytes_answer_at_once() {
    let (_serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let rows = [
        (
            Limits {
                max_wait_ms: 0,
                ..ROOMY
            },
            2,
            0,
        ),
        (
            Limits {
                max_wait_ms: 0,
                ..ROOMY
            },
            0,
            1,
        ),
        (
            Limits {
                max_wait_ms: 5000,
                ..ROOMY
            },
            0,
            1,
        ),
    ];
    for (limits, offset, batches_back) in rows {
        let ask = [(0, offset, ROOM)];
        let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &ask, limits)).await;
        let found = bases(partitions(&answer)[0]).len();
        assert_eq!(found, batches_back, "max_wait {}", limits.max_wait_ms);
        assert!(took < Duration::from_millis(100), "answered after {took:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn min_bytes_larger_than_what_is_there_waits_and_then_answers_with_it() {
    let (_serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let limits = Limits {
        max_wait_ms: 600,
        min_bytes: 100_000,
        ..ROOMY
    };
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &[(0, 0, ROOM)], limits)).await;
    assert_eq!(bases(partitions(&answer)[0]), [0]);
    assert!(
        took >= Duration::from_millis(600),
        "answered after {took:?}"
    );
    assert!(took < Duration::from_millis(900), "answered after {took:?}");
}

/// Produces one batch of one record of `bytes` bytes to partition 0 of `t`.
async fn produce_sized(conn: &mut Conn, bytes: usize) {
    let record = Record::builder().value(Some(Bytes::from(vec![b'a'; bytes])));
    let batch = inflated::Batch::builder().record(record).build().unwrap();
    let records = deflated::Frame {
        batches: vec![deflated::Batch::try_from(batch).unwrap()],
    };
    let answer = conn.call("app", 11, sending("t", records)).await;
    let stored = answer.responses.unwrap();
    let stored = stored[0].partition_responses.as_ref().unwrap();
    assert_eq!(stored[0].error_code, 0, "{stored:?}");
}

const KIB: usize = 1024;

/// Kafka 3.9.1 lowers `min_bytes` to `max_bytes`, so an answer as full as it may be is not held
/// back.
#[tokio::test(start_paused = true)]
async fn min_bytes_above_max_bytes_answers_at_once_with_what_fits() {
    let (_serving, mut conn, id) = with_topic().await;
    for _ in 0..4 {
        produce_sized(&mut conn, 300 * KIB).await;
    }
    let limits = Limits {
        max_wait_ms: 5000,
        min_bytes: 2 << 20,
        max_bytes: 700 << 10,
    };
    let asked = [(0, 0, i32::MAX)];
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &asked, limits)).await;
    assert_eq!(bases(partitions(&answer)[0]), [0, 1], "all that fits");
    assert!(took < Duration::from_millis(200), "answered after {took:?}");
}

/// A consumer that reads a backlog in 300 KiB batches with fetch.min.bytes and
/// max.partition.fetch.bytes both 1 MiB. Whole batches that fit come to 900 KiB, but Kafka 3.9.1
/// counts the bytes there up to the end of the log, at most the partition's limit, so it answers
/// at once until the last answer, which waits for more.
#[tokio::test(start_paused = true)]
async fn a_backlog_of_min_bytes_is_answered_at_once_though_whole_batches_come_to_less() {
    let (_serving, mut conn, id) = with_topic().await;
    for _ in 0..12 {
        produce_sized(&mut conn, 300 * KIB).await;
    }
    let limits = Limits {
        max_wait_ms: 500,
        min_bytes: 1 << 20,
        max_bytes: 50 << 20,
    };
    let (mut offset, mut waited, mut answers) = (0, Duration::ZERO, Vec::new());
    while offset < 12 {
        let asked = [(0, offset, 1 << 20)];
        let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &asked, limits)).await;
        let found = bases(partitions(&answer)[0]).len();
        offset += i64::try_from(found).unwrap();
        waited += took;
        answers.push(found);
    }
    assert_eq!(answers, [3, 3, 3, 3], "batches in each answer");
    assert!(
        waited < Duration::from_millis(600),
        "reading a backlog of 3.5 MiB that is all there took {waited:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_backlog_with_min_bytes_1_is_answered_at_once() {
    let (_serving, mut conn, id) = with_topic().await;
    for _ in 0..4 {
        produce_sized(&mut conn, 300 * KIB).await;
    }
    let limits = Limits {
        max_wait_ms: 500,
        ..ROOMY
    };
    let asked = [(0, 0, 1 << 20)];
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &asked, limits)).await;
    assert_eq!(bases(partitions(&answer)[0]), [0, 1, 2]);
    assert!(took < Duration::from_millis(100), "answered after {took:?}");
}

#[tokio::test(start_paused = true)]
async fn an_error_in_any_partition_answers_at_once() {
    let (_serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let limits = Limits {
        max_wait_ms: 10_000,
        ..ROOMY
    };
    let asked = [(0, 2, ROOM), (9, 0, ROOM)];
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &asked, limits)).await;
    let unknown = code(ErrorCode::UnknownTopicOrPartition);
    assert_eq!(codes(&answer), [(0, 0), (9, unknown)]);
    assert!(took < Duration::from_millis(100), "answered after {took:?}");
}

#[tokio::test(start_paused = true)]
async fn offsets_outside_the_log_and_partitions_that_do_not_exist_have_their_codes() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    serving.fake.put(b"d/1/0/s", &encode_counter(1));
    let rows = [
        ("below start", 17, 0, code(ErrorCode::OffsetOutOfRange)),
        ("negative", 17, -1, code(ErrorCode::OffsetOutOfRange)),
        ("start", 17, 1, 0),
        ("at the end", 17, 3, 0),
        ("past the end", 17, 4, code(ErrorCode::OffsetOutOfRange)),
        (
            "far past the end",
            11,
            1000,
            code(ErrorCode::OffsetOutOfRange),
        ),
    ];
    for (step, version, offset, expected) in rows {
        let answer = fetch(&mut conn, version, ("t", id), &[(0, offset, ROOM)], ROOMY).await;
        assert_eq!(codes(&answer), [(0, expected)], "{step}");
    }
    let rows = [
        (17, ("t", id), 9, code(ErrorCode::UnknownTopicOrPartition)),
        (11, ("t", id), 9, code(ErrorCode::UnknownTopicOrPartition)),
        (
            11,
            ("nope", id),
            0,
            code(ErrorCode::UnknownTopicOrPartition),
        ),
        (4, ("nope", id), 0, code(ErrorCode::UnknownTopicOrPartition)),
        (17, ("t", [7; 16]), 0, code(ErrorCode::UnknownTopicId)),
        (13, ("t", [7; 16]), 0, code(ErrorCode::UnknownTopicId)),
    ];
    for (version, topic, partition, expected) in rows {
        let answer = fetch(&mut conn, version, topic, &[(partition, 1, ROOM)], ROOMY).await;
        let step = format!("version {version}, {topic:?}, partition {partition}");
        assert_eq!(codes(&answer), [(partition, expected)], "{step}");
    }
}

#[tokio::test(start_paused = true)]
async fn an_error_carries_no_records_and_offsets_of_minus_1() {
    let (_serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    let answer = fetch(
        &mut conn,
        17,
        ("t", id),
        &[(0, 9, ROOM), (4, 0, ROOM)],
        ROOMY,
    )
    .await;
    for partition in partitions(&answer) {
        assert_ne!(partition.error_code, 0);
        assert!(batches(partition).is_empty());
        let offsets = (
            partition.high_watermark,
            partition.last_stable_offset,
            partition.log_start_offset,
        );
        assert_eq!(offsets, (-1, Some(-1), Some(-1)));
        assert_eq!(partition.preferred_read_replica, Some(-1));
    }
}

/// How many times the bounds of partitions were read from pulicat.
fn bounds_reads(serving: &Serving) -> usize {
    let reads = serving.fake.transact_reads();
    reads.iter().filter(|keys| keys[0] == b"i").count()
}

#[tokio::test(start_paused = true)]
async fn an_offset_past_the_end_is_checked_against_a_new_read_of_the_bounds() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    let before = bounds_reads(&serving);
    fetch(&mut conn, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    let first = bounds_reads(&serving) - before;
    fetch(&mut conn, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    let inside = bounds_reads(&serving) - before - first;
    fetch(&mut conn, 17, ("t", id), &[(0, 50, ROOM)], ROOMY).await;
    let past = bounds_reads(&serving) - before - first - inside;
    assert_eq!(
        (first, inside, past),
        (1, 0, 1),
        "reads of the bounds: of a partition not held, inside the end held, past it"
    );
}

#[tokio::test(start_paused = true)]
async fn a_partition_whose_file_cannot_be_read_is_answered_on_its_own() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 1).await;
    produce(&mut conn, "t", 1, 1).await;
    let files = serving.bucket.attempts();
    assert_eq!(files.len(), 2, "one file each: {files:?}");
    serving.bucket.unreadable_object(&files[0], true);
    let (_second, mut reader) = reader_beside(&serving).await;
    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let (answer, took) = timed(fetch(&mut reader, 17, ("t", id), &asked, ROOMY)).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(codes(&answer), [(0, storage), (1, 0)]);
    let found = partitions(&answer);
    assert_eq!(bases(found[1]), [0]);
    assert!(batches(found[0]).is_empty());
    assert!(took < Duration::from_secs(5), "answered after {took:?}");
}

/// Partitions 0 to `asked - 1` of `t`, whose batches lie in one file that S3 does not give, asked
/// together after partition 8, which the broker keeps: how long the answer takes.
async fn hanging(asked: i32) -> Duration {
    let first = Serving::start().await;
    let mut conn = first.connect().await;
    let id = create_ok(&mut conn, &["t"], 9).await[0];
    produce(&mut conn, "t", 8, 1).await;
    let all: Vec<i32> = (0..8).collect();
    let stored = conn.call("app", 11, request(1, "t", &all, 1)).await;
    let stored = stored.responses.unwrap();
    let stored = stored[0].partition_responses.as_ref().unwrap();
    assert!(stored.iter().all(|p| p.error_code == 0), "{stored:?}");
    let (_second, mut other) = reader_beside(&first).await;
    let kept = fetch(&mut other, 17, ("t", id), &[(8, 0, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&kept)[0]), [0], "partition 8 is kept");
    first.bucket.slow_reads(Duration::from_secs(600));
    let mut partitions_asked = vec![(8, 0, ROOM)];
    partitions_asked.extend((0..asked).map(|p| (p, 0, ROOM)));
    let limits = Limits {
        max_wait_ms: 500,
        ..ROOMY
    };
    let (answer, took) = timed(fetch(&mut other, 17, ("t", id), &partitions_asked, limits)).await;
    let found = partitions(&answer);
    assert_eq!(bases(found[0]), [0], "partition 8 is answered");
    let storage = code(ErrorCode::KafkaStorageError);
    assert!(
        found[1..].iter().all(|p| p.error_code == storage),
        "{:?}",
        codes(&answer)
    );
    took
}

#[tokio::test(start_paused = true)]
async fn one_partition_whose_file_hangs_is_answered_after_one_get_timeout() {
    let took = hanging(1).await;
    assert!(took < Duration::from_secs(6), "answered after {took:?}");
}

/// Clients give a request 30 s by default (request.timeout.ms), then close the connection.
#[tokio::test(start_paused = true)]
async fn a_file_that_hangs_costs_a_fetch_one_get_timeout_whatever_partitions_it_holds() {
    let took = hanging(8).await;
    assert!(took < Duration::from_secs(6), "answered after {took:?}");
}

/// The name of an object of this cluster, from the name of the first file put.
pub fn object_name(bucket: &Bucket, object: &str) -> String {
    let files = bucket.attempts();
    let cluster = files[0].split('/').next().unwrap();
    format!("{cluster}/{object}")
}

pub async fn put_object(bucket: &Bucket, name: &str, bytes: Bytes) {
    let put = PutPayload::from(bytes);
    let store = bucket.store();
    store
        .put_opts(&Path::from(name), put, PutMode::Create.into())
        .await
        .unwrap();
}

/// The batches of 3 and 4 records that an entry's object holds after 5 other bytes: its offsets
/// are the 7 before the 3 the file holds.
async fn with_an_entry(serving: &Serving, end: u64, records: u32) -> (Bytes, usize) {
    let object = "split/a";
    let (first, second) = (records_of(3, b"entry"), records_of(4, b"entry"));
    let stored: Vec<Bytes> = [first, second]
        .into_iter()
        .map(|frame| Bytes::from(frame.batches[0].clone()))
        .collect();
    let mut bytes = vec![0_u8; 5];
    for batch in &stored {
        bytes.extend_from_slice(batch);
    }
    let name = object_name(&serving.bucket, object);
    put_object(&serving.bucket, &name, Bytes::from(bytes.clone())).await;
    let entry = EntryValue {
        object: object.to_owned(),
        start: 5,
        len: u64::try_from(bytes.len() - 5).unwrap(),
        records,
        max_timestamp_ms: 1,
        ..Default::default()
    };
    let key = format!("d/1/0/l/{end:020}");
    serving.fake.put(key.as_bytes(), &entry.encode_to_vec());
    (stored[1].clone(), bytes.len() - 5)
}

#[tokio::test(start_paused = true)]
async fn an_offset_an_entry_contains_is_read_through_the_entry() {
    let (serving, mut conn, id) = with_topic().await;
    let (_, in_file) = produce(&mut conn, "t", 0, 3).await;
    serving.fake.put(b"d/1/0/l", &encode_counter(10));
    let (second, len) = with_an_entry(&serving, 7, 7).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 5, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let partition = partitions(&answer)[0];
    assert_eq!(
        bases(partition),
        [3, 7],
        "the entry's batch, then the file's"
    );
    assert_eq!(as_sent(&batches(partition)[0]), as_sent_bytes(&second));
    assert_eq!(as_sent(&batches(partition)[1]), in_file, "the file's");
    assert_eq!(
        (partition.high_watermark, partition.log_start_offset),
        (10, Some(0))
    );
    let object = object_name(&serving.bucket, "split/a");
    let read = |(name, range): &(String, std::ops::Range<u64>)| {
        name == &object && *range == (5..5 + u64::try_from(len).unwrap())
    };
    let reads = serving.bucket.reads();
    assert_eq!(reads.iter().filter(|r| read(r)).count(), 1, "{reads:?}");
}

fn as_sent_bytes(bytes: &Bytes) -> Bytes {
    let mut batch = deflated::Batch::try_from(bytes.clone()).unwrap();
    batch.base_offset = 0;
    Bytes::from(batch)
}

#[tokio::test(start_paused = true)]
async fn an_entry_that_begins_past_the_offset_is_not_read() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    serving.fake.put(b"d/1/0/l", &encode_counter(10));
    with_an_entry(&serving, 6, 2).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, code(ErrorCode::UnknownServerError))]);
    let object = object_name(&serving.bucket, "split/a");
    let reads = serving.bucket.reads();
    assert!(reads.iter().all(|(name, _)| *name != object), "{reads:?}");
}

#[tokio::test(start_paused = true)]
async fn the_file_record_gives_the_bytes_whatever_entries_there_are() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    with_an_entry(&serving, 9, 2).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(bases(partitions(&answer)[0]), [0]);
    let object = object_name(&serving.bucket, "split/a");
    let reads = serving.bucket.reads();
    assert!(reads.iter().all(|(name, _)| *name != object), "{reads:?}");
}

#[tokio::test(start_paused = true)]
async fn a_second_broker_on_the_same_stores_reads_what_the_first_produced() {
    let (first, mut conn, id) = with_topic().await;
    let (_, sent) = produce(&mut conn, "t", 0, 2).await;
    let second = first.beside(1).await;
    let mut other = second.connect().await;
    let answer = fetch(&mut other, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0]);
    assert_eq!(as_sent(&batches(found)[0]), sent);
    produce(&mut conn, "t", 0, 3).await;
    let waiting = Limits {
        max_wait_ms: 200,
        ..ROOMY
    };
    let answer = fetch(&mut other, 11, ("t", id), &[(0, 2, ROOM)], waiting).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(bases(partitions(&answer)[0]), [2]);
    let at_end = fetch(&mut other, 17, ("t", id), &[(0, 5, ROOM)], ROOMY).await;
    assert_eq!(codes(&at_end), [(0, 0)], "the new end is not out of range");
    assert_eq!(partitions(&at_end)[0].high_watermark, 5);
}

/// The value of the counter `name`, which counts whole numbers.
fn count(metrics: &PrometheusHandle, name: &str) -> u32 {
    format!("{:.0}", value(metrics, name)).parse().unwrap()
}

/// The GETs of whole files so far.
fn gets(metrics: &PrometheusHandle) -> u32 {
    count(metrics, "kafka_file_gets_total")
}

/// The reads of a file that were answered from memory so far.
fn hits(metrics: &PrometheusHandle) -> u32 {
    count(metrics, "kafka_file_cache_hits_total")
}

/// The polls of the bounds of the partitions fetches wait at, so far.
fn polls(metrics: &PrometheusHandle) -> u32 {
    count(metrics, "kafka_bounds_polls_total")
}

/// The names of the files put to the bucket, in order.
fn files_put(serving: &Serving) -> Vec<String> {
    serving.bucket.attempts()
}

/// A broker that did not write what `first` wrote, on the same stores, and a connection to it.
async fn reader_beside(first: &Serving) -> (Serving, Conn) {
    let second = first.beside(1).await;
    let conn = second.connect().await;
    (second, conn)
}

#[tokio::test(start_paused = true)]
async fn a_file_read_a_second_time_costs_no_get() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (first, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let (_second, mut other) = reader_beside(&first).await;
    for step in ["first", "second"] {
        let answer = fetch(&mut other, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
        assert_eq!(bases(partitions(&answer)[0]), [0], "{step} read");
    }
    assert_eq!((gets(&metrics), hits(&metrics)), (1, 1));
    assert_eq!(first.bucket.reads().len(), 1, "{:?}", first.bucket.reads());
}

#[tokio::test(start_paused = true)]
async fn two_slices_of_one_file_cost_one_get() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    let both = request(1, "t", &[0, 1], 2);
    let answer = conn.call("app", 11, both).await;
    let stored = answer.responses.unwrap();
    let stored = stored[0].partition_responses.as_ref().unwrap();
    assert_eq!(
        stored.iter().map(|s| s.error_code).collect::<Vec<_>>(),
        [0, 0]
    );
    assert_eq!(files_put(&serving).len(), 1, "one file holds both");
    let (_second, mut other) = reader_beside(&serving).await;
    for partition in [0, 1] {
        let ask = [(partition, 0, ROOM)];
        let answer = fetch(&mut other, 17, ("t", id), &ask, ROOMY).await;
        assert_eq!(bases(partitions(&answer)[0]), [0], "partition {partition}");
    }
    assert_eq!(gets(&metrics), 1);
}

#[tokio::test(start_paused = true)]
async fn many_reads_of_a_file_not_kept_at_the_same_moment_make_one_get() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (first, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let (second, _) = reader_beside(&first).await;
    first.bucket.slow_reads(Duration::from_millis(500));
    let mut readers = JoinSet::new();
    for _ in 0..20 {
        let mut other = second.connect().await;
        readers.spawn(async move {
            let ask = [(0, 0, ROOM)];
            let answer = fetch(&mut other, 17, ("t", id), &ask, ROOMY).await;
            bases(partitions(&answer)[0])
        });
    }
    while let Some(found) = readers.join_next().await {
        assert_eq!(found.unwrap(), [0]);
    }
    assert_eq!(gets(&metrics), 1);
    assert_eq!(first.bucket.reads().len(), 1, "{:?}", first.bucket.reads());
}

#[tokio::test(start_paused = true)]
async fn a_broker_reads_a_file_it_wrote_with_no_get() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let (_, sent) = produce(&mut conn, "t", 0, 2).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(as_sent(&batches(partitions(&answer)[0])[0]), sent);
    assert_eq!((gets(&metrics), hits(&metrics)), (0, 1));
    assert!(
        serving.bucket.reads().is_empty(),
        "{:?}",
        serving.bucket.reads()
    );
}

/// The size of the file one produce of 2 records to a new topic puts.
async fn file_size() -> usize {
    let (serving, mut conn, _) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let name = files_put(&serving).remove(0);
    serving.bucket.object(&name).await.unwrap().len()
}

#[tokio::test(start_paused = true)]
async fn past_the_limit_the_least_recently_used_file_is_dropped() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let size = file_size().await;
    let serving = Serving::caching(2 * size + size / 2).await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 1).await[0];
    for _ in 0..3 {
        produce(&mut conn, "t", 0, 2).await;
    }
    // The files hold the offsets 0 and 1, 2 and 3, 4 and 5. The first was dropped when the third
    // was kept.
    let steps = [
        ("the first was dropped", 0, 1),
        ("the third is kept", 4, 1),
        ("the second was dropped when the first was read again", 2, 2),
    ];
    for (step, offset, gets_so_far) in steps {
        let answer = fetch(&mut conn, 17, ("t", id), &[(0, offset, 1)], ROOMY).await;
        assert_eq!(bases(partitions(&answer)[0]), [offset], "{step}");
        assert_eq!(gets(&metrics), gets_so_far, "{step}: GETs");
    }
}

#[tokio::test(start_paused = true)]
async fn a_get_that_fails_is_not_kept() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (first, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let (_second, mut other) = reader_beside(&first).await;
    first.bucket.unreadable(true);
    let answer = fetch(&mut other, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, code(ErrorCode::KafkaStorageError))]);
    assert_eq!(gets(&metrics), 1);
    first.bucket.unreadable(false);
    for step in ["tried again", "kept"] {
        let answer = fetch(&mut other, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
        assert_eq!(codes(&answer), [(0, 0)], "{step}");
        assert_eq!(bases(partitions(&answer)[0]), [0], "{step}");
    }
    assert_eq!(gets(&metrics), 2);
}

#[tokio::test(start_paused = true)]
async fn the_bytes_of_one_file_are_never_answered_for_another() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    let (_, first_sent) = produce(&mut conn, "t", 0, 2).await;
    let (_, second_sent) = produce(&mut conn, "t", 1, 5).await;
    assert_ne!(first_sent, second_sent);
    let (second, _) = reader_beside(&serving).await;
    serving.bucket.slow_reads(Duration::from_millis(200));
    let mut readers = JoinSet::new();
    for (partition, sent) in [(0, first_sent), (1, second_sent)] {
        let mut other = second.connect().await;
        readers.spawn(async move {
            let ask = [(partition, 0, ROOM)];
            let answer = fetch(&mut other, 17, ("t", id), &ask, ROOMY).await;
            (as_sent(&batches(partitions(&answer)[0])[0]), sent)
        });
    }
    while let Some(found) = readers.join_next().await {
        let (read, sent) = found.unwrap();
        assert_eq!(read, sent);
    }
    assert_eq!(gets(&metrics), 2, "one GET for each file");
}

/// Counts the reads of the bounds while `wait` runs: the reads made of pulicat, and the polls
/// the broker counts.
async fn reads_while<T>(
    serving: &Serving,
    metrics: &PrometheusHandle,
    wait: impl Future<Output = T>,
) -> (T, usize, u32) {
    let (reads, polled) = (bounds_reads(serving), polls(metrics));
    let done = wait.await;
    let reads = bounds_reads(serving) - reads;
    (done, reads, polls(metrics) - polled)
}

#[tokio::test(start_paused = true)]
async fn fifty_fetches_waiting_on_the_same_partition_cost_one_read_per_poll() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    fetch(&mut conn, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    let waiting = Limits {
        max_wait_ms: 1000,
        ..ROOMY
    };
    let mut fetches = JoinSet::new();
    for _ in 0..50 {
        let mut other = serving.connect().await;
        fetches.spawn(async move {
            let answer = fetch(&mut other, 17, ("t", id), &[(0, 2, ROOM)], waiting).await;
            codes(&answer)
        });
    }
    let all = async {
        while let Some(codes) = fetches.join_next().await {
            assert_eq!(codes.unwrap(), [(0, 0)]);
        }
    };
    let ((), reads, polled) = reads_while(&serving, &metrics, all).await;
    assert!((19..=21).contains(&reads), "{reads} reads in 1000 ms");
    // The last poll may have begun when the fetches were answered.
    assert!(reads.abs_diff(usize::try_from(polled).unwrap()) <= 1);
}

#[tokio::test(start_paused = true)]
async fn fetches_waiting_on_120_partitions_cost_3_reads_per_poll() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 120).await[0];
    let asked: Vec<(i32, i64, i32)> = (0..120).map(|p| (p, 0, ROOM)).collect();
    fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    let waiting = Limits {
        max_wait_ms: 500,
        ..ROOMY
    };
    let wait = fetch(&mut conn, 17, ("t", id), &asked, waiting);
    let (answer, reads, polled) = reads_while(&serving, &metrics, wait).await;
    assert_eq!(partitions(&answer).len(), 120);
    assert!(polled >= 9, "{polled} polls in 500 ms");
    assert_eq!(reads, 3 * usize::try_from(polled).unwrap());
}

#[tokio::test(start_paused = true)]
async fn with_no_fetch_and_with_bounds_read_lately_pulicat_is_not_read() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    produce(&mut conn, "t", 0, 2).await;
    let first = fetch(&mut conn, 17, ("t", id), &[(0, 0, 1)], ROOMY).await;
    assert_eq!(bases(partitions(&first)[0]), [0], "one batch of the two");
    sleep(Duration::from_millis(200)).await;
    let below = fetch(&mut conn, 17, ("t", id), &[(0, 0, 1)], ROOMY);
    let (answer, reads, polled) = reads_while(&serving, &metrics, below).await;
    assert_eq!(bases(partitions(&answer)[0]), [0]);
    assert_eq!(
        (reads, polled),
        (0, 0),
        "a fetch below the end, bounds read lately"
    );
    let ((), reads, polled) = reads_while(&serving, &metrics, sleep(Duration::from_secs(3))).await;
    assert_eq!((reads, polled), (0, 0), "no fetch");
}

#[tokio::test(start_paused = true)]
async fn a_newer_log_start_read_at_the_same_file_record_is_taken() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    let held = fetch(&mut conn, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(partitions(&held)[0].log_start_offset, Some(0));
    serving.fake.put(b"d/1/0/s", &encode_counter(1));
    fetch(&mut conn, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    sleep(Duration::from_millis(200)).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(partitions(&answer)[0].log_start_offset, Some(1));
    assert_eq!(partitions(&answer)[0].high_watermark, 3);
}

#[tokio::test(start_paused = true)]
async fn a_consumer_far_behind_is_told_an_end_at_most_about_a_second_old_for_one_read_a_second() {
    let (serving, mut conn, id) = with_topic().await;
    for _ in 0..3 {
        produce(&mut conn, "t", 0, 2).await;
    }
    let mut other = serving.connect().await;
    let before = bounds_reads(&serving);
    let commits = std::sync::Mutex::new(Vec::new());
    let producing = async {
        for _ in 0..12 {
            sleep(Duration::from_millis(300)).await;
            let (base, _) = produce(&mut other, "t", 0, 2).await;
            commits.lock().unwrap().push((Instant::now(), base + 2));
        }
    };
    let told = std::sync::Mutex::new(Vec::new());
    let consuming = async {
        for _ in 0..60 {
            let answer = fetch(&mut conn, 17, ("t", id), &[(0, 0, 1)], ROOMY).await;
            let end = partitions(&answer)[0].high_watermark;
            told.lock().unwrap().push((Instant::now(), end));
            sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::join!(producing, consuming);
    let reads = bounds_reads(&serving) - before;
    let commits = commits.into_inner().unwrap();
    let mut oldest = Duration::ZERO;
    for (at, end) in told.into_inner().unwrap() {
        let newer = commits.iter().find(|&&(_, e)| e > end);
        if let Some(&(since, _)) = newer {
            oldest = oldest.max(at.saturating_duration_since(since));
        }
    }
    assert!(
        oldest <= Duration::from_millis(1200),
        "told an end {oldest:?} old"
    );
    assert!(reads <= 7, "{reads} reads in 6 s");
}

/// Consumer on `other` fetches at the end of `t` every 10 ms with no wait until it gets a record
/// of offset 2 or later; a producer of `first` sends one after 300 ms. Returns how long after
/// the produce was answered the consumer had the record.
async fn lag_after_a_produce(
    first: &mut Conn,
    other: &mut Conn,
    id: [u8; 16],
    limits: Limits,
) -> Duration {
    let consuming = async {
        loop {
            let answer = fetch(other, 17, ("t", id), &[(0, 2, ROOM)], limits).await;
            if !batches(partitions(&answer)[0]).is_empty() {
                return Instant::now();
            }
            sleep(Duration::from_millis(10)).await;
        }
    };
    let producing = async {
        sleep(Duration::from_millis(300)).await;
        produce(first, "t", 0, 3).await;
        Instant::now()
    };
    let (seen, produced) = tokio::join!(consuming, producing);
    seen.saturating_duration_since(produced)
}

#[tokio::test(start_paused = true)]
async fn a_client_fetching_at_the_end_again_and_again_sees_a_record_within_two_polls() {
    let (first, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let (_second, mut other) = reader_beside(&first).await;
    let lag = lag_after_a_produce(&mut conn, &mut other, id, ROOMY).await;
    assert!(lag <= Duration::from_millis(100), "seen after {lag:?}");
}

#[tokio::test(start_paused = true)]
async fn a_waiting_fetch_is_answered_within_one_poll_of_the_commit() {
    let (first, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let (_second, mut other) = reader_beside(&first).await;
    let waiting = Limits {
        max_wait_ms: 20_000,
        ..ROOMY
    };
    let lag = lag_after_a_produce(&mut conn, &mut other, id, waiting).await;
    assert!(lag <= Duration::from_millis(50), "answered after {lag:?}");
}

#[tokio::test(start_paused = true)]
async fn a_fetch_that_does_not_wait_sees_what_was_committed_while_nobody_fetched() {
    let (first, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    let (_second, mut other) = reader_beside(&first).await;
    let at_end = fetch(&mut other, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&at_end)[0]), Vec::<i64>::new());
    sleep(Duration::from_secs(2)).await;
    produce(&mut conn, "t", 0, 3).await;
    let answer = fetch(&mut other, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(bases(partitions(&answer)[0]), [2]);
    assert_eq!(partitions(&answer)[0].high_watermark, 5);
}

#[tokio::test(start_paused = true)]
async fn the_end_a_broker_reports_never_goes_back() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(partitions(&answer)[0].high_watermark, 3);
    // A later read of pulicat that is older than the one held: fewer records, and an earlier
    // file record.
    serving.fake.put(b"i", &encode_counter(0));
    serving.fake.put(b"d/1/0/l", &encode_counter(1));
    sleep(Duration::from_millis(200)).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(partitions(&answer)[0].high_watermark, 3);
}

#[tokio::test(start_paused = true)]
async fn while_pulicat_cannot_be_read_a_waiting_fetch_answers_empty_and_works_again_after() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 2).await;
    fetch(&mut conn, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    serving.fake.cut_off(true);
    let waiting = Limits {
        max_wait_ms: 500,
        ..ROOMY
    };
    let ask = [(0, 2, ROOM)];
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &ask, waiting)).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(bases(partitions(&answer)[0]), Vec::<i64>::new());
    assert!(
        took >= Duration::from_millis(500),
        "answered after {took:?}"
    );
    assert!(took < Duration::from_millis(700), "answered after {took:?}");
    serving.fake.cut_off(false);
    let mut other = serving.connect().await;
    let waiting = Limits {
        max_wait_ms: 30_000,
        ..ROOMY
    };
    let fetching = timed(fetch(&mut conn, 17, ("t", id), &ask, waiting));
    let producing = async {
        sleep(Duration::from_millis(200)).await;
        produce(&mut other, "t", 0, 3).await.0
    };
    let ((answer, took), base) = tokio::join!(fetching, producing);
    assert_eq!(base, 2);
    assert_eq!(bases(partitions(&answer)[0]), [2]);
    assert!(took < Duration::from_secs(10), "answered after {took:?}");
}

/// Stores `count` records of `value` in partition 0 of `t`, sending again while the broker refuses
/// them: its base offset.
async fn stored(conn: &mut Conn, count: i32, value: &'static [u8]) -> i64 {
    loop {
        let answer = conn
            .call("app", 11, sending("t", records_of(count, value)))
            .await;
        let stored = &answer.responses.unwrap()[0];
        let stored = &stored.partition_responses.as_ref().unwrap()[0];
        if stored.error_code == 0 {
            return stored.base_offset;
        }
    }
}

/// The offset and first byte of each record of a partition.
fn values(partition: &PartitionData) -> Vec<(i64, u8)> {
    let mut found = Vec::new();
    for batch in batches(partition) {
        let read = inflated::Batch::try_from(batch).unwrap();
        for record in &read.records {
            let offset = batch.base_offset + i64::from(record.offset_delta);
            found.push((offset, record.value.as_ref().unwrap()[0]));
        }
    }
    found
}

/// `t` with 3 records `o`, fetched once by name through a broker, then deleted and created again
/// through a second broker, which stores 5 records `n` in it: the two brokers, and a connection to
/// the first.
async fn created_again() -> (Serving, Serving, Conn) {
    let (first, mut reading, _) = with_topic().await;
    let second = first.beside(1).await;
    let mut other = second.connect().await;
    assert_eq!(stored(&mut other, 3, b"o").await, 0);
    let answer = fetch(&mut reading, 11, ("t", [0; 16]), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(
        values(partitions(&answer)[0]),
        [(0, b'o'), (1, b'o'), (2, b'o')]
    );
    let deleted = delete(&mut other, 5, deletes_by_name(&["t"], 30_000)).await;
    assert_eq!(deleted[0].2, 0, "{deleted:?}");
    create_ok(&mut other, &["t"], 1).await;
    assert_eq!(stored(&mut other, 3, b"n").await, 0);
    assert_eq!(stored(&mut other, 2, b"n").await, 3);
    (first, second, reading)
}

#[tokio::test(start_paused = true)]
async fn a_fetch_by_name_after_the_topic_is_created_again_reads_only_the_new_topic() {
    let (_first, _second, mut reading) = created_again().await;
    let answer = fetch(&mut reading, 11, ("t", [0; 16]), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = values(partitions(&answer)[0]);
    assert_eq!(
        found,
        [(0, b'n'), (1, b'n'), (2, b'n'), (3, b'n'), (4, b'n')]
    );
}

#[tokio::test(start_paused = true)]
async fn the_end_listed_after_the_topic_is_created_again_is_not_out_of_range_for_a_fetch_by_name() {
    let (_first, _second, mut reading) = created_again().await;
    let (listed, end, _) = one(&mut reading, 7, (0, LATEST)).await;
    assert_eq!((listed, end), (0, 5));
    let answer = fetch(&mut reading, 11, ("t", [0; 16]), &[(0, end, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
}

/// Partition `partition` of `t`, the first topic of a cluster.
pub fn of_t(partition: u32) -> TopicPartition {
    at(TopicNum(1), partition)
}

/// Compaction on the stores that `serving` writes, which hold a file already.
pub fn compaction_of(serving: &Serving, knobs: Knobs) -> (Setup, Compactor, Planner) {
    let first = files_put(serving).remove(0);
    let cluster = first.split('/').next().unwrap();
    let setup = Setup::on(serving.fake.clone(), serving.bucket.clone(), cluster);
    let compactor = setup.compactor(0, knobs);
    (setup, compactor, Planner::default())
}

/// Settings with which each file is a split of its own into the fast lane `bf0`, whatever its
/// size, so that no window is closed out before it is sealed.
pub fn all_fast() -> Knobs {
    Knobs {
        fast_slice_bytes: 1,
        ..fast()
    }
}

/// A connection to a new broker `node` on the stores of `first`, which holds no file record of
/// what was split and trimmed before it started, and keeps no object.
pub async fn through(first: &Serving, node: i32) -> (Serving, Conn) {
    let other = first.beside(node).await;
    let conn = other.connect().await;
    (other, conn)
}

/// What the counters of a fetch's cost gained since they were `before`: the GETs and the bytes
/// of data not yet split, of entries, of window records, of hours and of days.
pub fn gained(metrics: &PrometheusHandle, before: [(u64, u64); 5]) -> [(u64, u64); 5] {
    let now = counted(metrics);
    std::array::from_fn(|n| (now[n].0 - before[n].0, now[n].1 - before[n].1))
}

/// The bytes of the batches of a partition of an answer.
fn bytes_sent(partition: &PartitionData) -> u64 {
    let sizes = batches(partition).iter().map(|batch| as_sent(batch).len());
    sizes.sum::<usize>() as u64
}

/// The reads of the bucket of `serving` after its first `before`, each with its object's name
/// below the cluster id.
pub fn gets_after(serving: &Serving, before: usize) -> Vec<(String, std::ops::Range<u64>)> {
    let reads = serving.bucket.reads().split_off(before).into_iter();
    reads
        .map(|(name, range)| (name.split_once('/').unwrap().1.to_owned(), range))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn after_the_split_a_fetch_reads_its_entrys_range_once_and_counts_the_bytes_it_sends() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let mut sent = Vec::new();
    for count in [2, 3, 4] {
        sent.push(produce(&mut conn, "t", 0, count).await.1);
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    // One range holds the three batches, with the offsets 0, 2 and 5 written into them.
    let rows = entries(&setup, of_t(0));
    let [(9, row)] = &rows[..] else {
        panic!("expected one entry, got {rows:?}");
    };
    assert_eq!((row.base, row.records), (Some(0), 9));
    let range = (row.object.clone(), row.start..row.start + row.len);

    let (_second, mut reader) = through(&serving, 1).await;
    let (reads, before) = (serving.bucket.reads().len(), counted(&metrics));
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [2, 5], "the batch that holds 3, and the next");
    assert_eq!(as_sent(&batches(found)[0]), sent[1]);
    assert_eq!(as_sent(&batches(found)[1]), sent[2]);
    assert_eq!(found.high_watermark, 9);
    assert_eq!(
        gets_after(&serving, reads),
        [range],
        "one GET, of the range"
    );
    let bytes = (sent[1].len() + sent[2].len()) as u64;
    assert_eq!(bytes_sent(found), bytes);
    let entry = [(0, 0), (1, bytes), (0, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), entry);

    // A second fetch of that range makes no GET, and its bytes are counted.
    let before = counted(&metrics);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 8, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [5]);
    assert_eq!(gets_after(&serving, reads).len(), 1);
    let kept = [(0, 0), (0, sent[2].len() as u64), (0, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), kept);
}

#[tokio::test(start_paused = true)]
async fn after_the_seal_a_fetch_reads_the_index_object_and_a_range_and_keeps_both() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let mut sent = Vec::new();
    for count in [2, 3, 4] {
        sent.push(produce(&mut conn, "t", 0, count).await.1);
    }
    // Each file is a split into the fast lane, and the window is sealed once it has closed.
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    let ranges = entries(&setup, of_t(0));
    assert_eq!(ranges.len(), 3);
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let [(9, row)] = &rows[..] else {
        panic!("expected one window record, got {rows:?}");
    };
    assert!(row.object.starts_with("ix/"), "{row:?}");
    let last = &ranges[2].1;

    let (_second, mut reader) = through(&serving, 1).await;
    let (reads, before) = (serving.bucket.reads().len(), counted(&metrics));
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 6, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [5]);
    assert_eq!(as_sent(&batches(found)[0]), sent[2]);
    let two = [
        (row.object.clone(), 0..u64::MAX),
        (last.object.clone(), last.start..last.start + last.len),
    ];
    assert_eq!(gets_after(&serving, reads), two);
    let window = [(0, 0), (0, 0), (2, sent[2].len() as u64), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), window);

    // Both are kept: the next fetch of that range makes no GET.
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 8, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [5]);
    assert_eq!(gets_after(&serving, reads).len(), 2);
    assert_eq!(
        gained(&metrics, before)[2].0,
        2,
        "GETs through the window record"
    );
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_is_fetched_with_its_offsets_written_in_and_fails_alone_when_gone() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    let (_, first) = produce(&mut conn, "t", 0, 2).await;
    let (_, second) = produce(&mut conn, "t", 0, 3).await;
    let (_, other) = produce(&mut conn, "t", 1, 4).await;
    // The second file is gone while it is split, so its slice stays where it lies.
    let name = files_put(&serving).remove(1);
    let stored = serving.bucket.object(&name).await.unwrap();
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let rows = entries(&setup, of_t(0));
    let [(2, _), (5, left)] = &rows[..] else {
        panic!("expected an entry and a file left in place, got {rows:?}");
    };
    assert_eq!((left.object.as_str(), left.base), (below_cluster, Some(2)));
    assert!(left.left_in_lane.is_some(), "{left:?}");

    // While the object cannot be read, its partition fails and the other is answered.
    let asked = [(0, 3, ROOM), (1, 0, ROOM)];
    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(codes(&answer), [(0, storage), (1, 0)]);
    let found = partitions(&answer);
    assert!(batches(found[0]).is_empty());
    assert_eq!(as_sent(&batches(found[1])[0]), other);

    // Once it is back, its batch is sent with the offset it has in the log.
    put_object(&serving.bucket, &name, stored).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0, 2]);
    assert_eq!(as_sent(&batches(found)[0]), first);
    assert_eq!(as_sent(&batches(found)[1]), second);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 4, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [2], "inside its batch");
}

#[tokio::test(start_paused = true)]
async fn a_fetch_over_the_wire_answers_the_same_in_all_four_states() {
    let (serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 4, 2] {
        produce(&mut conn, "t", 0, count).await;
    }
    let mut answers = Vec::new();
    let mut node = 0;
    let mut answer = async |state: &str| {
        node += 1;
        let (_other, mut reader) = through(&serving, node).await;
        let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
        assert_eq!(bases(partitions(&answer)[0]), [2, 5, 9], "{state}");
        answers.push((state.to_owned(), answer));
    };
    answer("before the split").await;
    // A slow lane: each file is split, the window is closed out, and then it is sealed.
    let (setup, compactor, mut planner) = compaction_of(&serving, each_file());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let mut rows = vec![entries(&setup, of_t(0))];
    answer("after the split").await;
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    compactor.work().await.unwrap();
    rows.push(entries(&setup, of_t(0)));
    answer("after the closeout").await;
    settle(&setup, &compactor, &mut planner).await;
    rows.push(entries(&setup, of_t(0)));
    answer("after the seal").await;

    let shapes: Vec<(usize, bool)> = rows
        .iter()
        .map(|rows| (rows.len(), rows[0].1.object.starts_with("ix/")))
        .collect();
    assert_eq!(shapes, [(4, false), (1, false), (1, true)]);
    let (_, first) = &answers[0];
    for (state, answer) in &answers[1..] {
        assert_eq!(answer, first, "{state}");
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_runs_on_from_a_window_record_through_an_entry_into_data_not_yet_split() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let (serving, mut conn, id) = with_topic().await;
    let mut sent = Vec::new();
    for count in [2, 3] {
        sent.push(produce(&mut conn, "t", 0, count).await.1);
    }
    // The first window, sealed; a file of the next window, split; and a file not yet split.
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    sent.push(produce(&mut conn, "t", 0, 4).await.1);
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    sent.push(produce(&mut conn, "t", 0, 5).await.1);
    let rows = entries(&setup, of_t(0));
    let [(5, sealed), (9, entry)] = &rows[..] else {
        panic!("expected a window record and an entry, got {rows:?}");
    };
    assert!(sealed.object.starts_with("ix/") && entry.object.starts_with("ln/"));

    let (_second, mut reader) = through(&serving, 1).await;
    let (reads, before) = (serving.bucket.reads().len(), counted(&metrics));
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0, 2, 5, 9], "in one answer");
    for (batch, sent) in batches(found).iter().zip(&sent) {
        assert_eq!(&as_sent(batch), sent);
    }
    assert_eq!(found.high_watermark, 14);
    // The index object and two ranges; the range of the entry; the level-0 file, whole.
    let size = |n: usize| sent[n].len() as u64;
    let each = [
        (1, size(3)),
        (1, size(2)),
        (3, size(0) + size(1)),
        (0, 0),
        (0, 0),
    ];
    assert_eq!(gained(&metrics, before), each);
    assert_eq!(gets_after(&serving, reads).len(), 5);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_at_a_log_start_inside_a_range_returns_the_batch_that_holds_it() {
    let (serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 4] {
        produce(&mut conn, "t", 0, count).await;
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    assert_eq!(entries(&setup, of_t(0)).len(), 1, "one range");
    serving.fake.put(b"d/1/0/s", &encode_counter(3));

    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [2, 5], "not the batch before it");
    assert_eq!(found.log_start_offset, Some(3));
    let below = fetch(&mut reader, 17, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    assert_eq!(codes(&below), [(0, code(ErrorCode::OffsetOutOfRange))]);
}

#[tokio::test(start_paused = true)]
async fn an_offset_whose_rows_were_deleted_is_out_of_range_once_the_start_has_moved() {
    let (serving, mut conn, id) = with_topic().await;
    for count in [2, 3, 4] {
        produce(&mut conn, "t", 0, count).await;
    }
    let (setup, compactor, mut planner) = compaction_of(&serving, each_file());
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let ends: Vec<u64> = entries(&setup, of_t(0)).iter().map(|row| row.0).collect();
    assert_eq!(ends, [2, 5, 9]);

    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [0, 2, 5]);
    // The start moves and the rows below it go, while this broker still holds the old start.
    serving.fake.put(b"d/1/0/s", &encode_counter(5));
    for end in [2, 5] {
        serving.fake.delete(format!("d/1/0/l/{end:020}").as_bytes());
    }
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 3, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, code(ErrorCode::OffsetOutOfRange))]);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 5, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [5]);
    assert_eq!(partitions(&answer)[0].log_start_offset, Some(5));
}

#[tokio::test(start_paused = true)]
async fn an_object_of_a_window_record_that_cannot_be_read_fails_its_partition_only() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 3).await;
    let (setup, compactor, mut planner) = compaction_of(&serving, all_fast());
    settle(&setup, &compactor, &mut planner).await;
    let range = entries(&setup, of_t(0)).remove(0).1.object;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let index = entries(&setup, of_t(0)).remove(0).1.object;
    assert!(index.starts_with("ix/") && range.starts_with("ln/"));
    // The other partition is in a file not yet split.
    produce(&mut conn, "t", 1, 2).await;

    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let storage = code(ErrorCode::KafkaStorageError);
    for (node, object) in [(1, &index), (2, &range)] {
        let name = object_name(&serving.bucket, object);
        let (_other, mut reader) = through(&serving, node).await;
        let reads = serving.bucket.reads().len();
        serving.bucket.unreadable_object(&name, true);
        let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
        assert_eq!(codes(&answer), [(0, storage), (1, 0)], "without {object}");
        let found = partitions(&answer);
        assert!(batches(found[0]).is_empty());
        assert_eq!(bases(found[1]), [0]);
        // The GET that failed is made again by the next fetch.
        serving.bucket.unreadable_object(&name, false);
        let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
        assert_eq!(codes(&answer), [(0, 0), (1, 0)], "with {object}");
        assert_eq!(bases(partitions(&answer)[0]), [0]);
        let gets = gets_after(&serving, reads);
        let of_object = gets.iter().filter(|(name, _)| name == object);
        assert_eq!(of_object.count(), 2, "{gets:?}");
    }

    // A range that S3 does not give costs the fetch one GET timeout, and its partition only.
    let (_other, mut reader) = through(&serving, 3).await;
    let kept = fetch(&mut reader, 17, ("t", id), &[(1, 0, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&kept)[0]), [0], "partition 1 is kept");
    serving.bucket.slow_reads(Duration::from_secs(600));
    let (answer, took) = timed(fetch(&mut reader, 17, ("t", id), &asked, ROOMY)).await;
    assert_eq!(codes(&answer), [(0, storage), (1, 0)]);
    assert_eq!(bases(partitions(&answer)[1]), [0]);
    assert!(took >= Duration::from_secs(5), "answered after {took:?}");
    assert!(took < Duration::from_secs(6), "answered after {took:?}");
}

/// A row of partition 0 of `t` for the offsets `base..end`, over `stored`, the bytes of the new
/// object `object` of the cluster of `serving`.
pub async fn with_a_row(serving: &Serving, row: EntryValue, end: u64, stored: &[Bytes]) {
    let name = object_name(&serving.bucket, &row.object);
    put_object(&serving.bucket, &name, stored.concat().into()).await;
    let row = EntryValue {
        len: stored.iter().map(|batch| batch.len() as u64).sum(),
        max_timestamp_ms: i64::MAX,
        ..row
    };
    let key = format!("d/1/0/l/{end:020}");
    serving.fake.put(key.as_bytes(), &row.encode_to_vec());
}

/// The bytes of a batch of `count` records as a producer sends it, with `base` stored as its
/// base offset.
pub fn stored_at(base: i64, count: i32) -> Bytes {
    let mut batch = records_of(count, b"row").batches.remove(0);
    batch.base_offset = base;
    Bytes::from(batch)
}

/// A broker with `t` of two partitions: partition 1 holds one batch, and the log of partition 0
/// ends at 30 and holds the rows that the test writes. Returns the topic's id too.
pub async fn with_rows_by_hand() -> (Serving, Conn, [u8; 16]) {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 1, 1).await;
    serving.fake.put(b"d/1/0/l", &encode_counter(30));
    (serving, conn, id)
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_whose_bytes_do_not_hold_its_rows_records_fails_its_partition() {
    let left = |object: &str| EntryValue {
        object: object.to_owned(),
        records: 30,
        base: Some(0),
        left_in_lane: Some("bf0".to_owned()),
        ..EntryValue::default()
    };
    let storage = code(ErrorCode::KafkaStorageError);
    // The row says 30 records. The bytes hold 40, or 20; a fetch is at the row's start, at its
    // last batch, or, where the bytes hold too few, past what they hold.
    let cases: [(&str, &[i32], i64, i32); 5] = [
        ("more, from the start", &[10, 10, 20], 0, ROOM),
        ("more, from the last batch", &[10, 10, 20], 25, ROOM),
        ("fewer, from the start", &[10, 10], 0, ROOM),
        ("fewer, past what they hold", &[10, 10], 25, ROOM),
        (
            "fewer, past what they hold, with little room",
            &[10, 10],
            20,
            1,
        ),
    ];
    for (step, held, offset, room) in cases {
        let (serving, mut conn, id) = with_rows_by_hand().await;
        let stored: Vec<Bytes> = held.iter().map(|&count| stored_at(0, count)).collect();
        with_a_row(&serving, left("wal/9/9"), 30, &stored).await;
        let asked = [(0, offset, room), (1, 0, ROOM)];
        let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
        assert_eq!(codes(&answer), [(0, storage), (1, 0)], "{step}");
        let found = partitions(&answer);
        assert!(batches(found[0]).is_empty(), "{step}: no batch is sent");
        assert_eq!(bases(found[1]), [0], "{step}: the other partition");
    }
    // The bytes that hold what the row says are sent, with their offsets written in.
    let (serving, mut conn, id) = with_rows_by_hand().await;
    let stored = [10, 10, 10].map(|count| stored_at(0, count));
    with_a_row(&serving, left("wal/9/9"), 30, &stored).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 15, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [10, 20]);
    // Bytes that are not whole batches fail their partition the same way.
    let (serving, mut conn, id) = with_rows_by_hand().await;
    let cut = stored_at(0, 30).slice(..70);
    with_a_row(&serving, left("wal/9/9"), 30, &[cut]).await;
    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(codes(&answer), [(0, storage), (1, 0)], "not whole batches");
}

#[tokio::test(start_paused = true)]
async fn a_row_of_a_lane_file_whose_first_batch_stores_another_offset_is_a_stored_fault() {
    let range = |base: u64| EntryValue {
        object: "ln/bf0/0/9/0".to_owned(),
        records: 30,
        base: Some(base),
        ..EntryValue::default()
    };
    // The batches of a lane file carry their offsets: 0, 10 and 20.
    let stored = [0, 10, 20].map(|base| stored_at(base, 10));
    let (serving, mut conn, id) = with_rows_by_hand().await;
    with_a_row(&serving, range(0), 30, &stored).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 15, ROOM)], ROOMY).await;
    assert_eq!(bases(partitions(&answer)[0]), [10, 20]);

    // The same bytes under a row that says they start at 5: they are other batches.
    let (serving, mut conn, id) = with_rows_by_hand().await;
    serving.fake.put(b"d/1/0/l", &encode_counter(35));
    with_a_row(&serving, range(5), 35, &stored).await;
    let asked = [(0, 15, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    let fault = code(ErrorCode::UnknownServerError);
    assert_eq!(codes(&answer), [(0, fault), (1, 0)]);
    let found = partitions(&answer);
    assert!(batches(found[0]).is_empty(), "no batch is sent");
    assert_eq!(bases(found[1]), [0]);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_answers_no_batch_past_the_end_it_names() {
    let (serving, mut conn, id) = with_topic().await;
    let (_, first) = produce(&mut conn, "t", 0, 3).await;
    // A row for the offsets 0 to 2, and no file record: as after a split.
    let row = |records: u32| EntryValue {
        object: format!("split/{records}"),
        records,
        ..EntryValue::default()
    };
    with_a_row(&serving, row(3), 3, std::slice::from_ref(&first)).await;
    serving.fake.delete(format!("i/{:020}", 1).as_bytes());
    let (_second, mut reader) = through(&serving, 1).await;
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    let found = partitions(&answer)[0];
    assert_eq!((bases(found), found.high_watermark), (vec![0], 3));
    assert_eq!(as_sent(&batches(found)[0]), first);

    // Two more records are committed, and a row that holds them with the first three takes the
    // place of the first row, at once: the second broker still holds the end it read.
    serving.fake.put(b"d/1/0/l", &encode_counter(5));
    serving.fake.put(b"i", &encode_counter(2));
    let second = Bytes::from(records_of(2, b"value").batches.remove(0));
    with_a_row(&serving, row(5), 5, &[first.clone(), second]).await;
    serving.fake.delete(format!("d/1/0/l/{:020}", 3).as_bytes());
    let polls = bounds_reads(&serving);
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    let found = partitions(&answer)[0];
    assert_eq!(bases(found), [0, 3]);
    let last = batches(found).last().unwrap();
    let end = last.base_offset + i64::from(last.record_count);
    assert!(
        found.high_watermark >= end,
        "a batch that ends at {end} under a high watermark of {}",
        found.high_watermark
    );
    assert_eq!(found.high_watermark, 5);
    assert_eq!(
        bounds_reads(&serving) - polls,
        1,
        "the bounds are read again"
    );
}

#[tokio::test(start_paused = true)]
async fn the_bytes_counted_are_those_sent_after_the_cut_and_once_when_a_fetch_gathers_twice() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 3).await[0];
    let mut sent = Vec::new();
    for partition in 0..3 {
        sent.push(produce(&mut conn, "t", partition, 2).await.1);
    }
    let size = sent[0].len();
    // Every partition is read, and the answer has room for the first batch and one more.
    let limits = Limits {
        max_bytes: i32::try_from(2 * size + size / 2).unwrap(),
        ..ROOMY
    };
    let asked = [(0, 0, ROOM), (1, 0, ROOM), (2, 0, ROOM)];
    let before = counted(&metrics);
    let answer = fetch(&mut conn, 17, ("t", id), &asked, limits).await;
    let found = partitions(&answer);
    let counts: Vec<usize> = found.iter().map(|p| batches(p).len()).collect();
    assert_eq!(counts, [1, 1, 0]);
    let unsplit = [(0, 2 * size as u64), (0, 0), (0, 0), (0, 0), (0, 0)];
    assert_eq!(gained(&metrics, before), unsplit, "two batches are sent");

    // A fetch that waits for more than is there reads the partition again when more arrives.
    let waiting = Limits {
        max_wait_ms: 10_000,
        min_bytes: i32::try_from(2 * size).unwrap(),
        max_bytes: 1 << 20,
    };
    let before = counted(&metrics);
    let mut other = serving.connect().await;
    let fetched = tokio::spawn(async move {
        let answer = fetch(&mut other, 17, ("t", id), &[(0, 0, ROOM)], waiting).await;
        bases(partitions(&answer)[0])
    });
    sleep(Duration::from_millis(500)).await;
    assert_eq!(gained(&metrics, before), [(0, 0); 5], "nothing is sent yet");
    produce(&mut conn, "t", 0, 2).await;
    assert_eq!(fetched.await.unwrap(), [0, 2]);
    assert_eq!(gained(&metrics, before), unsplit, "each batch once");
}

/// The code of each partition of an answer, and the base offsets of its batches.
fn sent(answer: &FetchResponse) -> Vec<(i16, Vec<i64>)> {
    let found = partitions(answer);
    found.iter().map(|p| (p.error_code, bases(p))).collect()
}

#[tokio::test(start_paused = true)]
async fn a_fetch_sends_what_it_read_before_a_file_left_in_place_that_is_gone() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 2).await;
    produce(&mut conn, "t", 0, 3).await;
    produce(&mut conn, "t", 1, 4).await;
    // The second file is gone while it is split, and stays gone: its offsets, 2 to 4, cannot be
    // read.
    let name = files_put(&serving).remove(1);
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    let ends: Vec<u64> = entries(&setup, of_t(0)).iter().map(|row| row.0).collect();
    assert_eq!(ends, [2, 5]);

    let (_second, mut reader) = through(&serving, 1).await;
    // From 0: the batch before the file is sent, with no error.
    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0]), (0, vec![0])]);
    assert_eq!(partitions(&answer)[0].high_watermark, 5);
    // From 2, where the file begins: its error, and the other partition as before.
    let asked = [(0, 2, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(sent(&answer), [(storage, vec![]), (0, vec![0])]);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_sends_what_it_read_before_a_row_that_leads_to_other_batches() {
    let range = |number: u32, base: u64, records: u32| EntryValue {
        object: format!("ln/bf0/0/9/{number}"),
        records,
        base: Some(base),
        ..EntryValue::default()
    };
    let (serving, mut conn, id) = with_rows_by_hand().await;
    // The first range holds the offsets 0 to 9. The row of the second says 10 to 29, and the
    // first batch of its bytes stores the offset 0.
    with_a_row(&serving, range(0, 0, 10), 10, &[stored_at(0, 10)]).await;
    let other = [0, 10].map(|base| stored_at(base, 10));
    with_a_row(&serving, range(1, 10, 20), 30, &other).await;

    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0]), (0, vec![0])]);
    let asked = [(0, 10, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
    let fault = code(ErrorCode::UnknownServerError);
    assert_eq!(sent(&answer), [(fault, vec![]), (0, vec![0])]);
}

#[tokio::test(start_paused = true)]
async fn a_fetch_sends_what_it_read_before_a_level_0_file_that_cannot_be_read() {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 2).await[0];
    produce(&mut conn, "t", 0, 2).await;
    produce(&mut conn, "t", 0, 3).await;
    produce(&mut conn, "t", 1, 4).await;
    let files = files_put(&serving);
    assert_eq!(files.len(), 3, "one file each: {files:?}");
    // A broker that wrote none of the files reads each from the bucket, and the second, which
    // holds the offsets 2 to 4, cannot be read.
    serving.bucket.unreadable_object(&files[1], true);
    let (_second, mut reader) = reader_beside(&serving).await;

    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0]), (0, vec![0])]);
    let asked = [(0, 2, ROOM), (1, 0, ROOM)];
    let answer = fetch(&mut reader, 17, ("t", id), &asked, ROOMY).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(sent(&answer), [(storage, vec![]), (0, vec![0])]);
}

/// The row of a file left in place in the lane `bf0`, which says that `object` holds the
/// offsets 0 to 29.
pub fn left_in_place(object: &str) -> EntryValue {
    EntryValue {
        object: object.to_owned(),
        records: 30,
        base: Some(0),
        left_in_lane: Some("bf0".to_owned()),
        ..EntryValue::default()
    }
}

#[tokio::test(start_paused = true)]
async fn a_file_left_in_place_of_another_number_of_records_sends_no_batch_with_room_for_one() {
    let storage = code(ErrorCode::KafkaStorageError);
    // The row says 30 records, and its bytes hold 40, or 20. Each fetch has room for one batch.
    for held in [&[10, 10, 20][..], &[10, 10]] {
        let (serving, mut conn, id) = with_rows_by_hand().await;
        let stored: Vec<Bytes> = held.iter().map(|&count| stored_at(0, count)).collect();
        with_a_row(&serving, left_in_place("wal/9/9"), 30, &stored).await;
        for offset in [0, 10, 20] {
            let asked = [(0, offset, 1), (1, 0, ROOM)];
            let answer = fetch(&mut conn, 17, ("t", id), &asked, ROOMY).await;
            let expected = [(storage, vec![]), (0, vec![0])];
            assert_eq!(sent(&answer), expected, "{held:?} from {offset}");
        }
    }
}

/// What a fetch of partition 0 of `t` from `offset` answers when its row ends past the end held
/// and the log start has moved to 120 meanwhile: its code, the base offsets of its batches, and
/// the start and the end it names.
async fn fetched_after_the_start_moved(offset: i64) -> (i16, Vec<i64>, (Option<i64>, i64)) {
    let row = |object: &str, records: u32| EntryValue {
        object: object.to_owned(),
        records,
        ..EntryValue::default()
    };
    let batch = stored_at(0, 50);
    let (serving, mut conn, id) = with_rows_by_hand().await;
    // Two rows for the offsets 0 to 99. The broker reads them, and so holds the bounds 0 and 100.
    serving.fake.put(b"d/1/0/l", &encode_counter(100));
    let one = std::slice::from_ref(&batch);
    with_a_row(&serving, row("split/a", 50), 50, one).await;
    with_a_row(&serving, row("split/b", 50), 100, one).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    let found = partitions(&answer)[0];
    assert_eq!((bases(found), found.high_watermark), (vec![0, 50], 100));

    // Through another broker 50 records more are committed, a row for the offsets 50 to 149
    // takes the place of the second, and the log start moves to 120.
    let longer = [batch.clone(), batch];
    with_a_row(&serving, row("split/c", 100), 150, &longer).await;
    serving.fake.put(b"d/1/0/l", &encode_counter(150));
    let second = format!("d/1/0/l/{:020}", 100);
    serving.fake.delete(second.as_bytes());
    serving.fake.put(b"d/1/0/s", &encode_counter(120));
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, offset, ROOM)], ROOMY).await;
    let found = partitions(&answer)[0];
    let names = (found.log_start_offset, found.high_watermark);
    (found.error_code, bases(found), names)
}

#[tokio::test(start_paused = true)]
async fn a_fetch_below_a_start_that_moved_before_the_bounds_are_read_again_is_out_of_range() {
    let out_of_range = code(ErrorCode::OffsetOutOfRange);
    let answered = fetched_after_the_start_moved(50).await;
    assert_eq!(answered, (out_of_range, vec![], (Some(-1), -1)));
}

#[tokio::test(start_paused = true)]
async fn a_fetch_that_read_a_batch_ends_at_a_start_that_moved_before_the_bounds_are_read_again() {
    // The batch read under the bounds held is sent, with the start and the end it was read under.
    let answered = fetched_after_the_start_moved(0).await;
    assert_eq!(answered, (0, vec![0], (Some(0), 100)));
}

/// What a fetch of partition 0 of `t` with room for one batch answers from each offset below
/// `end`: its code, and the base offset and the bytes of each batch.
async fn batch_of_each(conn: &mut Conn, id: [u8; 16], end: i64) -> Vec<(i16, Vec<(i64, Bytes)>)> {
    let mut found = Vec::new();
    for offset in 0..end {
        let answer = fetch(conn, 17, ("t", id), &[(0, offset, 1)], ROOMY).await;
        let partition = partitions(&answer)[0];
        let read = batches(partition).iter();
        let read = read.map(|batch| (batch.base_offset, as_sent(batch)));
        found.push((partition.error_code, read.collect()));
    }
    found
}

/// Produces a batch of each of `counts` records to partition 0 of `t`. Returns what
/// [`batch_of_each`] answers for them when each offset is read as it was sent.
async fn produced(conn: &mut Conn, counts: &[i32]) -> Vec<(i16, Vec<(i64, Bytes)>)> {
    let mut expected = Vec::new();
    for &count in counts {
        let (base, batch) = produce(conn, "t", 0, count).await;
        expected.extend((0..count).map(|_| (0, vec![(base, batch.clone())])));
    }
    expected
}

/// The first offset that `found` answers otherwise than `expected`.
#[track_caller]
fn first_other<T: PartialEq>(found: &[T], expected: &[T]) -> Option<usize> {
    assert_eq!(found.len(), expected.len());
    found
        .iter()
        .zip(expected)
        .position(|(one, other)| one != other)
}

#[tokio::test(start_paused = true)]
async fn a_fetch_of_any_offset_answers_the_same_batch_after_each_submit_of_a_swap() {
    // In a slow lane the closeout swaps the entries, and in a fast lane the seal does.
    for knobs in [each_file(), all_fast()] {
        let (serving, mut conn, id) = with_topic().await;
        let expected = produced(&mut conn, &[3; 120]).await;
        let (setup, compactor, mut planner) = compaction_of(&serving, knobs);
        settle(&setup, &compactor, &mut planner).await;
        trim(&setup);
        sleep(WINDOW).await;
        compactor.plan(&mut planner).await.unwrap();
        let job = setup.jobs().await.remove(0);
        let (_other, mut reader) = through(&serving, 1).await;

        // Each Submit is applied a second after it is sent, and every offset is fetched when the
        // rows have changed.
        serving.fake.slow_commits(Duration::from_secs(1));
        let mut seen: Vec<usize> = Vec::new();
        let looking = async {
            loop {
                let rows = entries(&setup, of_t(0)).len();
                if seen.last() != Some(&rows) {
                    let found = batch_of_each(&mut reader, id, 360).await;
                    let other = first_other(&found, &expected);
                    assert_eq!(other, None, "answered otherwise with {rows} rows");
                    seen.push(rows);
                }
                sleep(Duration::from_millis(400)).await;
            }
        };
        tokio::select! {
            ended = compactor.work() => ended.unwrap(),
            () = looking => unreachable!("it looks for ever"),
        }
        serving.fake.slow_commits(Duration::ZERO);
        // Before the swap; after its first Submit, which leaves the 22 oldest entries beside
        // the new row; and after its second.
        assert_eq!(seen, [120, 23, 1], "{:?}", job.work);
    }
}

#[tokio::test(start_paused = true)]
async fn a_fetch_reads_two_runs_of_one_block_and_the_file_left_in_place_between_them() {
    let (serving, mut conn, id) = with_topic().await;
    let mut expected = produced(&mut conn, &[10, 5, 10]).await;
    // The second file is gone while it is split: its 5 offsets stay where they lie.
    let name = files_put(&serving).remove(1);
    let stored = serving.bucket.object(&name).await.unwrap();
    let (setup, compactor, mut planner) = compaction_of(&serving, Knobs::default());
    let below_cluster = name.split_once('/').unwrap().1;
    setup.files.delete_object(below_cluster).await.unwrap();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    expected.extend(produced(&mut conn, &[10]).await);
    plan_when_due(&compactor, &mut planner).await;
    settle(&setup, &compactor, &mut planner).await;
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    trim(&setup);
    put_object(&serving.bucket, &name, stored).await;
    let rows = entries(&setup, of_t(0));
    let [(10, first), (15, between), (35, second)] = &rows[..] else {
        panic!("expected two window records about an entry, got {rows:?}");
    };
    let window = i32::from(RowLevel::Window);
    assert_eq!((first.level, first.base), (window, Some(0)));
    assert_eq!((second.level, second.base), (window, Some(15)));
    let block = |row: &EntryValue| (row.object.clone(), row.start, row.len);
    assert_eq!(block(first), block(second), "one block for both runs");
    assert_eq!(between.object, below_cluster);
    assert!(between.left_in_lane.is_some(), "{between:?}");

    let (_other, mut reader) = through(&serving, 1).await;
    let found = batch_of_each(&mut reader, id, 35).await;
    assert_eq!(first_other(&found, &expected), None);
    // And in one answer: a run, the file left in place, and the other run.
    let answer = fetch(&mut reader, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0, 10, 15, 25])]);
}

#[tokio::test(start_paused = true)]
async fn the_first_stored_offset_of_a_joined_range_and_of_each_range_of_a_window_record_passes() {
    // What the rows are, by the lane: how many, and the kind of object of the first.
    let (range, joined, sealed) = ((4, "ln"), (1, "ln"), (1, "ix"));
    let lanes = [
        ("slow", each_file(), vec![range, joined, sealed]),
        ("fast", all_fast(), vec![range, sealed]),
    ];
    for (lane, knobs, shapes) in lanes {
        let (serving, mut conn, id) = with_topic().await;
        let expected = produced(&mut conn, &[2, 3, 4, 2]).await;
        let (setup, compactor, mut planner) = compaction_of(&serving, knobs);
        settle(&setup, &compactor, &mut planner).await;
        trim(&setup);
        sleep(WINDOW).await;
        // After the split, and then after each job on the closed window: every offset is
        // fetched, those at the start of a range and those inside one.
        let mut seen = Vec::new();
        for node in 1.. {
            let rows = entries(&setup, of_t(0));
            seen.push((rows.len(), rows[0].1.object[..2].to_owned()));
            let (_other, mut reader) = through(&serving, node).await;
            let found = batch_of_each(&mut reader, id, 11).await;
            assert_eq!(first_other(&found, &expected), None, "{lane}: {seen:?}");
            compactor.plan(&mut planner).await.unwrap();
            if setup.jobs().await.is_empty() {
                break;
            }
            compactor.work().await.unwrap();
        }
        let seen: Vec<(usize, &str)> = seen.iter().map(|(rows, kind)| (*rows, &kind[..])).collect();
        assert_eq!(seen, shapes, "{lane}");
    }
}

/// The bytes of a control batch of one record, with `base` stored as its base offset.
fn marker_at(base: i64) -> Bytes {
    let control = BatchAttribute::default().control(true);
    let record = Record::builder()
        .offset_delta(0)
        .value(Some(Bytes::from_static(b"marker")));
    let batch = inflated::Batch::builder()
        .attributes(control.into())
        .last_offset_delta(0)
        .record(record);
    let mut batch = deflated::Batch::try_from(batch.build().unwrap()).unwrap();
    batch.base_offset = base;
    Bytes::from(batch)
}

#[tokio::test(start_paused = true)]
async fn a_range_whose_first_batch_is_a_control_batch_is_fetched_from_its_start_and_inside() {
    let (serving, mut conn, id) = with_rows_by_hand().await;
    let range = EntryValue {
        object: "ln/bf0/0/9/0".to_owned(),
        records: 30,
        base: Some(0),
        ..EntryValue::default()
    };
    // The batches of a lane file carry their offsets: a marker at 0, and records from 1 and 11.
    let stored = [marker_at(0), stored_at(1, 10), stored_at(11, 19)];
    with_a_row(&serving, range, 30, &stored).await;
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 0, ROOM)], ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![0, 1, 11])]);
    assert!(batches(partitions(&answer)[0])[0].is_control());
    let answer = fetch(&mut conn, 17, ("t", id), &[(0, 15, ROOM)], ROOMY).await;
    assert_eq!(sent(&answer), [(0, vec![11])], "from inside the range");
}
