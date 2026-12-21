//! Fetch through a connection: what a consumer reads of what Produce stored, the limits on its
//! size, how long it waits, the codes of offsets and partitions that cannot be read, entries, and
//! a second broker on the same stores.
use crate::common::{Bucket, Conn, Serving};
use crate::produce::{records_of, request};
use crate::topics::create_ok;
use bytes::Bytes;
use mds_kafka_broker_storage::values::{EntryValue, encode_counter};
use mds_kafka_protocol::fetch_request::{FetchPartition, FetchTopic};
use mds_kafka_protocol::fetch_response::PartitionData;
use mds_kafka_protocol::record::deflated;
use mds_kafka_protocol::{ErrorCode, FetchRequest, FetchResponse};
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode, PutPayload};
use prost::Message as _;
use std::time::Duration;
use tokio::time::{Instant, sleep};

/// What a fetch asks of one topic: its name and id, and each partition's `(index, offset,
/// partition_max_bytes)`.
struct Asked<'a> {
    name: &'a str,
    id: [u8; 16],
    partitions: &'a [(i32, i64, i32)],
}

/// How long a fetch waits, and how many bytes it wants and may take.
#[derive(Clone, Copy)]
struct Limits {
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
}

const ROOMY: Limits = Limits {
    max_wait_ms: 0,
    min_bytes: 1,
    max_bytes: 1 << 20,
};

const ROOM: i32 = 1 << 20;

fn fetch_request(topics: &[Asked<'_>], limits: Limits, isolation: i8) -> FetchRequest {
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
async fn fetch(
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
fn partitions(answer: &FetchResponse) -> Vec<&PartitionData> {
    let topics = answer.responses.iter().flatten();
    topics.flat_map(|t| t.partitions.iter().flatten()).collect()
}

/// The partition indexes and codes of an answer.
fn codes(answer: &FetchResponse) -> Vec<(i32, i16)> {
    let found = partitions(answer);
    found
        .iter()
        .map(|p| (p.partition_index, p.error_code))
        .collect()
}

fn batches(partition: &PartitionData) -> &[deflated::Batch] {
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
async fn produce(conn: &mut Conn, topic: &str, partition: i32, count: i32) -> (i64, Bytes) {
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
async fn with_topic() -> (Serving, Conn, [u8; 16]) {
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
async fn timed<T>(wait: impl Future<Output = T>) -> (T, Duration) {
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

#[tokio::test(start_paused = true)]
async fn an_offset_past_the_end_is_checked_against_a_new_read_of_the_bounds() {
    let (serving, mut conn, id) = with_topic().await;
    produce(&mut conn, "t", 0, 3).await;
    let reads = |serving: &Serving| {
        let reads = serving.fake.transact_reads();
        reads.iter().filter(|keys| keys[0] == b"i").count()
    };
    let before = reads(&serving);
    fetch(&mut conn, 17, ("t", id), &[(0, 1, ROOM)], ROOMY).await;
    let inside = reads(&serving) - before;
    fetch(&mut conn, 17, ("t", id), &[(0, 50, ROOM)], ROOMY).await;
    let past = reads(&serving) - before - inside;
    assert_eq!((inside, past), (1, 2), "reads of the bounds");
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
    let asked = [(0, 0, ROOM), (1, 0, ROOM)];
    let (answer, took) = timed(fetch(&mut conn, 17, ("t", id), &asked, ROOMY)).await;
    let storage = code(ErrorCode::KafkaStorageError);
    assert_eq!(codes(&answer), [(0, storage), (1, 0)]);
    let found = partitions(&answer);
    assert_eq!(bases(found[1]), [0]);
    assert!(batches(found[0]).is_empty());
    assert!(took < Duration::from_secs(5), "answered after {took:?}");
}

/// The name of an object of this cluster, from the name of the first file put.
fn object_name(bucket: &Bucket, object: &str) -> String {
    let files = bucket.attempts();
    let cluster = files[0].split('/').next().unwrap();
    format!("{cluster}/{object}")
}

async fn put_object(bucket: &Bucket, name: &str, bytes: Bytes) {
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
    let answer = fetch(&mut other, 11, ("t", id), &[(0, 2, ROOM)], ROOMY).await;
    assert_eq!(codes(&answer), [(0, 0)]);
    assert_eq!(bases(partitions(&answer)[0]), [2]);
    let at_end = fetch(&mut other, 17, ("t", id), &[(0, 5, ROOM)], ROOMY).await;
    assert_eq!(codes(&at_end), [(0, 0)], "the new end is not out of range");
    assert_eq!(partitions(&at_end)[0].high_watermark, 5);
}
