//! `DeleteRecords` through a connection: where a log starts afterwards, the codes of what cannot be
//! deleted, two brokers that delete at once, a start that cannot be moved, and what fetches and
//! produces see of the new start.
//! The answers are those of Kafka 3.9.1.
use crate::common::{Conn, Serving, Step};
use crate::fetch::{Asked, Limits, fetch_request};
use crate::list_offsets::{EARLIEST, one};
use crate::produce::request;
use crate::topics::{self, create, create_ok, creates, deletes_by_name, topic, with_configs};
use mds_kafka_protocol::delete_records_request::{DeleteRecordsPartition, DeleteRecordsTopic};
use mds_kafka_protocol::{DeleteRecordsRequest, ErrorCode};
use pulicat_proto::v1::{Op, op};
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// Deletes the records before each `(partition, offset)` of each topic at `version`: each
/// partition's `(topic, index, code, low watermark)`.
pub async fn delete_all(
    conn: &mut Conn,
    version: i16,
    topics: &[(&str, &[(i32, i64)])],
) -> Vec<(String, i32, i16, i64)> {
    let topics = topics.iter().map(|&(name, partitions)| {
        let partitions = partitions.iter().map(|&(index, offset)| {
            DeleteRecordsPartition::default()
                .partition_index(index)
                .offset(offset)
        });
        DeleteRecordsTopic::default()
            .name(name.to_owned())
            .partitions(Some(partitions.collect()))
    });
    let request = DeleteRecordsRequest::default()
        .topics(Some(topics.collect()))
        .timeout_ms(30_000);
    let answer = conn.call("app", version, request).await;
    assert_eq!(answer.throttle_time_ms, 0);
    let mut rows = Vec::new();
    for topic in answer.topics.unwrap() {
        for partition in topic.partitions.unwrap() {
            rows.push((
                topic.name.clone(),
                partition.partition_index,
                partition.error_code,
                partition.low_watermark,
            ));
        }
    }
    rows
}

/// Deletes the records of partition 0 of `t` before `offset`: the code and the low watermark.
pub async fn delete(conn: &mut Conn, version: i16, offset: i64) -> (i16, i64) {
    let rows = delete_all(conn, version, &[("t", &[(0, offset)])]).await;
    let [(_, 0, code, low)] = &rows[..] else {
        panic!("one answer for partition 0, got {rows:?}");
    };
    (*code, *low)
}

/// Produces `count` records to partition 0 of `t`: its base offset and the log start answered.
async fn produce(conn: &mut Conn, count: i32) -> (i64, Option<i64>) {
    let answer = conn.call("app", 11, request(1, "t", &[0], count)).await;
    let stored = answer.responses.unwrap()[0].partition_responses.clone();
    let stored = &stored.unwrap()[0];
    assert_eq!(stored.error_code, 0, "{stored:?}");
    (stored.base_offset, stored.log_start_offset)
}

/// The code of a fetch of partition 0 of `t` from `offset`.
async fn fetched(conn: &mut Conn, id: [u8; 16], offset: i64) -> i16 {
    let asked = Asked {
        name: "t",
        id,
        partitions: &[(0, offset, 1 << 20)],
    };
    let limits = Limits {
        max_wait_ms: 0,
        min_bytes: 1,
        max_bytes: 1 << 20,
    };
    let answer = conn
        .call("app", 17, fetch_request(&[asked], limits, 0))
        .await;
    answer.responses.unwrap()[0].partitions.as_ref().unwrap()[0].error_code
}

/// A topic `t` of one partition with 3 records in a batch each, on a new broker, with the
/// connection to it.
async fn with_records() -> (Serving, Conn, [u8; 16]) {
    let serving = Serving::start().await;
    let mut conn = serving.connect().await;
    let id = create_ok(&mut conn, &["t"], 1).await[0];
    for _ in 0..3 {
        produce(&mut conn, 1).await;
    }
    (serving, conn, id)
}

fn code(code: ErrorCode) -> i16 {
    code.into()
}

#[tokio::test(start_paused = true)]
async fn the_start_moves_to_the_offset_asked_and_never_back() {
    let (serving, mut conn, _) = with_records().await;
    for (step, version, offset, low) in [
        ("up to 1", 2, 1, 1),
        ("the same again", 1, 1, 1),
        ("up to 2", 0, 2, 2),
        ("before the start", 2, 0, 2),
        ("up to the end with -1", 1, -1, 3),
        ("the end by its offset", 2, 3, 3),
    ] {
        assert_eq!(delete(&mut conn, version, offset).await, (0, low), "{step}");
        let listed = one(&mut conn, 9, (0, EARLIEST)).await;
        assert_eq!(listed, (0, low, -1), "{step}: the earliest offset");
    }
    let of_start = |op: &&Op| matches!(&op.op, Some(op::Op::Put(put)) if put.key == *b"d/1/0/s");
    let submits = serving.fake.submits();
    let puts = submits.iter().flatten().filter(of_start).count();
    assert_eq!(puts, 3, "a start that does not move is not written");
}

#[tokio::test(start_paused = true)]
async fn what_cannot_be_deleted_has_its_code_and_changes_no_other_answer() {
    let (_serving, mut conn, _) = with_records().await;
    let compacted = with_configs(topic("c", 1, 1), &[("cleanup.policy", Some("compact"))]);
    let both = [("cleanup.policy", Some("compact,delete"))];
    let both = with_configs(topic("cd", 1, 1), &both);
    let created = create(&mut conn, 7, creates(vec![compacted, both], 30_000, false)).await;
    assert!(created.iter().all(|t| t.error_code == 0), "{created:?}");
    let unknown = code(ErrorCode::UnknownTopicOrPartition);
    let out_of_range = code(ErrorCode::OffsetOutOfRange);
    let row = |name: &str, index, code, low| (name.to_owned(), index, code, low);
    for version in [0, 2] {
        let asked: &[(&str, &[(i32, i64)])] = &[
            ("t", &[(0, 4), (1, 0), (-1, 0)]),
            ("no such", &[(0, 0)]),
            ("nosuch", &[(0, 0)]),
            // Its policy refuses it before its offset is looked at.
            ("c", &[(0, 9), (1, 0)]),
            ("cd", &[(0, -1)]),
        ];
        let mut rows = delete_all(&mut conn, version, asked).await;
        rows.sort_unstable();
        let expected = [
            row("c", 0, code(ErrorCode::PolicyViolation), -1),
            row("c", 1, unknown, -1),
            row("cd", 0, 0, 0),
            row("no such", 0, unknown, -1),
            row("nosuch", 0, unknown, -1),
            row("t", -1, unknown, -1),
            row("t", 0, out_of_range, -1),
            row("t", 1, unknown, -1),
        ];
        assert_eq!(rows, expected, "version {version}");
    }
    assert_eq!(delete(&mut conn, 2, -2).await, (out_of_range, -1), "-2");
    let listed = one(&mut conn, 9, (0, EARLIEST)).await;
    assert_eq!(listed, (0, 0, -1), "nothing was deleted");
}

#[tokio::test(start_paused = true)]
async fn a_partition_asked_twice_is_answered_once_for_the_last_offset_asked() {
    let (_serving, mut conn, _) = with_records().await;
    let asked: &[(&str, &[(i32, i64)])] = &[("t", &[(0, 3), (0, 1)]), ("t", &[(0, 2)])];
    let rows = delete_all(&mut conn, 2, asked).await;
    assert_eq!(rows, [("t".to_owned(), 0, 0, 2)]);
}

#[tokio::test(start_paused = true)]
async fn two_brokers_that_delete_at_once_end_at_the_larger_offset() {
    let first = Serving::start().await;
    let mut conn = first.connect().await;
    create_ok(&mut conn, &["t"], 2).await;
    let answer = conn.call("app", 11, request(1, "t", &[0, 1], 3)).await;
    assert!(answer.responses.is_some());
    let second = first.beside(1).await;
    let mut other = second.connect().await;
    let nothing = delete_all(&mut other, 2, &[("t", &[(0, 0)])]).await;
    assert_eq!((nothing[0].2, nothing[0].3), (0, 0), "it serves");
    // Both read the starts before either has moved one.
    first.fake.slow_commits(Duration::from_millis(100));
    let (one, two) = tokio::join!(
        delete_all(&mut conn, 2, &[("t", &[(0, 1), (1, 2)])]),
        delete_all(&mut other, 2, &[("t", &[(0, 2), (1, 1)])]),
    );
    for (step, rows, asked) in [("first", one, [1, 2]), ("second", two, [2, 1])] {
        assert_eq!(rows.len(), 2, "{step}");
        for ((_, index, code, low), asked) in rows.into_iter().zip(asked) {
            assert_eq!(code, 0, "{step}, partition {index}");
            assert!(low >= asked, "{step}, partition {index}: {low} for {asked}");
        }
    }
    first.fake.slow_commits(Duration::ZERO);
    let settled = delete_all(&mut conn, 2, &[("t", &[(0, 0), (1, 0)])]).await;
    let starts: Vec<i64> = settled.iter().map(|row| row.3).collect();
    assert_eq!(starts, [2, 2]);
}

#[tokio::test(start_paused = true)]
async fn a_move_whose_answer_was_lost_is_answered_with_the_start_it_made() {
    let (serving, mut conn, _) = with_records().await;
    // Only submits lose their answers: the reads before them pass.
    serving.fake.script((0..4).map(|_| Step::Forget));
    assert_eq!(delete(&mut conn, 2, 2).await, (0, 2));
}

#[tokio::test(start_paused = true)]
async fn while_pulicat_cannot_be_reached_the_code_is_one_that_clients_retry() {
    let (serving, mut conn, _) = with_records().await;
    serving.fake.cut_off(true);
    let expected = (code(ErrorCode::KafkaStorageError), -1);
    assert_eq!(delete(&mut conn, 2, 2).await, expected);
    serving.fake.cut_off(false);
    assert_eq!(delete(&mut conn, 2, 2).await, (0, 2));
}

/// Deletes the records of partition 0 of `t` before offset 2, which must be answered in a minute.
async fn answered(conn: &mut Conn) -> (i16, i64) {
    let answer = timeout(Duration::from_mins(1), delete(conn, 2, 2)).await;
    answer.expect("an answer to DeleteRecords within a minute")
}

#[tokio::test(start_paused = true)]
async fn a_move_that_never_lands_is_answered_with_a_code_that_clients_retry() {
    let (serving, mut conn, _) = with_records().await;
    serving.fake.lose_writes_of(Some(b"d/1/0/s"));
    let expected = (code(ErrorCode::KafkaStorageError), -1);
    assert_eq!(answered(&mut conn).await, expected);
    serving.fake.lose_writes_of(None);
    assert_eq!(answered(&mut conn).await, (0, 2), "the client's retry");
}

#[tokio::test(start_paused = true)]
async fn a_topic_deleted_after_it_was_found_is_answered_and_gets_no_start() {
    let (first, mut conn, _) = with_records().await;
    let second = first.beside(1).await;
    let mut other = second.connect().await;
    assert_eq!(delete(&mut other, 2, 0).await, (0, 0), "it serves");
    // The delete of the topic is applied after the handler found it and before the start moves.
    first.fake.slow_commits(Duration::from_millis(100));
    let (gone, answer) = tokio::join!(
        topics::delete(&mut other, 5, deletes_by_name(&["t"], 30_000)),
        async {
            sleep(Duration::from_millis(50)).await;
            answered(&mut conn).await
        }
    );
    assert_eq!(gone[0].2, 0, "the topic is deleted");
    assert_eq!(answer, (code(ErrorCode::KafkaStorageError), -1));
    let unknown = (code(ErrorCode::UnknownTopicOrPartition), -1);
    assert_eq!(answered(&mut conn).await, unknown, "the client's retry");
    assert_eq!(first.fake.value(b"d/1/0/s"), None, "a start came back");
}

#[tokio::test(start_paused = true)]
async fn a_fetch_below_the_new_start_is_refused_at_once_here_and_in_about_a_second_elsewhere() {
    let (first, mut conn, id) = with_records().await;
    let second = first.beside(1).await;
    let mut other = second.connect().await;
    // Both brokers hold where the log starts.
    assert_eq!(fetched(&mut conn, id, 0).await, 0);
    assert_eq!(fetched(&mut other, id, 0).await, 0);
    assert_eq!(delete(&mut conn, 2, 2).await, (0, 2));
    let refused = code(ErrorCode::OffsetOutOfRange);
    assert_eq!(fetched(&mut conn, id, 1).await, refused, "at once");
    assert_eq!(fetched(&mut conn, id, 2).await, 0, "at the start");
    sleep(Duration::from_millis(1100)).await;
    assert_eq!(fetched(&mut other, id, 1).await, refused, "elsewhere");
    assert_eq!(fetched(&mut other, id, 2).await, 0, "at the start");
}

#[tokio::test(start_paused = true)]
async fn a_produce_answers_the_start_its_broker_holds_and_0_when_it_holds_none() {
    let (first, mut conn, _) = with_records().await;
    assert_eq!(produce(&mut conn, 1).await, (3, Some(0)), "none held");
    delete(&mut conn, 2, 2).await;
    assert_eq!(produce(&mut conn, 1).await, (4, Some(2)));
    let second = first.beside(1).await;
    let mut other = second.connect().await;
    assert_eq!(produce(&mut other, 1).await, (5, Some(0)), "none held");
}
