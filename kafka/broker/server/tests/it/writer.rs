//! The writer on the fake pulicat and an in-memory bucket: when files close, how they are put and
//! committed, and how each end of a commit is answered.
use crate::common::{Bucket, Fake, Step, counting};
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{NodeId, ProducerId, RunId, TopicName, TopicNum, TopicPartition};
use mds_kafka_broker_server::topics::ProduceTopics;
use mds_kafka_broker_server::writer::{Stored, Tools, Writer};
use mds_kafka_broker_storage::catalog::{Catalog, NewTopic};
use mds_kafka_broker_storage::commits::Commits;
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::registry::{Registration, Registry};
use mds_kafka_broker_storage::values::{FileRecordValue, FileValue, RunValue, encode_counter};
use mds_kafka_protocol::ErrorCode;
use prost::Message as _;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::sleep;

const RETRY_FOR: Duration = Duration::from_secs(1);

const MIB: usize = 1024 * 1024;

/// A writer of a registered run, on topics `a` (2 partitions) and `b` (1).
struct Setup {
    fake: Fake,
    bucket: Bucket,
    catalog: Catalog,
    writer: Writer,
    writing: JoinHandle<()>,
    run: RunId,
    a: TopicNum,
    b: TopicNum,
}

async fn setup() -> Setup {
    let (fake, bucket) = (Fake::default(), Bucket::default());
    let kv = fake.kv(RETRY_FOR, counting());
    let registry = Registry::new(kv.clone());
    let registration = Registration {
        node_id: NodeId(0),
        host: "h".to_owned(),
        port: 9092,
        zone: None,
        replaces: None,
    };
    let run = registry.register(&registration).await.unwrap().broker.run;
    let catalog = Catalog::new(kv.clone());
    let mut nums = Vec::new();
    for (name, partitions) in [("a", 2), ("b", 1)] {
        let new = NewTopic {
            name: TopicName::parse(name).unwrap(),
            partitions,
            replication_factor: 1,
            configs: ConfigOverrides::default(),
        };
        nums.push(catalog.create(new, false).await.unwrap().num);
    }
    let (writer, writing) = Writer::new(Tools {
        run,
        files: Files::new(bucket.store(), "c1"),
        commits: Commits::new(kv),
        registry,
        topics: Arc::new(ProduceTopics::new(catalog.clone())),
    });
    Setup {
        fake,
        bucket,
        catalog,
        writer,
        writing: tokio::spawn(writing),
        run,
        a: nums[0],
        b: nums[1],
    }
}

fn at(topic: TopicNum, partition: u32) -> TopicPartition {
    TopicPartition { topic, partition }
}

fn batch(len: usize, records: u32) -> CheckedBatch {
    CheckedBatch {
        bytes: Bytes::from(vec![b'x'; len]),
        records,
        max_timestamp_ms: 7,
        sequenced: None,
        log_append_ms: None,
    }
}

fn idempotent(len: usize, records: u32) -> CheckedBatch {
    CheckedBatch {
        sequenced: Some(Sequenced {
            producer: ProducerId(5),
            epoch: 0,
            first_seq: 0,
            last_seq: i32::try_from(records).unwrap() - 1,
        }),
        ..batch(len, records)
    }
}

/// The answer to a batch, once it comes.
async fn answered(answer: oneshot::Receiver<Stored>) -> Stored {
    answer.await.unwrap_or(Err(ErrorCode::NotLeaderOrFollower))
}

/// Whether the batch was answered by now.
fn is_answered(answer: &mut oneshot::Receiver<Stored>) -> bool {
    !matches!(answer.try_recv(), Err(oneshot::error::TryRecvError::Empty))
}

impl Setup {
    fn name(&self, seq: u64) -> String {
        format!("c1/wal/{}/{seq}", self.run.0)
    }

    /// The file and the slices of the record committed at `seq`.
    fn record(&self, seq: u64) -> (u64, Vec<(TopicPartition, u64, u32)>) {
        let key = format!("i/{seq:020}");
        let value = self
            .fake
            .value(key.as_bytes())
            .unwrap_or_else(|| panic!("no {key}"));
        let (file, slices) = FileRecordValue::decode(value.as_slice())
            .unwrap()
            .into_slices();
        let slices = slices.iter().map(|s| (s.at, s.len, s.records)).collect();
        (file.seq, slices)
    }

    fn high_watermark(&self, at: TopicPartition) -> Option<Vec<u8>> {
        let key = format!("d/{}/{}/l", at.topic.0, at.partition);
        self.fake.value(key.as_bytes())
    }

    /// How many commits were sent: Submits whose last op is an Append.
    fn commits_sent(&self) -> usize {
        use pulicat_proto::v1::op;
        let is_commit = |ops: &Vec<pulicat_proto::v1::Op>| {
            matches!(
                ops.last().and_then(|o| o.op.as_ref()),
                Some(op::Op::Append(_))
            )
        };
        self.fake
            .submits()
            .iter()
            .filter(|ops| is_commit(ops))
            .count()
    }
}

#[tokio::test(start_paused = true)]
async fn a_file_is_put_250_ms_after_its_first_batch_with_every_batch_that_came_meanwhile() {
    let s = setup().await;
    let first = s.writer.append(at(s.a, 0), batch(10, 3));
    sleep(Duration::from_millis(100)).await;
    let second = s.writer.append(at(s.a, 1), batch(20, 2));
    let third = s.writer.append(at(s.a, 0), batch(5, 1));
    sleep(Duration::from_millis(140)).await;
    assert!(s.bucket.attempts().is_empty(), "put before 250 ms");
    sleep(Duration::from_millis(20)).await;
    assert_eq!(s.bucket.attempts(), [s.name(1)]);
    assert_eq!(answered(first).await, Ok(0));
    assert_eq!(answered(second).await, Ok(0));
    assert_eq!(answered(third).await, Ok(3));
    let slices = vec![(at(s.a, 0), 15, 4), (at(s.a, 1), 20, 2)];
    assert_eq!(s.record(1), (1, slices));
    assert_eq!(s.high_watermark(at(s.a, 0)), Some(encode_counter(4)));
    let later = s.writer.append(at(s.a, 0), batch(5, 1));
    assert_eq!(answered(later).await, Ok(4));
    assert_eq!(s.bucket.attempts(), [s.name(1), s.name(2)]);
}

#[tokio::test(start_paused = true)]
async fn no_batch_no_file() {
    let s = setup().await;
    sleep(Duration::from_secs(5)).await;
    assert!(s.bucket.attempts().is_empty());
    assert_eq!(s.commits_sent(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_file_closes_before_the_batch_that_would_take_it_past_8_mib() {
    let s = setup().await;
    let answers: Vec<_> = (0..3)
        .map(|_| s.writer.append(at(s.a, 0), batch(3 * MIB, 1)))
        .collect();
    sleep(Duration::from_millis(10)).await;
    assert_eq!(s.bucket.attempts(), [s.name(1)], "the first two, at once");
    let mut offsets = Vec::new();
    for answer in answers {
        offsets.push(answered(answer).await);
    }
    assert_eq!(offsets, [Ok(0), Ok(1), Ok(2)]);
    assert_eq!(s.record(1).1, [(at(s.a, 0), 6 * MIB as u64, 2)]);
    assert_eq!(s.record(2).1, [(at(s.a, 0), 3 * MIB as u64, 1)]);
    let large = s.writer.append(at(s.a, 0), batch(9 * MIB, 1));
    let small = s.writer.append(at(s.a, 1), batch(10, 1));
    sleep(Duration::from_millis(10)).await;
    assert_eq!(
        s.bucket.attempts().len(),
        3,
        "a batch over 8 MiB is put at once, alone"
    );
    assert_eq!(answered(large).await, Ok(3));
    assert_eq!(answered(small).await, Ok(0));
    assert_eq!(s.record(3).1, [(at(s.a, 0), 9 * MIB as u64, 1)]);
}

#[tokio::test(start_paused = true)]
async fn a_file_closes_before_the_batch_of_a_97th_topic() {
    let s = setup().await;
    let answers: Vec<_> = (0..97)
        .map(|n| s.writer.append(at(TopicNum(1000 + n), 0), batch(10, 1)))
        .collect();
    sleep(Duration::from_millis(10)).await;
    assert_eq!(s.bucket.attempts(), [s.name(1)], "96 topics, at once");
    for answer in answers {
        let answer = answered(answer).await;
        assert_eq!(
            answer,
            Err(ErrorCode::UnknownTopicOrPartition),
            "no such topics"
        );
    }
    assert_eq!(s.bucket.attempts().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn files_are_put_side_by_side_and_committed_in_the_order_they_were_filled() {
    let s = setup().await;
    s.bucket
        .slow_puts([Duration::from_secs(1), Duration::from_millis(10)]);
    let first = s.writer.append(at(s.a, 0), batch(10, 2));
    sleep(Duration::from_millis(300)).await;
    let mut second = s.writer.append(at(s.a, 0), batch(10, 1));
    sleep(Duration::from_millis(400)).await;
    assert_eq!(s.bucket.attempts().len(), 2, "both puts started");
    assert!(
        !is_answered(&mut second),
        "the second file waits for the first"
    );
    assert_eq!(s.commits_sent(), 0);
    assert_eq!(answered(first).await, Ok(0));
    assert_eq!(answered(second).await, Ok(2));
    assert_eq!((s.record(1).0, s.record(2).0), (1, 2));
}

#[tokio::test(start_paused = true)]
async fn s3_down_for_a_while_delays_the_answer_and_for_good_answers_kafka_storage_error() {
    let s = setup().await;
    s.bucket.down(true);
    let mut delayed = s.writer.append(at(s.a, 0), batch(10, 1));
    sleep(Duration::from_secs(2)).await;
    assert!(!is_answered(&mut delayed));
    s.bucket.down(false);
    assert_eq!(answered(delayed).await, Ok(0));

    s.bucket.down(true);
    let lost = s.writer.append(at(s.a, 0), batch(10, 1));
    let next = s.writer.append(at(s.a, 1), batch(10, 1));
    assert_eq!(answered(lost).await, Err(ErrorCode::KafkaStorageError));
    assert_eq!(answered(next).await, Err(ErrorCode::KafkaStorageError));
    assert_eq!(s.high_watermark(at(s.a, 0)), Some(encode_counter(1)));
    assert_eq!(s.high_watermark(at(s.a, 1)), None, "nothing was stored");
    s.bucket.down(false);
    let after = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(after).await, Ok(1), "the writer goes on");
}

#[tokio::test(start_paused = true)]
async fn a_fenced_run_answers_not_leader_or_follower_and_its_writer_ends() {
    let s = setup().await;
    let stored = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(stored).await, Ok(0));
    s.fake.put(format!("f/{}", s.run.0).as_bytes(), b"x");
    let fenced = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(fenced).await, Err(ErrorCode::NotLeaderOrFollower));
    sleep(Duration::from_millis(10)).await;
    assert!(s.writing.is_finished(), "the writer ended");
    let late = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(late).await, Err(ErrorCode::NotLeaderOrFollower));
}

#[tokio::test(start_paused = true)]
async fn a_run_fenced_before_its_first_file_ends_at_the_reservation() {
    let s = setup().await;
    s.fake.put(format!("f/{}", s.run.0).as_bytes(), b"x");
    let fenced = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(fenced).await, Err(ErrorCode::NotLeaderOrFollower));
    sleep(Duration::from_millis(10)).await;
    assert!(s.writing.is_finished(), "the writer ended");
    assert!(s.bucket.attempts().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_deleted_topic_is_answered_unknown_and_the_rest_of_its_file_committed_again() {
    let s = setup().await;
    s.catalog.delete(s.b).await.unwrap();
    let live = s.writer.append(at(s.a, 0), batch(10, 2));
    let gone = s.writer.append(at(s.b, 0), idempotent(20, 1));
    assert_eq!(
        answered(gone).await,
        Err(ErrorCode::UnknownTopicOrPartition)
    );
    assert_eq!(answered(live).await, Ok(0));
    assert_eq!(s.record(1).1, [(at(s.a, 0), 10, 2)]);
    assert_eq!(s.commits_sent(), 2, "the second without the deleted topic");
    let key = format!("w/{}/1", s.run.0);
    let file = FileValue::decode(s.fake.value(key.as_bytes()).unwrap().as_slice()).unwrap();
    assert_eq!(
        file.refused,
        [0],
        "the deleted topic's batch with a producer"
    );
    assert_eq!(s.high_watermark(at(s.b, 0)), None);
}

#[tokio::test(start_paused = true)]
async fn a_file_of_deleted_topics_only_is_not_committed() {
    let s = setup().await;
    s.catalog.delete(s.b).await.unwrap();
    let gone = s.writer.append(at(s.b, 0), batch(20, 1));
    assert_eq!(
        answered(gone).await,
        Err(ErrorCode::UnknownTopicOrPartition)
    );
    assert_eq!(s.commits_sent(), 1);
    assert_eq!(s.fake.value(format!("w/{}/1", s.run.0).as_bytes()), None);
}

#[tokio::test(start_paused = true)]
async fn a_lost_commit_answer_is_given_when_remembered_and_request_timed_out_when_forgotten() {
    let s = setup().await;
    let first = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(first).await, Ok(0));
    s.fake.script([Step::Lose]);
    let remembered = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(remembered).await, Ok(1));
    s.fake.script([Step::Forget]);
    let forgotten = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(forgotten).await, Err(ErrorCode::RequestTimedOut));
    assert_eq!(
        s.high_watermark(at(s.a, 0)),
        Some(encode_counter(3)),
        "stored once"
    );
    let next = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(next).await, Ok(3), "the writer goes on");
}

#[tokio::test(start_paused = true)]
async fn the_next_file_commits_only_after_the_first_one_is_definite() {
    let s = setup().await;
    let first = s.writer.append(at(s.a, 0), batch(10, 1));
    assert_eq!(answered(first).await, Ok(0));
    s.fake.cut_off(true);
    let mut waiting = s.writer.append(at(s.a, 0), batch(10, 1));
    sleep(Duration::from_millis(300)).await;
    let mut next = s.writer.append(at(s.a, 1), batch(10, 1));
    sleep(Duration::from_secs(20)).await;
    assert_eq!(s.bucket.attempts().len(), 3, "both files are put");
    let sent = s.commits_sent();
    assert!(!is_answered(&mut waiting) && !is_answered(&mut next));
    sleep(Duration::from_secs(20)).await;
    assert!(s.commits_sent() > sent, "the first commit is sent again");
    let only_first = s.fake.submits().iter().all(|ops| {
        ops.first().and_then(|o| o.op.as_ref()).is_none_or(|op| {
            let pulicat_proto::v1::op::Op::Put(put) = op else {
                return true;
            };
            put.key != format!("w/{}/3", s.run.0).into_bytes()
        })
    });
    assert!(
        only_first,
        "the second file's commit was sent before the first one's ended"
    );
    s.fake.cut_off(false);
    assert_eq!(answered(waiting).await, Ok(1));
    assert_eq!(answered(next).await, Ok(0));
    assert_eq!((s.record(2).0, s.record(3).0), (2, 3));
}

#[tokio::test(start_paused = true)]
async fn file_numbers_are_reserved_64_at_a_time() {
    let s = setup().await;
    let reserved = || {
        let record = s.fake.value(format!("r/{}", s.run.0).as_bytes()).unwrap();
        RunValue::decode(record.as_slice()).unwrap().reserved
    };
    for n in 0..65 {
        let stored = s.writer.append(at(s.a, 0), batch(10, 1));
        assert_eq!(answered(stored).await, Ok(n));
        if n == 0 {
            assert_eq!(reserved(), 64);
        }
    }
    assert_eq!(reserved(), 128);
    let names: Vec<String> = (1..=65).map(|seq| s.name(seq)).collect();
    assert_eq!(s.bucket.attempts(), names);
}

#[tokio::test(start_paused = true)]
async fn at_most_4_files_are_under_way() {
    let s = setup().await;
    s.bucket.slow_puts((0..20).map(|_| Duration::from_secs(3)));
    let mut answers = Vec::new();
    for _ in 0..20 {
        answers.push(s.writer.append(at(s.a, 0), batch(10, 1)));
        sleep(Duration::from_millis(300)).await;
    }
    let mut offsets = Vec::new();
    for answer in answers {
        offsets.push(answered(answer).await);
    }
    assert_eq!(offsets, (0..20).map(Ok).collect::<Vec<Stored>>());
    assert_eq!(s.bucket.most_under_way(), 4);
}
