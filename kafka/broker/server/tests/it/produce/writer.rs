//! The writer on the fake pulicat and an in-memory bucket: when files close, how they are put and
//! committed, how each end of a commit is answered, and how the batches of idempotent producers
//! are stored once, by one run or by two.
use crate::common::{Bucket, EPOCH_MS, Fake, Fault, Step, counting};
use bytes::Bytes;
use futures::FutureExt as _;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{NodeId, ProducerId, RunId, TopicName, TopicNum, TopicPartition};
use mds_kafka_broker_server::gate::{Held, ReadGate};
use mds_kafka_broker_server::segments::Segments;
use mds_kafka_broker_server::topics::ProduceTopics;
use mds_kafka_broker_server::writer::{Settled, Stored, Tools, Writer};
use mds_kafka_broker_storage::catalog::{Catalog, NewTopic};
use mds_kafka_broker_storage::commits::Commits;
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::garbage::Garbage;
use mds_kafka_broker_storage::keys::dead_file_at;
use mds_kafka_broker_storage::owners::Owners;
use mds_kafka_broker_storage::registry::{Registration, Registry};
use mds_kafka_broker_storage::values::{
    FileRecordValue, FileValue, OwnerValue, RunValue, encode_counter,
};
use mds_kafka_protocol::ErrorCode;
use prost::Message as _;
use pulicat_proto::v1::SubmitRequest;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};
use tonic::Code;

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
    let catalog = Catalog::new(fake.kv(RETRY_FOR, counting()));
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
    let (run, writer, writing) = writer_of(&fake, &bucket, &catalog, 0).await;
    Setup {
        fake,
        bucket,
        catalog,
        writer,
        writing,
        run,
        a: nums[0],
        b: nums[1],
    }
}

/// A writer of a new run of broker `node`, with a client of its own.
async fn writer_of(
    fake: &Fake,
    bucket: &Bucket,
    catalog: &Catalog,
    node: i32,
) -> (RunId, Writer, JoinHandle<()>) {
    let kv = fake.kv(RETRY_FOR, counting());
    let registry = Registry::new(kv.clone());
    let registration = Registration {
        node_id: NodeId(node),
        host: "h".to_owned(),
        port: 9092,
        zone: None,
        replaces: None,
    };
    let run = registry.register(&registration).await.unwrap().broker.run;
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    let (writer, writing) = Writer::new(Tools {
        run,
        files: files.clone(),
        segments: Segments::new(files.clone(), 1 << 20),
        commits: Commits::new(kv.clone()),
        garbage: Garbage::new(kv.clone()),
        orphan_sweep_delay: Duration::from_hours(1),
        owners: Owners::new(kv, files, Duration::from_mins(5)),
        registry,
        topics: Arc::new(ProduceTopics::new(catalog.clone())),
    });
    (run, writer, tokio::spawn(writing))
}

fn at(topic: TopicNum, partition: u32) -> TopicPartition {
    TopicPartition { topic, partition }
}

/// Room for a batch, from a gate that never fills.
fn room() -> Held {
    let admitted = tokio::task::unconstrained(
        ReadGate::new(
            1 << 40,
            "kafka_request_bytes_limit",
            "kafka_request_bytes_held",
        )
        .admit(1),
    )
    .now_or_never();
    admitted.flatten().unwrap()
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

/// A batch of one record of producer `producer`, epoch 0, at sequence `seq`.
fn sent(producer: i64, seq: i32) -> CheckedBatch {
    CheckedBatch {
        sequenced: Some(Sequenced {
            producer: ProducerId(producer),
            epoch: 0,
            first_seq: seq,
            last_seq: seq,
        }),
        ..batch(10, 1)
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
    /// A writer of a second broker, on the same pulicat and bucket.
    async fn second(&self) -> (RunId, Writer, JoinHandle<()>) {
        writer_of(&self.fake, &self.bucket, &self.catalog, 1).await
    }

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

    /// The files of the run in its queue, each with the seconds after `EPOCH_MS` at which it is due.
    fn queued(&self) -> Vec<(u64, u64)> {
        let keys = self.fake.keys(format!("gc/{}/", self.run.0).as_bytes());
        let row = |key: &Vec<u8>| {
            let dead = dead_file_at(key).unwrap();
            (dead.file.seq, (dead.due_ms - EPOCH_MS) / 1000)
        };
        keys.iter().map(row).collect()
    }

    /// Each producer that a run owns, with that run.
    fn owners(&self) -> Vec<(String, u64)> {
        let row = |key: Vec<u8>| {
            let owner = OwnerValue::decode(self.fake.value(&key).unwrap().as_slice());
            (String::from_utf8(key).unwrap(), owner.unwrap().run)
        };
        self.fake.keys(b"po/").into_iter().map(row).collect()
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
    let first = s.writer.append(at(s.a, 0), batch(10, 3), room());
    sleep(Duration::from_millis(100)).await;
    let second = s.writer.append(at(s.a, 1), batch(20, 2), room());
    let third = s.writer.append(at(s.a, 0), batch(5, 1), room());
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
    let later = s.writer.append(at(s.a, 0), batch(5, 1), room());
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
        .map(|_| s.writer.append(at(s.a, 0), batch(3 * MIB, 1), room()))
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
    let large = s.writer.append(at(s.a, 0), batch(9 * MIB, 1), room());
    let small = s.writer.append(at(s.a, 1), batch(10, 1), room());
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
        .map(|n| {
            s.writer
                .append(at(TopicNum(1000 + n), 0), batch(10, 1), room())
        })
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
    let first = s.writer.append(at(s.a, 0), batch(10, 2), room());
    sleep(Duration::from_millis(300)).await;
    let mut second = s.writer.append(at(s.a, 0), batch(10, 1), room());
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
    let mut delayed = s.writer.append(at(s.a, 0), batch(10, 1), room());
    sleep(Duration::from_secs(2)).await;
    assert!(!is_answered(&mut delayed));
    s.bucket.down(false);
    assert_eq!(answered(delayed).await, Ok(0));

    s.bucket.down(true);
    let lost = s.writer.append(at(s.a, 0), batch(10, 1), room());
    let next = s.writer.append(at(s.a, 1), batch(10, 1), room());
    assert_eq!(answered(lost).await, Err(ErrorCode::KafkaStorageError));
    assert_eq!(answered(next).await, Err(ErrorCode::KafkaStorageError));
    assert_eq!(s.high_watermark(at(s.a, 0)), Some(encode_counter(1)));
    assert_eq!(s.high_watermark(at(s.a, 1)), None, "nothing was stored");
    s.bucket.down(false);
    let after = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(after).await, Ok(1), "the writer goes on");
}

#[tokio::test(start_paused = true)]
async fn a_fenced_run_answers_not_leader_or_follower_and_its_writer_ends() {
    let s = setup().await;
    let stored = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(stored).await, Ok(0));
    s.fake.put(format!("f/{}", s.run.0).as_bytes(), b"x");
    let fenced = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(fenced).await, Err(ErrorCode::NotLeaderOrFollower));
    sleep(Duration::from_millis(10)).await;
    assert!(s.writing.is_finished(), "the writer ended");
    let late = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(late).await, Err(ErrorCode::NotLeaderOrFollower));
}

#[tokio::test(start_paused = true)]
async fn a_run_fenced_before_its_first_file_ends_at_the_reservation() {
    let s = setup().await;
    s.fake.put(format!("f/{}", s.run.0).as_bytes(), b"x");
    let fenced = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(fenced).await, Err(ErrorCode::NotLeaderOrFollower));
    sleep(Duration::from_millis(10)).await;
    assert!(s.writing.is_finished(), "the writer ended");
    assert!(s.bucket.attempts().is_empty());
}

#[tokio::test(start_paused = true)]
async fn a_deleted_topic_is_answered_unknown_and_the_rest_of_its_file_committed_again() {
    let s = setup().await;
    s.catalog.delete(s.b).await.unwrap();
    let live = s.writer.append(at(s.a, 0), batch(10, 2), room());
    let gone = s.writer.append(at(s.b, 0), idempotent(20, 1), room());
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
    let gone = s.writer.append(at(s.b, 0), batch(20, 1), room());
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
    let first = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(first).await, Ok(0));
    s.fake.script([Step::Lose]);
    let remembered = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(remembered).await, Ok(1));
    s.fake.script([Step::Forget]);
    let forgotten = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(forgotten).await, Err(ErrorCode::RequestTimedOut));
    assert_eq!(
        s.high_watermark(at(s.a, 0)),
        Some(encode_counter(3)),
        "stored once"
    );
    let next = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(next).await, Ok(3), "the writer goes on");
}

#[tokio::test(start_paused = true)]
async fn the_next_file_commits_only_after_the_first_one_is_definite() {
    let s = setup().await;
    let first = s.writer.append(at(s.a, 0), batch(10, 1), room());
    assert_eq!(answered(first).await, Ok(0));
    s.fake.cut_off(true);
    let mut waiting = s.writer.append(at(s.a, 0), batch(10, 1), room());
    sleep(Duration::from_millis(300)).await;
    let mut next = s.writer.append(at(s.a, 1), batch(10, 1), room());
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
        let stored = s.writer.append(at(s.a, 0), batch(10, 1), room());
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
        answers.push(s.writer.append(at(s.a, 0), batch(10, 1), room()));
        sleep(Duration::from_millis(300)).await;
    }
    let mut offsets = Vec::new();
    for answer in answers {
        offsets.push(answered(answer).await);
    }
    assert_eq!(offsets, (0..20).map(Ok).collect::<Vec<Stored>>());
    assert_eq!(s.bucket.most_under_way(), 4);
}

/// Sends `batch` to partition `at` through `writer` and waits for its answer.
async fn send(writer: &Writer, at: TopicPartition, batch: CheckedBatch) -> Stored {
    answered(writer.append(at, batch, room())).await
}

#[tokio::test(start_paused = true)]
async fn a_retry_through_another_broker_after_the_first_committed_and_died_is_a_duplicate() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.writing.abort();
    let (b, writer_b, _writing_b) = s.second().await;
    let retry = send(&writer_b, p, sent(5, 0)).await;
    assert_eq!(retry, Err(ErrorCode::DuplicateSequenceNumber));
    assert_eq!(s.high_watermark(p), Some(encode_counter(1)), "one copy");
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
    let owner = s.fake.value(b"po/5").unwrap();
    let owner = OwnerValue::decode(owner.as_slice()).unwrap();
    assert_eq!(owner.run, b.0);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_file_aborts_once_another_broker_took_its_producer_and_the_rest_commits() {
    let s = setup().await;
    let (p, other) = (at(s.a, 0), at(s.a, 1));
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.bucket.slow_puts([Duration::from_secs(4)]);
    let stalled = s.writer.append(p, sent(5, 1), room());
    let rest = s.writer.append(other, batch(10, 1), room());
    sleep(Duration::from_millis(300)).await;
    let (_, writer_b, _writing_b) = s.second().await;
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
    assert_eq!(answered(stalled).await, Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(answered(rest).await, Ok(0), "the rest of the file");
    assert_eq!(s.high_watermark(p), Some(encode_counter(2)), "one copy");
    assert_eq!(s.high_watermark(other), Some(encode_counter(1)));
}

#[tokio::test(start_paused = true)]
async fn a_producer_taken_by_another_broker_outside_the_aborted_file_is_not_used_from_memory() {
    let s = setup().await;
    let (p, q, other) = (at(s.a, 0), at(s.a, 1), at(s.b, 0));
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    assert_eq!(send(&s.writer, q, sent(6, 0)).await, Ok(0));
    s.bucket.slow_puts([Duration::from_secs(4)]);
    let stalled = s.writer.append(p, sent(5, 1), room());
    let rest = s.writer.append(other, batch(10, 1), room());
    sleep(Duration::from_millis(300)).await;
    let (_, writer_b, _writing_b) = s.second().await;
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
    assert_eq!(send(&writer_b, q, sent(6, 1)).await, Ok(1));
    assert_eq!(answered(stalled).await, Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(answered(rest).await, Ok(0));
    let next = send(&s.writer, q, sent(6, 2)).await;
    assert_eq!(
        next,
        Err(ErrorCode::NotLeaderOrFollower),
        "not out of order"
    );
    assert_eq!(send(&s.writer, q, sent(6, 2)).await, Ok(2), "the retry");
    assert_eq!(s.high_watermark(q), Some(encode_counter(3)));
}

#[tokio::test(start_paused = true)]
async fn a_commit_whose_outcome_was_lost_answers_request_timed_out_and_its_retry_is_a_duplicate() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.fake.script([Step::Forget]);
    let lost = send(&s.writer, p, sent(5, 1)).await;
    assert_eq!(lost, Err(ErrorCode::RequestTimedOut));
    let retry = send(&s.writer, p, sent(5, 1)).await;
    assert_eq!(retry, Err(ErrorCode::DuplicateSequenceNumber));
    assert_eq!(send(&s.writer, p, sent(5, 2)).await, Ok(2));
    assert_eq!(
        s.high_watermark(p),
        Some(encode_counter(3)),
        "one copy each"
    );
}

#[tokio::test(start_paused = true)]
async fn a_first_copy_of_a_commit_held_back_until_after_the_retry_changes_nothing() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.fake.slow_commits(Duration::from_secs(20));
    let first = s.writer.append(p, sent(5, 1), room());
    sleep(Duration::from_secs(1)).await;
    s.fake.slow_commits(Duration::ZERO);
    assert_eq!(answered(first).await, Ok(1), "a second copy committed it");
    assert_eq!(send(&s.writer, p, sent(5, 1)).await, Ok(1), "the retry");
    sleep(Duration::from_secs(30)).await;
    assert_eq!(s.high_watermark(p), Some(encode_counter(2)), "one copy");
    assert_eq!(send(&s.writer, p, sent(5, 2)).await, Ok(2));
}

#[tokio::test(start_paused = true)]
async fn a_producer_that_moves_to_another_broker_and_back_keeps_its_sequence() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    let (_, writer_b, _writing_b) = s.second().await;
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
    let back = send(&s.writer, p, sent(5, 2)).await;
    assert_eq!(
        back,
        Err(ErrorCode::NotLeaderOrFollower),
        "not out of order"
    );
    assert_eq!(send(&s.writer, p, sent(5, 2)).await, Ok(2));
    let old = send(&s.writer, p, sent(5, 1)).await;
    assert_eq!(old, Err(ErrorCode::DuplicateSequenceNumber), "B's batch");
    assert_eq!(
        send(&s.writer, p, sent(5, 2)).await,
        Ok(2),
        "its own, with its offset"
    );
    assert_eq!(s.high_watermark(p), Some(encode_counter(3)));
}

#[tokio::test(start_paused = true)]
async fn a_batch_that_follows_another_brokers_is_never_refused_alone_or_with_others() {
    let s = setup().await;
    let (p, other) = (at(s.a, 0), at(s.a, 1));
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    assert_eq!(send(&s.writer, p, sent(6, 0)).await, Ok(1));
    let (_, writer_b, _writing_b) = s.second().await;
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(2));
    let alone = send(&s.writer, p, sent(5, 2)).await;
    assert_eq!(
        alone,
        Err(ErrorCode::NotLeaderOrFollower),
        "not out of order"
    );
    assert_eq!(send(&s.writer, p, sent(5, 2)).await, Ok(3), "the retry");
    assert_eq!(send(&s.writer, p, sent(6, 1)).await, Ok(4));
    assert_eq!(send(&writer_b, p, sent(6, 2)).await, Ok(5));
    let joined = s.writer.append(p, sent(6, 3), room());
    let company = s.writer.append(other, batch(10, 1), room());
    assert_eq!(answered(joined).await, Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(answered(company).await, Ok(0));
    assert_eq!(send(&s.writer, p, sent(6, 3)).await, Ok(6), "the retry");
}

#[tokio::test(start_paused = true)]
async fn a_second_take_from_a_run_sees_the_files_it_committed_since_the_first() {
    let s = setup().await;
    let (p, q) = (at(s.a, 0), at(s.a, 1));
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    assert_eq!(send(&s.writer, q, sent(6, 0)).await, Ok(0));
    let (_, writer_b, _writing_b) = s.second().await;
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
    assert_eq!(
        send(&s.writer, q, sent(6, 1)).await,
        Ok(1),
        "A still owns 6"
    );
    assert_eq!(send(&s.writer, q, sent(6, 2)).await, Ok(2));
    assert_eq!(send(&writer_b, q, sent(6, 3)).await, Ok(3));
    let old = send(&writer_b, q, sent(6, 2)).await;
    assert_eq!(old, Err(ErrorCode::DuplicateSequenceNumber));
}

#[tokio::test(start_paused = true)]
async fn after_a_file_s3_refused_the_next_batch_is_out_of_order_until_the_retry_in_order() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.bucket.down(true);
    let lost = send(&s.writer, p, sent(5, 1)).await;
    assert_eq!(lost, Err(ErrorCode::KafkaStorageError));
    s.bucket.down(false);
    let gap = send(&s.writer, p, sent(5, 2)).await;
    assert_eq!(gap, Err(ErrorCode::OutOfOrderSequenceNumber));
    let first = s.writer.append(p, sent(5, 1), room());
    let second = s.writer.append(p, sent(5, 2), room());
    assert_eq!(answered(first).await, Ok(1));
    assert_eq!(answered(second).await, Ok(2));
}

#[tokio::test(start_paused = true)]
async fn a_footer_that_cannot_be_read_for_a_while_delays_the_producer_but_loses_nothing() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.writing.abort();
    s.bucket.unreadable(true);
    let (_, writer_b, _writing_b) = s.second().await;
    for _ in 0..2 {
        let tried = send(&writer_b, p, sent(5, 0)).await;
        assert_eq!(tried, Err(ErrorCode::KafkaStorageError));
    }
    s.bucket.unreadable(false);
    let retry = send(&writer_b, p, sent(5, 0)).await;
    assert_eq!(
        retry,
        Err(ErrorCode::DuplicateSequenceNumber),
        "not stored twice"
    );
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
}

#[tokio::test(start_paused = true)]
async fn a_batch_refused_between_two_stored_ones_leaves_the_offsets_dense() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    let one = s.writer.append(p, sent(5, 1), room());
    let gap = s.writer.append(p, sent(5, 9), room());
    let two = s.writer.append(p, sent(5, 2), room());
    assert_eq!(answered(one).await, Ok(1));
    assert_eq!(
        answered(gap).await,
        Err(ErrorCode::OutOfOrderSequenceNumber)
    );
    assert_eq!(answered(two).await, Ok(2));
    assert_eq!(s.record(2).1, [(p, 10, 1), (p, 10, 1)], "two slices");
    assert_eq!(s.high_watermark(p), Some(encode_counter(3)));
    assert_eq!(send(&s.writer, p, sent(5, 2)).await, Ok(2), "a duplicate");
    s.writing.abort();
    let (_, writer_b, _writing_b) = s.second().await;
    let refused = send(&writer_b, p, sent(5, 9)).await;
    assert_eq!(refused, Err(ErrorCode::OutOfOrderSequenceNumber));
    assert_eq!(send(&writer_b, p, sent(5, 3)).await, Ok(3));
}

#[tokio::test(start_paused = true)]
async fn a_file_closes_before_its_2_001st_batch() {
    let s = setup().await;
    let answers: Vec<_> = (0..2_001)
        .map(|_| s.writer.append(at(s.a, 0), batch(10, 1), room()))
        .collect();
    sleep(Duration::from_millis(10)).await;
    assert_eq!(s.bucket.attempts(), [s.name(1)], "2,000 batches, at once");
    for (n, answer) in (0..).zip(answers) {
        assert_eq!(answered(answer).await, Ok(n));
    }
    assert_eq!(s.record(1).1, [(at(s.a, 0), 20_000, 2_000)]);
    assert_eq!(s.record(2).1, [(at(s.a, 0), 10, 1)]);
}

#[tokio::test(start_paused = true)]
async fn the_largest_file_commits_well_within_pulicats_limits() {
    let s = setup().await;
    let topics: Vec<TopicNum> = (0..96).map(|n| TopicNum(4_000_000 + n)).collect();
    for topic in &topics {
        s.fake.put(format!("t/{}", topic.0).as_bytes(), b"x");
    }
    let answers: Vec<_> = (0..2_000_u32)
        .map(|n| {
            let at = TopicPartition {
                topic: topics[usize::try_from(n).unwrap() % topics.len()],
                partition: 1_000 + n,
            };
            let new_producer = CheckedBatch {
                sequenced: Some(Sequenced {
                    producer: ProducerId(9_000_000_000_000 + i64::from(n)),
                    epoch: 0,
                    first_seq: 0,
                    last_seq: 0,
                }),
                ..batch(4_000, 1)
            };
            s.writer.append(at, new_producer, room())
        })
        .collect();
    for answer in answers {
        assert_eq!(answered(answer).await, Ok(0));
    }
    assert_eq!(s.commits_sent(), 1, "one file");
    let ops = s.fake.submits().pop().unwrap();
    let request = SubmitRequest {
        txn_id: vec![0; 16],
        ops,
    };
    let (request_len, record_len) = (
        request.encoded_len(),
        s.fake.value(b"i/00000000000000000001").unwrap().len(),
    );
    assert!(
        record_len <= 64 * 1024 * 4 / 5 && request_len <= 350 * 1024 * 4 / 5,
        "a record of {record_len} bytes in a Submit of {request_len}"
    );
}

#[tokio::test(start_paused = true)]
async fn a_read_of_pt_that_pulicat_does_not_answer_is_tried_until_it_does() {
    let s = setup().await;
    let (p, other) = (at(s.a, 0), at(s.a, 1));
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.bucket.slow_puts([Duration::from_secs(4)]);
    let mut stalled = s.writer.append(p, sent(5, 1), room());
    let mut rest = s.writer.append(other, batch(10, 1), room());
    sleep(Duration::from_millis(300)).await;
    let (_, writer_b, _writing_b) = s.second().await;
    assert_eq!(send(&writer_b, p, sent(5, 1)).await, Ok(1));
    s.fake.cut_off_after_next_submit();
    sleep(Duration::from_secs(20)).await;
    assert!(
        !is_answered(&mut stalled) && !is_answered(&mut rest),
        "answered while pulicat was away"
    );
    s.fake.cut_off(false);
    assert_eq!(answered(stalled).await, Err(ErrorCode::NotLeaderOrFollower));
    assert_eq!(answered(rest).await, Ok(0), "the rest of the file");
    assert_eq!(s.high_watermark(p), Some(encode_counter(2)));
}

/// All commits up to file `through` are over, and all had a definite answer.
fn over(through: u64) -> Settled {
    Settled {
        through,
        in_doubt: None,
    }
}

#[tokio::test(start_paused = true)]
async fn a_file_is_settled_once_the_run_will_not_send_its_commit_again() {
    let s = setup().await;
    assert_eq!(s.writer.settled(), over(0), "no file yet");
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    assert_eq!(s.writer.settled(), over(1));
    // The commit of file 2 is applied, and its answers are lost for a minute.
    let key = format!("w/{}/2", s.run.0).into_bytes();
    s.fake.fault_writes_of(Some(&key), Fault::Unanswered);
    let unanswered = s.writer.append(p, sent(5, 1), room());
    sleep(Duration::from_mins(1)).await;
    assert_eq!(s.high_watermark(p), Some(encode_counter(2)));
    assert_eq!(s.writer.settled(), over(1), "it is sent again");
    s.fake.fault_writes_of(None, Fault::Unanswered);
    assert_eq!(answered(unanswered).await, Err(ErrorCode::RequestTimedOut));
    assert_eq!(s.writer.settled(), over(2));
    assert_eq!(s.queued(), [], "both are committed");
}

#[tokio::test(start_paused = true)]
async fn a_file_the_run_will_not_commit_is_queued_before_the_next_one_is_committed() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    let retry = send(&s.writer, p, sent(5, 0)).await;
    assert_eq!(retry, Ok(0), "a duplicate, alone in file 2");
    s.catalog.delete(s.b).await.unwrap();
    let gone = send(&s.writer, at(s.b, 0), batch(10, 1)).await;
    assert_eq!(gone, Err(ErrorCode::UnknownTopicOrPartition), "file 3");
    s.bucket.down(true);
    let lost = send(&s.writer, p, batch(10, 1)).await;
    assert_eq!(lost, Err(ErrorCode::KafkaStorageError), "file 4");
    s.bucket.down(false);
    sleep(Duration::from_millis(10)).await;
    assert_eq!(s.queued(), [(2, 3600), (3, 3600), (4, 3611)]);
    assert_eq!(s.writer.settled(), over(4));

    // File 5 holds a duplicate, and pulicat is away when it is to be queued.
    s.fake.cut_off(true);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    let mut next = s.writer.append(p, batch(10, 1), room());
    sleep(Duration::from_mins(1)).await;
    let committed = s.commits_sent();
    assert_eq!(s.writer.settled(), over(4), "not queued yet");
    s.fake.cut_off(false);
    sleep(Duration::from_secs(10)).await;
    assert!(is_answered(&mut next), "file 6 is committed after it");
    assert_eq!(s.commits_sent(), committed + 1, "and not before");
    assert_eq!(s.queued().len(), 4);
    assert_eq!(s.writer.settled(), over(6));
}

#[tokio::test(start_paused = true)]
async fn a_file_that_may_be_committed_or_not_stays_in_doubt() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, batch(10, 1)).await, Ok(0));
    let key = format!("w/{}/2", s.run.0).into_bytes();
    s.fake.fault_writes_of(Some(&key), Fault::Refused);
    let refused = send(&s.writer, p, batch(10, 1)).await;
    assert_eq!(refused, Err(ErrorCode::UnknownServerError));
    s.fake.fault_writes_of(None, Fault::Refused);
    let in_doubt = |through| Settled {
        through,
        in_doubt: Some(2),
    };
    assert_eq!(s.writer.settled(), in_doubt(2));
    assert_eq!(s.queued(), [], "it may be committed");
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(1));
    assert_eq!(s.writer.settled(), in_doubt(3));
    // Pulicat refuses to queue file 4, which holds a duplicate. The first in doubt counts.
    s.fake.script([Step::Fail(Code::InvalidArgument)]);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(1));
    sleep(Duration::from_millis(10)).await;
    assert_eq!(s.queued(), []);
    assert_eq!(s.writer.settled(), in_doubt(4));
}

#[tokio::test(start_paused = true)]
async fn a_file_that_cannot_be_queued_is_in_doubt() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.fake.script([Step::Fail(Code::InvalidArgument)]);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    assert_eq!(send(&s.writer, p, sent(5, 1)).await, Ok(1));
    let expected = Settled {
        through: 3,
        in_doubt: Some(2),
    };
    assert_eq!(s.writer.settled(), expected);
}

#[tokio::test(start_paused = true)]
async fn a_file_given_up_by_a_run_that_is_fenced_is_left_to_the_sweep() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    s.fake.put(format!("f/{}", s.run.0).as_bytes(), b"x");
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0), "a duplicate");
    timeout(Duration::from_secs(1), s.writing)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(s.writer.settled(), over(1), "or `collected` could pass 2");
}

#[tokio::test(start_paused = true)]
async fn the_owner_of_a_producer_idle_for_a_day_is_deleted_unless_another_run_took_it() {
    let s = setup().await;
    let p = at(s.a, 0);
    for producer in [5, 6, 7] {
        assert!(send(&s.writer, p, sent(producer, 0)).await.is_ok());
    }
    let (b, writer_b, _writing_b) = s.second().await;
    assert!(send(&writer_b, p, sent(7, 1)).await.is_ok());
    sleep(Duration::from_hours(23)).await;
    assert!(send(&s.writer, p, sent(6, 1)).await.is_ok());
    sleep(Duration::from_mins(58)).await;
    assert!(send(&s.writer, p, batch(10, 1)).await.is_ok());
    let row = |producer: i64, run: RunId| (format!("po/{producer}"), run.0);
    let (five, rest) = (row(5, s.run), [row(6, s.run), row(7, b)]);
    assert_eq!(s.owners(), [&[five.clone()][..], &rest].concat());
    sleep(Duration::from_mins(4)).await;
    assert!(send(&s.writer, p, batch(10, 1)).await.is_ok());
    assert_eq!(s.owners(), rest, "a day after its last batch");
    assert!(
        send(&s.writer, p, sent(5, 9)).await.is_ok(),
        "it starts anew"
    );
    assert_eq!(s.owners(), [&[five][..], &rest].concat());
}

#[tokio::test(start_paused = true)]
async fn a_producer_that_comes_back_while_its_owner_is_being_deleted_is_owned_again() {
    let s = setup().await;
    let p = at(s.a, 0);
    assert_eq!(send(&s.writer, p, sent(5, 0)).await, Ok(0));
    sleep(Duration::from_hours(25)).await;
    // Pulicat carries the delete out 10 s after it came, long after a call counts as unanswered.
    s.fake.slow_commits(Duration::from_secs(10));
    let back = s.writer.append(p, sent(5, 1), room());
    sleep(Duration::from_secs(8)).await;
    s.fake.slow_commits(Duration::ZERO);
    assert_eq!(answered(back).await, Ok(1));
    sleep(Duration::from_mins(1)).await;
    let owned = [("po/5".to_owned(), s.run.0)];
    assert_eq!(s.owners(), owned, "or the next broker would find it free");
}
