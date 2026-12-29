//! The way of a dead file out of S3: when its object is deleted, how many go at once, what goes with
//! it, a delete that fails, a broker that ends halfway, the files whose commits are not over or had
//! no definite answer, a file that was put and never committed, and who collects for a fenced run.
//! The bucket panics when it is listed, or asked to delete two objects in one call.
use crate::common::{Conn, Fake, Fault, Serving, broker};
use crate::jobs::{FOR_EVER, MINUTE, at, delete_before, produce, queued, records, with_topics};
use crate::produce::{request, sending, sequenced};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::RunId;
use mds_kafka_broker_storage::values::{ClusterValue, RunValue};
use mds_kafka_protocol::{ErrorCode, ProduceRequest};
use prost::Message as _;
use pulicat_proto::v1::{Op, op};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio::time::Instant;

/// The name of the object of file `seq` of run 1.
pub fn name(serving: &Serving, seq: u64) -> String {
    let cluster = serving.fake.value(b"cluster").unwrap();
    let cluster = ClusterValue::decode(cluster.as_slice()).unwrap();
    format!("{}/wal/1/{seq}", cluster.cluster_id)
}

/// Which of the files 1 to 9 of run 1 are in S3.
async fn stored(serving: &Serving) -> Vec<u64> {
    let mut found = Vec::new();
    for seq in 1..=9 {
        if serving.bucket.object(&name(serving, seq)).await.is_some() {
            found.push(seq);
        }
    }
    found
}

/// The files of run 1 whose objects a broker sent a delete for, in order.
pub fn deletes(serving: &Serving) -> Vec<u64> {
    let of = name(serving, 0);
    let prefix = of.strip_suffix('0').unwrap();
    let sent = serving.bucket.deletes();
    let number = |name: &str| name.strip_prefix(prefix).unwrap().parse().unwrap();
    sent.iter().map(|(name, _)| number(name)).collect()
}

/// The files of run 1 with a `w/` record, 1 to 9.
fn written(serving: &Serving) -> Vec<u64> {
    let there = |seq: &u64| serving.fake.value(format!("w/1/{seq}").as_bytes());
    (1..=9).filter(|seq| there(seq).is_some()).collect()
}

/// The record of run 1.
pub fn run(serving: &Serving) -> RunValue {
    RunValue::decode(serving.fake.value(b"r/1").unwrap().as_slice()).unwrap()
}

/// The numbers of the files of run 1 in its queue.
fn waiting(serving: &Serving) -> Vec<u64> {
    queued(serving).into_iter().map(|(seq, _)| seq).collect()
}

/// A broker of run 1 with the topic `t`, which keeps its records for a minute, and `files` files.
async fn with_files(files: usize) -> (Serving, Conn, Instant) {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[MINUTE])]).await;
    for _ in 0..files {
        produce(&mut conn, "t", &[0], 1).await;
    }
    (serving, conn, started)
}

/// The code a produce is answered with.
pub async fn code(conn: &mut Conn, request: ProduceRequest) -> i16 {
    let answer = conn.call("app", 11, request).await;
    let topics = answer.responses.unwrap();
    topics[0].partition_responses.as_ref().unwrap()[0].error_code
}

#[tokio::test(start_paused = true)]
async fn an_object_is_deleted_once_it_is_due_and_its_records_go_once_it_is() {
    let (serving, _conn, started) = with_files(3).await;
    serving.bucket.slow_deletes(Duration::from_secs(2));
    at(started, 899).await;
    assert_eq!(records(&serving), [0; 0], "trimmed at 300 s");
    assert_eq!(waiting(&serving), [1, 2, 3], "due at 900 s");
    assert_eq!(deletes(&serving), [0; 0]);
    at(started, 901).await;
    assert_eq!(deletes(&serving), [1, 2, 3], "sent, not answered yet");
    assert_eq!(waiting(&serving), [1, 2, 3]);
    assert_eq!(written(&serving), [1, 2, 3]);
    assert_eq!(run(&serving).collected, 0);
    at(started, 903).await;
    assert_eq!(stored(&serving).await, [0; 0]);
    assert_eq!(waiting(&serving), [0; 0]);
    assert_eq!(written(&serving), [0; 0]);
    assert_eq!(run(&serving).collected, 3);
    at(started, 1300).await;
    assert_eq!(deletes(&serving), [1, 2, 3], "each once");
}

#[tokio::test(start_paused = true)]
async fn at_most_8_objects_are_deleted_at_once_and_49_files_leave_the_queue_in_a_submit() {
    let (serving, _conn, started) = with_files(60).await;
    serving.bucket.slow_deletes(Duration::from_secs(1));
    at(started, 950).await;
    let mut sent = BTreeMap::<Instant, usize>::new();
    for (_, at) in serving.bucket.deletes() {
        *sent.entry(at).or_default() += 1;
    }
    let sent: Vec<usize> = sent.into_values().collect();
    assert_eq!(sent, [8, 8, 8, 8, 8, 8, 1, 8, 3], "each second");
    let of_queue = |op: &&Op| match &op.op {
        Some(op::Op::Delete(delete)) => delete.key.starts_with(b"gc/"),
        _ => false,
    };
    let submits = serving.fake.submits();
    let taken = submits
        .iter()
        .map(|ops| (ops.iter().filter(of_queue).count(), ops.len()));
    let taken: Vec<(usize, usize)> = taken.filter(|&(files, _)| files > 0).collect();
    assert_eq!(taken, [(49, 99), (11, 23)]);
    assert_eq!(run(&serving).collected, 60);
}

#[tokio::test(start_paused = true)]
async fn a_delete_that_fails_keeps_its_file_and_those_after_it_for_the_next_pass() {
    let (serving, _conn, started) = with_files(5).await;
    serving.bucket.undeletable(&name(&serving, 3), true);
    at(started, 910).await;
    assert_eq!(waiting(&serving), [3, 4, 5]);
    assert_eq!(written(&serving), [3, 4, 5]);
    assert_eq!(run(&serving).collected, 2);
    assert!(stored(&serving).await.contains(&3));
    serving.bucket.undeletable(&name(&serving, 3), false);
    at(started, 1210).await;
    assert_eq!(stored(&serving).await, [0; 0]);
    assert_eq!(waiting(&serving), [0; 0]);
    assert_eq!(run(&serving).collected, 5);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_ends_between_the_deletes_and_their_submit_is_made_up_for() {
    let (first, _conn, started) = with_files(2).await;
    at(started, 899).await;
    let last = first.fake.keys(b"gc/1/").pop();
    first.fake.lose_writes_of(last.as_deref());
    at(started, 901).await;
    assert_eq!(stored(&first).await, [0; 0]);
    assert_eq!(waiting(&first), [1, 2], "the Submit did not land");
    first.task.abort();
    first.fake.lose_writes_of(None);
    // The node's next run fences this one, and is the only broker left.
    let next = first.beside(0).await;
    at(started, 1250).await;
    assert_eq!(deletes(&next), [1, 2, 1, 2], "sent again");
    assert_eq!(waiting(&next), [0; 0]);
    assert_eq!(written(&next), [0; 0]);
}

#[tokio::test(start_paused = true)]
async fn a_file_whose_commit_is_not_over_is_not_collected() {
    let (serving, _conn, started) = with_files(1).await;
    // The commit of file 2 is applied, and the run is not told: it sends it again and again.
    let unanswered = Some(&b"w/1/2"[..]);
    serving.fake.fault_writes_of(unanswered, Fault::Unanswered);
    let mut conn = serving.connect().await;
    let sent = tokio::spawn(async move { code(&mut conn, request(1, "t", &[0], 1)).await });
    at(started, 10).await;
    assert_eq!(records(&serving), [1, 2], "both are committed");
    at(started, 901).await;
    assert_eq!(deletes(&serving), [1]);
    assert_eq!(waiting(&serving), [2], "due since 900 s");
    assert_eq!(written(&serving), [2]);
    serving.fake.fault_writes_of(None, Fault::Unanswered);
    at(started, 1201).await;
    assert_eq!(deletes(&serving), [1, 2]);
    assert_eq!(run(&serving).collected, 2);
    sent.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn collected_stays_below_a_file_whose_commit_had_no_definite_answer() {
    let (serving, mut conn, started) = with_files(1).await;
    let refused = Some(&b"w/1/2"[..]);
    serving.fake.fault_writes_of(refused, Fault::Refused);
    let lost = code(&mut conn, request(1, "t", &[0], 1)).await;
    assert_eq!(lost, i16::from(ErrorCode::UnknownServerError));
    serving.fake.fault_writes_of(None, Fault::Refused);
    for _ in 0..2 {
        produce(&mut conn, "t", &[0], 1).await;
    }
    at(started, 901).await;
    assert_eq!(deletes(&serving), [1, 3, 4]);
    assert_eq!(waiting(&serving), [0; 0]);
    assert_eq!(stored(&serving).await, [2], "nothing points at it");
    assert_eq!(run(&serving).collected, 1, "the sweep finds 2");
}

#[tokio::test(start_paused = true)]
async fn a_file_that_was_put_and_not_committed_goes_after_the_orphan_sweep_delay() {
    let serving = Serving::start().await;
    let started = Instant::now();
    let mut conn = serving.connect().await;
    with_topics(&mut conn, &[("t", &[FOR_EVER])]).await;
    for _ in 0..2 {
        // The second is a duplicate, alone in file 2.
        let answered = code(&mut conn, sending("t", sequenced(5, 0))).await;
        assert_eq!(answered, 0);
    }
    serving.bucket.down(true);
    let lost = code(&mut conn, request(1, "t", &[0], 1)).await;
    assert_eq!(lost, i16::from(ErrorCode::KafkaStorageError), "file 3");
    serving.bucket.down(false);
    assert_eq!(stored(&serving).await, [1, 2]);
    assert_eq!(queued(&serving), [(2, 3600), (3, 3610)], "an hour later");
    at(started, 3890).await;
    assert_eq!(deletes(&serving), [0; 0]);
    at(started, 3901).await;
    assert_eq!(stored(&serving).await, [1], "its records are kept");
    assert_eq!(waiting(&serving), [0; 0]);
    assert_eq!(written(&serving), [1]);
}

#[tokio::test(start_paused = true)]
async fn only_its_owner_collects_for_a_fenced_run_and_another_broker_when_that_is_gone() {
    let both = LiveBrokers::new(vec![broker(1, None), broker(2, None)]);
    let owner = both.run_owner(RunId(1)).unwrap().node_id.0;
    let first = Serving::on(&Fake::default(), 0, None).await;
    let started = Instant::now();
    let mut conn = first.connect().await;
    let kept = &[FOR_EVER][..];
    with_topics(
        &mut conn,
        &[("t", &[MINUTE]), ("kept", kept), ("last", kept)],
    )
    .await;
    for topic in ["t", "kept", "last"] {
        produce(&mut conn, topic, &[0], 1).await;
    }
    at(started, 10).await;
    let other = first.beside(3 - owner).await;
    at(started, 20).await;
    first.task.abort();
    at(started, 160).await;
    let owner = first.beside(owner).await;
    // Either is the planner and trims file 1, at 310 s or at 460 s.
    at(started, 1050).await;
    assert_eq!(records(&first), [2, 3]);
    assert_eq!(deletes(&first), [0; 0], "the passes of the other broker");
    at(started, 1065).await;
    assert_eq!(deletes(&first), [1], "the pass of the owner");
    assert_eq!(waiting(&first), [0; 0]);
    assert_eq!(written(&first), [2, 3]);
    let left = run(&first);
    assert_eq!(left.collected, 0, "it stays until the run is swept");
    let swept = RunValue {
        swept_ms: Some(1),
        ..left
    };
    first.fake.put(b"r/1", &swept.encode_to_vec());
    owner.stop().await;
    let mut conn = other.connect().await;
    delete_before(&mut conn, "kept", 0, -1).await;
    at(started, 1805).await;
    assert_eq!(deletes(&first), [1]);
    at(started, 1815).await;
    assert_eq!(deletes(&first), [1, 2], "the owner is gone");
    assert_eq!(run(&first).collected, 2);
}
