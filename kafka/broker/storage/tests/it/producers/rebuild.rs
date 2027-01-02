//! Producers rebuilt from the footers of the files their owners committed, from the first file of
//! the last 5 minutes on: in the order of their commits, without the batches refused, each from
//! its own runs only, and each footer read once.
use crate::common::{Bucket, Fake, counting};
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{
    FileName, IngestSeq, NodeId, ProducerId, RunId, TopicNum, TopicPartition,
};
use mds_kafka_broker_core::lanes::Window;
use mds_kafka_broker_core::producer::{ProducerState, Verdict};
use mds_kafka_broker_storage::compaction::{Compaction, Work};
use mds_kafka_broker_storage::files::{FileBody, Files};
use mds_kafka_broker_storage::owners::Owners;
use mds_kafka_broker_storage::rebuild::{Footers, RebuildError, States};
use mds_kafka_broker_storage::values::{FileValue, RunValue};
use prost::Message as _;
use std::collections::{BTreeMap, HashMap};
use std::time::Duration;
use tokio::time::sleep;

const RETRY_FOR: Duration = Duration::from_secs(1);

const A: RunId = RunId(3);
const B: RunId = RunId(4);

fn at(partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(17),
        partition,
    }
}

/// Producer `producer`, epoch 0, sequences `first` to `last`.
fn seq(producer: i64, first_seq: i32, last_seq: i32) -> Sequenced {
    Sequenced {
        producer: ProducerId(producer),
        epoch: 0,
        first_seq,
        last_seq,
    }
}

/// A fake pulicat and a bucket with the committed files of runs, and how far ahead of the
/// rebuilding broker's clock the clock of each run that commits is.
struct Cluster {
    fake: Fake,
    bucket: Bucket,
    owners: Owners,
    ahead_ms: HashMap<RunId, u64>,
}

impl Cluster {
    fn new() -> Self {
        Self::with_clock_ahead(A, 0)
    }

    /// The clock of `run` is `ahead_ms` ahead of the others.
    fn with_clock_ahead(run: RunId, ahead_ms: u64) -> Self {
        let (fake, bucket) = (Fake::default(), Bucket::default());
        let files = Files::new(bucket.store(), bucket.parts(), "c1");
        let owners = Owners::new(
            fake.kv(RETRY_FOR, counting()),
            files,
            Duration::from_mins(5),
        );
        Self {
            fake,
            bucket,
            owners,
            ahead_ms: HashMap::from([(run, ahead_ms)]),
        }
    }

    /// Notes that `run` reserved file numbers up to `reserved`.
    fn reserved(&self, run: RunId, reserved: u64) {
        let record = RunValue {
            reserved,
            ..RunValue::default()
        };
        self.fake
            .put(format!("r/{}", run.0).as_bytes(), &record.encode_to_vec());
    }

    /// Puts file `seq` of `run` holding `batches`, and commits it now, by the clock of `run`, with
    /// the batches of its footer at the indexes `refused` left out.
    async fn commit(&self, run: RunId, seq: u64, batches: &[(u32, Sequenced)], refused: &[u32]) {
        let batches: Vec<(TopicPartition, CheckedBatch)> = batches
            .iter()
            .map(|&(partition, sequenced)| {
                let batch = CheckedBatch {
                    bytes: Bytes::from_static(b"batch"),
                    records: 1,
                    max_timestamp_ms: 0,
                    sequenced: Some(sequenced),
                    log_append_ms: None,
                };
                (at(partition), batch)
            })
            .collect();
        let body = FileBody::of(&batches);
        let name = FileName { run, seq };
        let files = Files::new(self.bucket.store(), self.bucket.parts(), "c1");
        files.put(name, &body).await.unwrap();
        let record = FileValue {
            bytes: u64::try_from(body.payload.content_length()).unwrap(),
            created_ms: self.fake.wall().now_ms() + self.ahead_ms.get(&run).copied().unwrap_or(0),
            dead_ms: None,
            refused: refused.to_vec(),
        };
        let key = format!("w/{}/{seq}", run.0);
        self.fake.put(key.as_bytes(), &record.encode_to_vec());
    }

    /// Rebuilds each of `producers` from the files of all of `runs`.
    async fn rebuild(
        &self,
        footers: &mut Footers,
        runs: &[RunId],
        producers: &[i64],
    ) -> Result<States<()>, RebuildError> {
        let each: Vec<(i64, &[RunId])> = producers.iter().map(|&p| (p, runs)).collect();
        self.rebuild_each(footers, &each).await
    }

    /// Rebuilds each producer from the files of its own runs.
    async fn rebuild_each(
        &self,
        footers: &mut Footers,
        producers: &[(i64, &[RunId])],
    ) -> Result<States<()>, RebuildError> {
        let producers: BTreeMap<_, _> = producers
            .iter()
            .map(|&(p, runs)| (ProducerId(p), runs.iter().copied().collect()))
            .collect();
        footers.rebuild(&self.owners, &producers).await
    }

    /// The names of the files whose footers were read, in order.
    fn footers_read(&self) -> Vec<String> {
        self.bucket
            .reads()
            .into_iter()
            .map(|(name, _)| name)
            .collect()
    }
}

/// The state after these batches, stored in this order, at places not known.
fn state(batches: &[Sequenced]) -> ProducerState<()> {
    let mut state = ProducerState::default();
    for batch in batches {
        state.record(batch, None);
    }
    state
}

#[tokio::test(start_paused = true)]
async fn batches_are_taken_in_the_order_their_files_were_committed_across_runs() {
    let c = Cluster::new();
    c.reserved(A, 64);
    c.reserved(B, 64);
    c.commit(
        A,
        1,
        &[(0, seq(7, 0, 0)), (1, seq(7, 0, 4)), (0, seq(8, 0, 0))],
        &[],
    )
    .await;
    c.commit(B, 1, &[(0, seq(7, 1, 1))], &[]).await;
    c.commit(A, 2, &[(0, seq(7, 2, 2)), (1, seq(7, 5, 5))], &[])
        .await;
    let states = c
        .rebuild(&mut Footers::default(), &[A, B], &[7])
        .await
        .unwrap();
    assert_eq!(
        states.len(),
        2,
        "producer 7 on two partitions, not producer 8"
    );
    let p0 = &states[&(ProducerId(7), at(0))];
    assert_eq!(*p0, state(&[seq(7, 0, 0), seq(7, 1, 1), seq(7, 2, 2)]));
    assert_eq!(
        states[&(ProducerId(7), at(1))],
        state(&[seq(7, 0, 4), seq(7, 5, 5)])
    );
}

#[tokio::test(start_paused = true)]
async fn a_batch_its_file_lists_as_refused_is_not_taken_for_stored() {
    let c = Cluster::new();
    c.reserved(A, 1);
    let batches = [(0, seq(7, 0, 0)), (0, seq(7, 5, 5)), (0, seq(7, 1, 1))];
    c.commit(A, 1, &batches, &[1]).await;
    let states = c
        .rebuild(&mut Footers::default(), &[A], &[7])
        .await
        .unwrap();
    assert_eq!(
        states[&(ProducerId(7), at(0))],
        state(&[seq(7, 0, 0), seq(7, 1, 1)])
    );
}

#[tokio::test(start_paused = true)]
async fn files_older_than_5_minutes_are_not_read() {
    let c = Cluster::new();
    c.reserved(A, 3);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    sleep(Duration::from_mins(6)).await;
    c.commit(A, 2, &[(0, seq(7, 1, 1))], &[]).await;
    let states = c
        .rebuild(&mut Footers::default(), &[A], &[7])
        .await
        .unwrap();
    assert_eq!(states[&(ProducerId(7), at(0))], state(&[seq(7, 1, 1)]));
    assert_eq!(c.footers_read(), ["c1/wal/3/2"]);
}

#[tokio::test(start_paused = true)]
async fn a_footer_is_read_once_and_a_number_never_committed_is_looked_up_again() {
    let c = Cluster::new();
    c.reserved(A, 3);
    c.commit(A, 1, &[(0, seq(7, 0, 0)), (0, seq(8, 0, 0))], &[])
        .await;
    let mut footers = Footers::default();
    c.rebuild(&mut footers, &[A], &[7]).await.unwrap();
    assert_eq!(c.footers_read(), ["c1/wal/3/1"]);
    c.commit(A, 2, &[(0, seq(8, 1, 1))], &[]).await;
    let states = c.rebuild(&mut footers, &[A], &[8]).await.unwrap();
    assert_eq!(
        states[&(ProducerId(8), at(0))],
        state(&[seq(8, 0, 0), seq(8, 1, 1)])
    );
    assert_eq!(c.footers_read(), ["c1/wal/3/1", "c1/wal/3/2"]);
    let last = c.fake.transact_reads().pop().unwrap();
    assert_eq!(last, [b"w/3/3".to_vec(), b"w/3/2".to_vec()], "1 was seen");
}

#[tokio::test(start_paused = true)]
async fn the_files_of_a_run_are_looked_up_a_hundred_at_a_time_down_from_reserved() {
    let c = Cluster::new();
    c.reserved(A, 250);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    c.commit(A, 250, &[(0, seq(7, 1, 1))], &[]).await;
    let states = c
        .rebuild(&mut Footers::default(), &[A], &[7])
        .await
        .unwrap();
    assert_eq!(
        states[&(ProducerId(7), at(0))],
        state(&[seq(7, 0, 0), seq(7, 1, 1)])
    );
    let sizes: Vec<usize> = c.fake.transact_reads().iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 50]);
}

#[tokio::test(start_paused = true)]
async fn a_footer_that_cannot_be_read_fails_the_rebuild_until_it_can() {
    let c = Cluster::new();
    c.reserved(A, 1);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    c.bucket.unreadable(true);
    let mut footers = Footers::default();
    let failed = c.rebuild(&mut footers, &[A], &[7]).await;
    let Err(RebuildError::File(_)) = failed else {
        panic!("expected the rebuild to fail, got {failed:?}");
    };
    c.bucket.unreadable(false);
    let states = c.rebuild(&mut footers, &[A], &[7]).await.unwrap();
    assert_eq!(states[&(ProducerId(7), at(0))], state(&[seq(7, 0, 0)]));
}

#[tokio::test(start_paused = true)]
async fn footers_read_before_one_fails_are_kept_and_the_next_rebuild_reads_only_the_rest() {
    let c = Cluster::new();
    c.reserved(A, 5);
    for n in 1..=5 {
        let at_seq = i32::try_from(n).unwrap() - 1;
        c.commit(A, n, &[(0, seq(7, at_seq, at_seq))], &[]).await;
    }
    c.bucket.unreadable_object("c1/wal/3/3", true);
    let mut footers = Footers::default();
    let failed = c.rebuild(&mut footers, &[A], &[7]).await;
    let Err(RebuildError::File(_)) = failed else {
        panic!("expected the rebuild to fail, got {failed:?}");
    };
    c.bucket.unreadable_object("c1/wal/3/3", false);
    let before = c.footers_read().len();
    let states = c.rebuild(&mut footers, &[A], &[7]).await.unwrap();
    assert_eq!(c.footers_read()[before..], ["c1/wal/3/3"]);
    let all: Vec<Sequenced> = (0..5).map(|n| seq(7, n, n)).collect();
    assert_eq!(states[&(ProducerId(7), at(0))], state(&all));
}

#[tokio::test(start_paused = true)]
async fn a_producer_is_rebuilt_only_from_the_files_of_its_own_runs() {
    let c = Cluster::new();
    c.reserved(A, 1);
    c.reserved(B, 1);
    c.commit(A, 1, &[(0, seq(7, 0, 0)), (0, seq(8, 0, 0))], &[])
        .await;
    c.commit(B, 1, &[(0, seq(7, 1, 1)), (0, seq(8, 1, 1))], &[])
        .await;
    let states = c
        .rebuild_each(&mut Footers::default(), &[(7, &[A]), (8, &[A, B])])
        .await
        .unwrap();
    assert_eq!(states[&(ProducerId(7), at(0))], state(&[seq(7, 0, 0)]));
    assert_eq!(
        states[&(ProducerId(8), at(0))],
        state(&[seq(8, 0, 0), seq(8, 1, 1)])
    );
}

/// Producer 7's batch 0 is committed by run A, whose clock is `a_ahead_ms` ahead of the others,
/// and 100 ms later its batch 1 by run B. `after_ms` after A's commit, a broker on B's clock
/// rebuilds producer 7 from both runs. Returns the rebuilt state, the verdict on a retry of batch
/// 1, and the verdict on batch 2.
async fn rebuilt_near_the_edge(
    a_ahead_ms: u64,
    after_ms: u64,
) -> (ProducerState<()>, Verdict<()>, Verdict<()>) {
    let c = Cluster::with_clock_ahead(A, a_ahead_ms);
    c.reserved(A, 1);
    c.reserved(B, 1);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    sleep(Duration::from_millis(100)).await;
    c.commit(B, 1, &[(0, seq(7, 1, 1))], &[]).await;
    sleep(Duration::from_millis(after_ms - 100)).await;
    let states = c
        .rebuild(&mut Footers::default(), &[A, B], &[7])
        .await
        .unwrap();
    let rebuilt = states
        .get(&(ProducerId(7), at(0)))
        .cloned()
        .unwrap_or_default();
    let retry = rebuilt.verdict(&seq(7, 1, 1));
    let next = rebuilt.verdict(&seq(7, 2, 2));
    (rebuilt, retry, next)
}

#[tokio::test(start_paused = true)]
async fn with_clocks_in_step_a_file_older_than_5_minutes_is_left_out() {
    let (rebuilt, retry, next) = rebuilt_near_the_edge(0, 300_050).await;
    assert_eq!(rebuilt, state(&[seq(7, 1, 1)]));
    assert_eq!(retry, Verdict::Duplicate(None));
    assert_eq!(next, Verdict::Store);
}

#[tokio::test(start_paused = true)]
async fn with_clocks_apart_every_file_committed_after_the_first_recent_one_is_replayed() {
    // By B's clock, A's file is recent and B's own later file is older than 5 minutes. Leaving
    // B's file out would store a retry of batch 1 again and refuse batch 2.
    let (rebuilt, retry, next) = rebuilt_near_the_edge(400, 300_250).await;
    assert_eq!(rebuilt, state(&[seq(7, 0, 0), seq(7, 1, 1)]));
    assert_eq!(retry, Verdict::Duplicate(None));
    assert_eq!(next, Verdict::Store);
}

#[tokio::test(start_paused = true)]
async fn files_a_rebuild_found_old_are_read_again_when_a_later_rebuild_starts_before_them() {
    let c = Cluster::with_clock_ahead(A, 400);
    c.reserved(A, 1);
    c.reserved(B, 1);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    sleep(Duration::from_millis(100)).await;
    c.commit(B, 1, &[(0, seq(7, 1, 1)), (0, seq(8, 0, 0))], &[])
        .await;
    let mut footers = Footers::default();
    c.rebuild(&mut footers, &[B], &[8]).await.unwrap();
    sleep(Duration::from_millis(300_150)).await;
    let states = c.rebuild(&mut footers, &[B], &[8]).await.unwrap();
    assert!(states.is_empty(), "B's file is older than 5 minutes");
    let states = c.rebuild(&mut footers, &[A, B], &[7]).await.unwrap();
    assert_eq!(
        states[&(ProducerId(7), at(0))],
        state(&[seq(7, 0, 0), seq(7, 1, 1)])
    );
}

impl Cluster {
    /// Notes that `run` reserved file numbers up to `reserved` and that its files up to `collected`
    /// were collected: their objects are gone. The `w/` records of `left` are still there, as when
    /// the broker that deleted the objects ended before it deleted the records.
    async fn collected(&self, run: RunId, reserved: u64, collected: u64, left: &[u64]) {
        let files = Files::new(self.bucket.store(), self.bucket.parts(), "c1");
        for seq in 1..=collected {
            files.delete(FileName { run, seq }).await.unwrap();
            if !left.contains(&seq) {
                self.fake.delete(format!("w/{}/{seq}", run.0).as_bytes());
            }
        }
        let record = RunValue {
            reserved,
            collected,
            ..RunValue::default()
        };
        self.fake
            .put(format!("r/{}", run.0).as_bytes(), &record.encode_to_vec());
    }
}

#[tokio::test(start_paused = true)]
async fn the_walk_over_the_files_of_a_run_stops_at_the_last_one_collected() {
    let c = Cluster::new();
    for n in 1..=3 {
        let at_seq = i32::try_from(n).unwrap() - 1;
        c.commit(A, n, &[(0, seq(7, at_seq, at_seq))], &[]).await;
    }
    c.collected(A, 5, 2, &[2]).await;
    let states = c
        .rebuild(&mut Footers::default(), &[A], &[7])
        .await
        .unwrap();
    assert_eq!(states[&(ProducerId(7), at(0))], state(&[seq(7, 2, 2)]));
    assert_eq!(c.footers_read(), ["c1/wal/3/3"]);
    let read = c.fake.transact_reads().concat();
    assert_eq!(read, [&b"w/3/5"[..], b"w/3/4", b"w/3/3"]);
}

#[tokio::test(start_paused = true)]
async fn footers_read_before_their_files_were_collected_are_not_used_again() {
    let c = Cluster::new();
    c.reserved(A, 4);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    let mut footers = Footers::default();
    c.rebuild(&mut footers, &[A], &[7]).await.unwrap();
    // File 2 is never read here. A state of file 1 alone would refuse what follows file 2.
    c.commit(A, 2, &[(0, seq(7, 1, 1))], &[]).await;
    c.commit(A, 3, &[(0, seq(8, 0, 0))], &[]).await;
    c.collected(A, 4, 2, &[]).await;
    let states = c.rebuild(&mut footers, &[A], &[7, 8]).await.unwrap();
    assert_eq!(states.get(&(ProducerId(7), at(0))), None);
    assert_eq!(states[&(ProducerId(8), at(0))], state(&[seq(8, 0, 0)]));
}

#[tokio::test(start_paused = true)]
async fn the_walk_over_older_files_stops_at_the_last_one_collected_too() {
    // As in `with_clocks_apart_...`: A's file 1 is recent by its own clock, and B's files, all
    // committed after it, are older than 5 minutes.
    let c = Cluster::with_clock_ahead(A, 400);
    c.reserved(A, 1);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    sleep(Duration::from_millis(100)).await;
    for n in 1..=3 {
        let at_seq = i32::try_from(n).unwrap();
        c.commit(B, n, &[(0, seq(7, at_seq, at_seq))], &[]).await;
    }
    c.collected(B, 3, 1, &[1]).await;
    sleep(Duration::from_millis(300_150)).await;
    let states = c
        .rebuild(&mut Footers::default(), &[A, B], &[7])
        .await
        .unwrap();
    let left = [seq(7, 0, 0), seq(7, 2, 2), seq(7, 3, 3)];
    assert_eq!(states[&(ProducerId(7), at(0))], state(&left));
}

#[tokio::test(start_paused = true)]
async fn a_run_that_was_cleaned_up_has_no_files_left_to_rebuild_from() {
    let c = Cluster::new();
    c.reserved(A, 1);
    c.reserved(B, 1);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    let mut footers = Footers::default();
    c.rebuild(&mut footers, &[A], &[7]).await.unwrap();
    c.commit(B, 1, &[(0, seq(7, 5, 5))], &[]).await;
    c.collected(A, 1, 1, &[]).await;
    c.fake.delete(b"r/3");
    let states = c.rebuild(&mut footers, &[A, B], &[7]).await.unwrap();
    assert_eq!(states[&(ProducerId(7), at(0))], state(&[seq(7, 5, 5)]));
}

#[tokio::test(start_paused = true)]
async fn a_state_is_rebuilt_across_a_file_that_a_split_queued() {
    let c = Cluster::new();
    c.reserved(A, 2);
    c.commit(A, 1, &[(0, seq(7, 0, 0))], &[]).await;
    c.commit(A, 2, &[(0, seq(7, 1, 1))], &[]).await;
    let committed = c.fake.version(b"w/3/1");

    let compaction = Compaction::new(c.fake.kv(RETRY_FOR, counting()));
    let last = compaction.jobs().await.unwrap().last;
    let work = Work::Split {
        first: IngestSeq(1),
        last: IngestSeq(1),
        floor: Window(0),
        ceiling: Window(0),
    };
    let planned = compaction.plan(last, work, NodeId(0), 30_000, &[]);
    let job = planned.await.unwrap().unwrap();
    let job = compaction.done(&job).await.unwrap().unwrap();
    let file = FileName { run: A, seq: 1 };
    let queued = [file];
    let finished = compaction.finish_split(&job, &queued, 600_000, &[], Window(0));
    assert!(finished.await.unwrap());
    assert_eq!(c.fake.keys(b"gc/3/").len(), 1, "the file is queued");
    assert_eq!(c.fake.version(b"w/3/1"), committed);

    let states = c
        .rebuild(&mut Footers::default(), &[A], &[7])
        .await
        .unwrap();
    let rebuilt = state(&[seq(7, 0, 0), seq(7, 1, 1)]);
    assert_eq!(states[&(ProducerId(7), at(0))], rebuilt);
}
