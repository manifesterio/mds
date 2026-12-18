//! Producers rebuilt from the footers of the files their owners committed in the last 5 minutes:
//! in the order of their commits, without the batches refused, and each footer read once.
use crate::common::{Bucket, Fake, counting};
use bytes::Bytes;
use mds_kafka_broker_core::batch::{CheckedBatch, Sequenced};
use mds_kafka_broker_core::ids::{FileName, ProducerId, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_core::producer::ProducerState;
use mds_kafka_broker_storage::files::{FileBody, Files};
use mds_kafka_broker_storage::owners::Owners;
use mds_kafka_broker_storage::rebuild::{Footers, RebuildError, States};
use mds_kafka_broker_storage::values::{FileValue, RunValue};
use prost::Message as _;
use std::collections::BTreeSet;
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

/// A fake pulicat and a bucket with the committed files of runs.
struct Cluster {
    fake: Fake,
    bucket: Bucket,
    owners: Owners,
}

impl Cluster {
    fn new() -> Self {
        let (fake, bucket) = (Fake::default(), Bucket::default());
        let files = Files::new(bucket.store(), "c1");
        let owners = Owners::new(fake.kv(RETRY_FOR, counting()), files);
        Self {
            fake,
            bucket,
            owners,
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

    /// Puts file `seq` of `run` holding `batches`, and commits it now with the batches of its
    /// footer at the indexes `refused` left out.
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
        let files = Files::new(self.bucket.store(), "c1");
        files.put(name, &body).await.unwrap();
        let record = FileValue {
            bytes: u64::try_from(body.payload.content_length()).unwrap(),
            created_ms: self.fake.wall().now_ms(),
            dead_ms: None,
            refused: refused.to_vec(),
        };
        let key = format!("w/{}/{seq}", run.0);
        self.fake.put(key.as_bytes(), &record.encode_to_vec());
    }

    async fn rebuild(
        &self,
        footers: &mut Footers,
        runs: &[RunId],
        producers: &[i64],
    ) -> Result<States<()>, RebuildError> {
        let runs: BTreeSet<RunId> = runs.iter().copied().collect();
        let producers = producers.iter().map(|&p| ProducerId(p)).collect();
        footers.rebuild(&self.owners, &runs, &producers).await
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
