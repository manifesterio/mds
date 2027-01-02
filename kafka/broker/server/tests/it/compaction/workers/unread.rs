//! A level-0 file that a split cannot read, or whose bytes do not fit its record.
use super::split::entries;
use crate::compaction::{Setup, at, batch, lane_name, plan_when_due};
use bytes::Bytes;
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::keys::dead_file_at;
use mds_kafka_broker_storage::values::{EntryValue, JobState};
use object_store::path::Path;
use object_store::{ObjectStore as _, PutMode, PutPayload};
use std::time::Duration;
use tokio::time::{Instant, sleep, timeout, timeout_at};

#[tokio::test(start_paused = true)]
async fn a_file_that_cannot_be_read_is_tried_three_times_and_indexed_where_it_lies() {
    let recorder = crate::common::recorder();
    let _guard = metrics::set_default_local_recorder(&recorder.0);
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    // The bytes of this one are not a batch.
    let torn = Bytes::from_static(&[7; 100]);
    setup.commit(&[(partition, 30, torn)]).await;
    setup.commit(&[(partition, 20, batch(20, 500))]).await;
    setup.commit(&[(partition, 5, batch(5, 300))]).await;
    setup.delete(3).await;

    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    assert_eq!(
        setup.jobs().await[0].unread,
        [(IngestSeq(2), 3), (IngestSeq(3), 3)]
    );
    for name in ["c1/wal/42/2", "c1/wal/42/3"] {
        let reads = setup.bucket.reads();
        let reads = reads.iter().filter(|(read, _)| read == name);
        assert_eq!(reads.count(), 3, "{name}");
    }
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let left = |object: &str, len, records, base| EntryValue {
        object: object.to_owned(),
        len,
        records,
        base: Some(base),
        left_in_lane: Some(lane.clone()),
        // Not known, so that no search by time skips it.
        max_timestamp_ms: i64::MAX,
        ..EntryValue::default()
    };
    let found = entries(&setup, partition);
    let ends: Vec<u64> = found.iter().map(|&(end, _)| end).collect();
    // The offsets of the two files that were read do not follow on, so each is a range.
    assert_eq!(ends, [10, 40, 60, 65]);
    assert_eq!(found[1].1, left("wal/42/2", 100, 30, 10));
    assert_eq!(found[2].1, left("wal/42/3", 500, 20, 40));
    assert_eq!((found[0].1.base, found[3].1.base), (Some(0), Some(60)));

    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(
        setup.compaction.jobs().await.unwrap().watermark,
        IngestSeq(4)
    );
    let queued = setup.fake.keys(b"gc/42/");
    let queued: Vec<u64> = queued
        .iter()
        .map(|key| dead_file_at(key).unwrap().file.seq)
        .collect();
    assert_eq!(queued, [1, 4]);
    let counted = crate::common::value(&recorder.1, "kafka_files_left_in_place_total");
    assert!((counted - 2.0).abs() < f64::EPSILON, "counted {counted}");
}

#[tokio::test(start_paused = true)]
async fn a_file_that_is_there_at_the_third_attempt_is_split() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    let stored = setup.delete(1).await;
    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;

    let started = Instant::now();
    let back = async {
        sleep(Duration::from_secs(20)).await;
        let (name, payload) = (Path::from("c1/wal/42/1"), PutPayload::from(stored));
        let put = setup.bucket.store();
        let put = put.put_opts(&name, payload, PutMode::Create.into()).await;
        put.unwrap();
    };
    let (worked, ()) = tokio::join!(compactor.work(), back);
    worked.unwrap();
    assert_eq!(started.elapsed().as_secs(), 35);
    assert_eq!(setup.jobs().await[0].unread, [(IngestSeq(1), 2)]);
    let found = entries(&setup, partition);
    assert_eq!(found.len(), 1);
    assert_eq!(found[0].1.left_in_lane, None);
    assert_eq!(setup.bucket.reads().len(), 3);
}

/// Splits the one file of `setup` while another broker plans every second, and expects three
/// attempts, 5 s and 30 s apart, and then the file left in place by the broker that held the job
/// from the start.
async fn given_up_at_the_third_attempt(setup: Setup, partition: TopicPartition) {
    setup.alive(&[0, 5]);
    let compactor = setup.compactor(0, Knobs::default());
    let other = setup.compactor(5, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&other, &mut planner).await;

    let planning = async {
        loop {
            sleep(Duration::from_secs(1)).await;
            other.plan(&mut planner).await.unwrap();
        }
    };
    let splitting = async {
        let started = Instant::now();
        let mut work = std::pin::pin!(compactor.work());
        for (until_ms, attempts) in [(4_900, 1), (5_100, 2), (34_900, 2)] {
            let until = started + Duration::from_millis(until_ms);
            let waited = timeout_at(until, &mut work).await;
            assert!(waited.is_err(), "left in place before {until_ms} ms");
            assert_eq!(setup.jobs().await[0].unread, [(IngestSeq(1), attempts)]);
        }
        work.await.unwrap();
        started.elapsed()
    };
    let took = tokio::select! {
        took = splitting => took,
        () = planning => unreachable!("the planner plans for ever"),
    };
    assert_eq!(took.as_secs(), 35);
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.lease.node, job.lease.epoch), (NodeId(0), 0));
    assert!(job.lease.until_ms > setup.fake.wall().now_ms(), "{job:?}");
    assert_eq!(job.unread, [(IngestSeq(1), 3)]);
    assert_eq!(entries(&setup, partition)[0].1.object, "wal/42/1");
}

#[tokio::test(start_paused = true)]
async fn a_file_that_is_not_there_is_given_up_at_the_third_attempt() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    setup.delete(1).await;
    given_up_at_the_third_attempt(setup, partition).await;
}

#[tokio::test(start_paused = true)]
async fn a_file_whose_bytes_are_not_batches_is_given_up_at_the_third_attempt() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let torn = Bytes::from_static(&[7; 100]);
    setup.commit(&[(partition, 30, torn)]).await;
    given_up_at_the_third_attempt(setup, partition).await;
}

#[tokio::test(start_paused = true)]
async fn while_s3_does_not_answer_nothing_is_counted_and_the_split_reads_again() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    setup.alive(&[0, 5]);
    let compactor = setup.compactor(0, Knobs::default());
    let other = setup.compactor(5, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&other, &mut planner).await;
    setup.bucket.unreadable(true);

    let planning = async {
        loop {
            sleep(Duration::from_secs(1)).await;
            other.plan(&mut planner).await.unwrap();
        }
    };
    let splitting = async {
        let started = Instant::now();
        let mut work = std::pin::pin!(compactor.work());
        let waited = timeout(Duration::from_secs(299), &mut work).await;
        assert!(waited.is_err(), "ended while S3 did not answer");
        let job = setup.jobs().await.remove(0);
        assert_eq!((job.lease.node, job.lease.epoch), (NodeId(0), 0));
        assert!(job.lease.until_ms > setup.fake.wall().now_ms(), "{job:?}");
        assert_eq!(job.unread, []);
        setup.bucket.unreadable(false);
        work.await.unwrap();
        started.elapsed()
    };
    let took = tokio::select! {
        took = splitting => took,
        () = planning => unreachable!("the planner plans for ever"),
    };
    assert_eq!(took.as_secs(), 300);
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.state, job.unread.len()), (JobState::Done, 0));
    assert_eq!(entries(&setup, partition)[0].1.left_in_lane, None);
    // One read every 30 s.
    assert_eq!(setup.bucket.reads().len(), 11);
}

#[tokio::test(start_paused = true)]
async fn a_file_with_fewer_records_than_its_record_says_is_left_in_place() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(9, 300))]).await;
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].unread, [(IngestSeq(1), 3)]);
    assert_eq!(entries(&setup, partition)[0].1.object, "wal/42/1");
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(
        setup.compaction.jobs().await.unwrap().watermark,
        IngestSeq(1)
    );
    assert_eq!(setup.fake.keys(b"gc/"), Vec::<Vec<u8>>::new());
}
