//! A split touches no more lane-windows than one file can: 120 lanes in one window.
use crate::compaction::{Setup, at, batch, plan_when_due};
use mds_kafka_broker_core::ids::{IngestSeq, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, Lane, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::compaction::Work;
use mds_kafka_broker_storage::values::{JobState, encode_counter};
use std::time::Duration;
use tokio::time::sleep;

/// Windows of a second, and 24 slow lanes in each of the 5 classes, so that 120 lanes are
/// filled by partitions that are all slow.
fn knobs() -> Knobs {
    Knobs {
        window: Duration::from_secs(1),
        slow_lanes: 24,
        ..Knobs::default()
    }
}

/// A partition in each of the 120 slow lanes, over a topic of each retention class.
async fn one_in_each_lane(setup: &Setup) -> Vec<TopicPartition> {
    let classes: [(RetentionClass, &[(&str, &str)]); 5] = [
        (RetentionClass::A, &[("retention.ms", "86400000")]),
        (RetentionClass::B, &[]),
        (RetentionClass::C, &[("retention.ms", "2592000000")]),
        (RetentionClass::N, &[("retention.ms", "-1")]),
        (RetentionClass::K, &[("cleanup.policy", "compact")]),
    ];
    let mut found = Vec::new();
    for (n, (class, configs)) in classes.into_iter().enumerate() {
        let topic = setup.topic(&format!("t{n}"), 1000, configs).await;
        let lane = |p| Lane::of(class, RateClass::Slow, at(topic, p), &knobs()).number;
        found.extend((0..24).map(|number| {
            let partition = (0..1000).find(|&p| lane(p) == number).unwrap();
            at(topic, partition)
        }));
    }
    found
}

#[tokio::test(start_paused = true)]
async fn a_backlog_over_three_windows_is_split_120_lane_windows_at_a_time() {
    let mut setup = Setup::start();
    let lanes = one_in_each_lane(&setup).await;
    // Two files of 40 lanes in each of three windows: 240 lane-windows.
    for _ in 0..3 {
        for half in lanes[..80].chunks(40) {
            let slices: Vec<_> = half.iter().map(|&at| (at, 1, 100)).collect();
            setup.record(&slices);
        }
        sleep(Duration::from_secs(1)).await;
    }
    let compactor = setup.compactor(0, knobs());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.plan(&mut planner).await.unwrap();
    compactor.plan(&mut planner).await.unwrap();

    let splits: Vec<(IngestSeq, IngestSeq)> = setup
        .jobs()
        .await
        .iter()
        .map(|job| match job.work {
            Work::Split { first, last, .. } => (first, last),
            work => panic!("expected a split, got {work:?}"),
        })
        .collect();
    // The third file is the first of the second window, and still fits in the first split.
    let expected = [(1, 3), (4, 6)].map(|(first, last)| (IngestSeq(first), IngestSeq(last)));
    assert_eq!(splits, expected);
}

#[tokio::test(start_paused = true)]
async fn one_file_of_120_lane_windows_is_planned_reserved_and_finished() {
    let mut setup = Setup::start();
    let lanes = one_in_each_lane(&setup).await;
    let batches: Vec<_> = lanes.iter().map(|&at| (at, 1, batch(1, 200))).collect();
    setup.commit(&batches).await;
    let compactor = setup.compactor(0, knobs());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.state, job.outputs.len()), (JobState::Done, 120));
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.splits().await, []);
    assert_eq!(setup.fake.value(b"pl/wm"), Some(encode_counter(1)));
    assert_eq!(setup.fake.keys(b"lw/").len(), 120);
}
