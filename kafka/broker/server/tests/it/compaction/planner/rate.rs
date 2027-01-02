//! A partition's rate class at a window's start, by its bytes in the window that closed.
use crate::compaction::{MIB, Setup, at, lane_name, plan_when_due};
use mds_kafka_broker_core::ids::TopicPartition;
use mds_kafka_broker_core::lanes::{Knobs, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::values::LaneValue;
use prost::Message as _;
use std::time::Duration;
use tokio::time::{Instant, sleep_until};

/// 75 MiB, from which a slow partition is fast after a window.
const FAST: usize = 75 * MIB;

#[track_caller]
fn assert_lane(setup: &Setup, partition: TopicPartition, rate: RateClass) {
    let lane = setup.lane(partition).lane;
    assert_eq!(lane, lane_name(RetentionClass::B, rate, partition));
}

#[tokio::test(start_paused = true)]
async fn a_partition_changes_its_rate_class_by_a_window_the_planner_saw_whole() {
    let started = Instant::now();
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 3, &[]).await;
    let [slow, half, under] = [0, 1, 2].map(|partition| at(orders, partition));
    for (partition, rate) in [
        (slow, RateClass::Slow),
        (half, RateClass::Fast),
        (under, RateClass::Fast),
    ] {
        let value = LaneValue {
            lane: lane_name(RetentionClass::B, rate, partition),
            rate: 7,
            ..LaneValue::default()
        };
        let key = format!("la/{}/{}", orders.0, partition.partition);
        setup.fake.put(key.as_bytes(), &value.encode_to_vec());
    }
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    // Window 0, which the planner does not know it saw whole.
    setup.record(&[(slow, 1, FAST), (half, 1, 1), (under, 1, 1)]);
    plan_when_due(&compactor, &mut planner).await;

    sleep_until(started + Duration::from_secs(300)).await;
    setup.record(&[
        (slow, 1, FAST),
        (half, 1, FAST / 2),
        (under, 1, FAST / 2 - 1),
    ]);
    plan_when_due(&compactor, &mut planner).await;
    assert_lane(&setup, slow, RateClass::Slow);
    assert_lane(&setup, half, RateClass::Fast);
    assert_lane(&setup, under, RateClass::Fast);

    sleep_until(started + Duration::from_secs(600)).await;
    setup.record(&[(slow, 1, 1)]);
    // The window closes here, and the next split is not due.
    compactor.plan(&mut planner).await.unwrap();
    assert_lane(&setup, slow, RateClass::Slow);
    plan_when_due(&compactor, &mut planner).await;
    assert_lane(&setup, slow, RateClass::Fast);
    assert_lane(&setup, half, RateClass::Fast);
    assert_lane(&setup, under, RateClass::Slow);
    assert_eq!(setup.lane(slow).rate, 262_144);
    assert_eq!(setup.lane(half).rate, 7, "its class is the same");
    assert_eq!(setup.lane(under).rate, 131_071);
}
