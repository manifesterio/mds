//! A partition that changes its lane: the change is pinned to a file record, so a split writes its
//! records to the same lanes whenever it runs.
use crate::compaction::workers::split::entries;
use crate::compaction::{MIB, Setup, at, batch, lane_name, plan_when_due};
use mds_kafka_broker_core::configs::ConfigOverrides;
use mds_kafka_broker_core::ids::{TopicName, TopicPartition};
use mds_kafka_broker_core::lanes::{Knobs, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::values::{JobState, LaneValue};
use prost::Message as _;
use std::time::Duration;
use tokio::time::{Instant, sleep, sleep_until};

fn objects(setup: &Setup, partition: TopicPartition) -> Vec<String> {
    let found = entries(setup, partition).into_iter();
    found.map(|(_, entry)| entry.object).collect()
}

async fn retain_for(setup: &Setup, ms: u64) {
    let name = TopicName::parse("orders").unwrap();
    let change = |_: &_| {
        let entry = ("retention.ms".to_owned(), ms.to_string());
        ConfigOverrides::from_entries([entry])
    };
    let altered = setup.catalog.alter_configs(&name, change, false).await;
    altered.unwrap();
}

#[tokio::test(start_paused = true)]
async fn a_rate_change_lands_at_the_first_file_of_its_window_in_the_middle_of_a_split() {
    let started = Instant::now();
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    // From 1000 bytes a split a partition is fast: 2000 in a window of 8 s.
    let knobs = Knobs {
        window: Duration::from_secs(8),
        fast_slice_bytes: 1000,
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    for (second, len) in [(0, 200), (8, 5000)] {
        sleep_until(started + Duration::from_secs(second)).await;
        setup.commit(&[(partition, 1, batch(1, len))]).await;
        plan_when_due(&compactor, &mut planner).await;
        compactor.work().await.unwrap();
        compactor.plan(&mut planner).await.unwrap();
    }
    // One more file of that window and the first of the next, in one split.
    setup.commit(&[(partition, 1, batch(1, 200))]).await;
    sleep(Duration::from_secs(4)).await;
    setup.commit(&[(partition, 1, batch(1, 200))]).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();

    let slow = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let fast = lane_name(RetentionClass::B, RateClass::Fast, partition);
    // Job 3 is the closeout of window 0, planned once the watermark was in window 1.
    let expected = [
        format!("ln/{slow}/0/1/0"),
        format!("ln/{slow}/1/2/0"),
        format!("ln/{slow}/1/4/0"),
        format!("ln/{fast}/2/4/0"),
    ];
    assert_eq!(objects(&setup, partition), expected);
    let record = setup.lane(partition);
    assert_eq!((record.lane, record.before, record.since), (fast, slow, 4));
}

#[tokio::test(start_paused = true)]
async fn a_split_replaced_after_a_lane_change_writes_where_the_first_attempt_would_have() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
    plan_when_due(&compactor, &mut planner).await;
    retain_for(&setup, 86_400_000).await;
    setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
    plan_when_due(&compactor, &mut planner).await;

    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    compactor.plan(&mut planner).await.unwrap();
    let ids: Vec<u64> = setup.jobs().await.iter().map(|job| job.id.0).collect();
    assert_eq!(ids, [3, 4], "both were replaced");
    compactor.work().await.unwrap();
    compactor.work().await.unwrap();

    let old = lane_name(RetentionClass::B, RateClass::Fast, partition);
    let new = lane_name(RetentionClass::A, RateClass::Fast, partition);
    let expected = [format!("ln/{old}/0/3/0"), format!("ln/{new}/0/4/0")];
    assert_eq!(objects(&setup, partition), expected);
}

#[tokio::test(start_paused = true)]
async fn a_second_change_of_lane_waits_while_an_older_split_is_open() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    let lane = |class| lane_name(class, RateClass::Fast, partition);
    setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
    plan_when_due(&compactor, &mut planner).await;
    for ms in [86_400_000, 2_592_000_000] {
        retain_for(&setup, ms).await;
        setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
        plan_when_due(&compactor, &mut planner).await;
    }
    assert_eq!(setup.jobs().await.len(), 3);
    assert_eq!(setup.lane(partition).lane, lane(RetentionClass::A));

    // The split of the first file, which starts before the record the lane is pinned to.
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    setup.commit(&[(partition, 1, batch(1, 2 * MIB))]).await;
    plan_when_due(&compactor, &mut planner).await;
    let record = setup.lane(partition);
    let expected = (lane(RetentionClass::C), lane(RetentionClass::A), 4);
    assert_eq!((record.lane, record.before, record.since), expected);
}

#[tokio::test(start_paused = true)]
async fn a_split_is_cut_by_the_lane_changes_that_its_plan_writes() {
    let mut setup = Setup::start();
    let day = [("retention.ms", "86400000")];
    let orders = setup.topic("orders", 300, &day).await;
    // Every partition has a lane of the class the topic had before.
    for partition in 0..300 {
        let partition = at(orders, partition);
        let value = LaneValue {
            lane: lane_name(RetentionClass::B, RateClass::Slow, partition),
            rate: 7,
            ..LaneValue::default()
        };
        let key = format!("la/{}/{}", orders.0, partition.partition);
        setup.fake.put(key.as_bytes(), &value.encode_to_vec());
    }
    let batches: Vec<_> = (0..300)
        .map(|partition| (at(orders, partition), 1, batch(1, 200)))
        .collect();
    // Windows of 8 s, long enough that so few bytes leave every partition slow.
    for _ in 0..20 {
        setup.commit(&batches).await;
        sleep(Duration::from_secs(8)).await;
    }
    let knobs = Knobs {
        window: Duration::from_secs(8),
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    plan_when_due(&compactor, &mut Planner::default()).await;
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    let outputs = job.outputs.len();
    assert!(outputs <= 120, "{outputs} outputs");
    assert_eq!(job.state, JobState::Done);
}
