//! The next split: when it is due, which files it takes, who gets it, and the lanes it writes.
use crate::compaction::{MIB, SPLIT_DELAY, Setup, at, batch, lane_name, plan_when_due};
use mds_kafka_broker_core::ids::{IngestSeq, NodeId, TopicNum};
use mds_kafka_broker_core::lanes::{JobId, Knobs, RateClass, RetentionClass, Window};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::compaction::Work;
use mds_kafka_broker_storage::values::{JobState, encode_counter};
use pulicat_proto::v1::op;
use std::time::Duration;
use tokio::time::sleep;

/// A split of the records `first` to `last`.
fn split(first: u64, last: u64) -> Work {
    Work::Split {
        first: IngestSeq(first),
        last: IngestSeq(last),
        floor: Window(0),
        ceiling: Window(0),
    }
}

#[tokio::test(start_paused = true)]
async fn a_first_split_places_each_partition_by_its_first_slice_and_is_planned_once() {
    let mut setup = Setup::start();
    // The state before a first split of records 8701 to 8900, with `orders` as topic 17.
    setup.fake.put(b"topics", &encode_counter(16));
    setup.fake.put(b"pl/wm", &encode_counter(8700));
    setup.fake.put(b"jobs", &encode_counter(811));
    setup.committed = 8700;
    let orders = setup.topic("orders", 6, &[]).await;
    assert_eq!(orders, TopicNum(17));
    let (fast, edge, slow) = (at(orders, 3), at(orders, 4), at(orders, 5));
    for _ in 0..198 {
        setup.record(&[(fast, 60, 12 * MIB / 200)]);
    }
    setup.record(&[(edge, 1, MIB)]);
    setup.record(&[(slow, 1, MIB - 1)]);
    setup.record(&[(fast, 120, 12 * MIB - 198 * (12 * MIB / 200))]);
    setup.alive(&[3]);
    let compactor = setup.compactor(3, Knobs::default());
    let mut planner = Planner::default();

    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.jobs().await, [], "no file is 4 s old");

    sleep(SPLIT_DELAY).await;
    let other = setup.compactor(3, Knobs::default());
    let mut second = Planner::default();
    let both = tokio::join!(compactor.plan(&mut planner), other.plan(&mut second));
    both.0.unwrap();
    both.1.unwrap();

    let jobs = setup.jobs().await;
    let [job] = &jobs[..] else {
        panic!("expected one job, got {jobs:?}");
    };
    assert_eq!(job.id, JobId(812));
    assert_eq!(job.work, split(8701, 8901));
    assert_eq!((job.lease.node, job.lease.epoch), (NodeId(3), 0));
    assert_eq!(job.lease.until_ms, 5_000 + 30_000);
    assert_eq!(job.state, JobState::Reserved);
    let lane = setup.lane(fast);
    assert_eq!(
        lane.lane,
        lane_name(RetentionClass::B, RateClass::Fast, fast)
    );
    assert_eq!(lane.rate, 3_145_728);
    let lane = setup.lane(edge);
    assert_eq!(
        lane.lane,
        lane_name(RetentionClass::B, RateClass::Fast, edge)
    );
    let lane = setup.lane(slow);
    assert_eq!(
        lane.lane,
        lane_name(RetentionClass::B, RateClass::Slow, slow)
    );

    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.jobs().await.len(), 1, "every record is planned");
}

#[tokio::test(start_paused = true)]
async fn a_split_is_due_at_once_by_its_files_or_bytes_and_takes_no_more() {
    let knobs = [
        Knobs {
            split_files: 3,
            ..Knobs::default()
        },
        Knobs {
            split_bytes: 350,
            ..Knobs::default()
        },
    ];
    for knobs in knobs {
        let mut setup = Setup::start();
        let orders = setup.topic("orders", 1, &[]).await;
        for _ in 0..5 {
            setup.record(&[(at(orders, 0), 1, 100)]);
        }
        let compactor = setup.compactor(0, knobs);
        compactor.plan(&mut Planner::default()).await.unwrap();
        let works: Vec<Work> = setup.jobs().await.iter().map(|job| job.work).collect();
        assert_eq!(works, [split(1, 3)]);
    }
}

#[tokio::test(start_paused = true)]
async fn a_job_goes_to_the_broker_with_the_fewest_jobs_and_of_two_to_the_lowest() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.alive(&[5, 3]);
    let knobs = Knobs {
        split_files: 1,
        ..Knobs::default()
    };
    let compactor = setup.compactor(3, knobs);
    let mut planner = Planner::default();
    for _ in 0..3 {
        setup.record(&[(at(orders, 0), 1, 100)]);
        compactor.plan(&mut planner).await.unwrap();
    }
    let nodes: Vec<i32> = setup.jobs().await.iter().map(|j| j.lease.node.0).collect();
    assert_eq!(nodes, [3, 5, 3]);
}

#[tokio::test(start_paused = true)]
async fn a_topic_that_changes_its_class_gets_its_new_lane_with_the_next_split() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    setup.record(&[(partition, 1, 2 * MIB)]);
    plan_when_due(&compactor, &mut planner).await;
    let old = lane_name(RetentionClass::B, RateClass::Fast, partition);
    assert_eq!(setup.lane(partition).lane, old);

    let name = mds_kafka_broker_core::ids::TopicName::parse("orders").unwrap();
    let day = |_: &_| {
        let entry = ("retention.ms".to_owned(), "86400000".to_owned());
        mds_kafka_broker_core::configs::ConfigOverrides::from_entries([entry])
    };
    setup
        .catalog
        .alter_configs(&name, day, false)
        .await
        .unwrap();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.lane(partition).lane, old, "no split to write it with");

    setup.record(&[(partition, 1, 2 * MIB)]);
    plan_when_due(&compactor, &mut planner).await;
    let new = lane_name(RetentionClass::A, RateClass::Fast, partition);
    assert_eq!(setup.lane(partition).lane, new);
    assert_eq!(setup.lane(partition).rate, 524_288, "the rate is kept");
}

#[tokio::test(start_paused = true)]
async fn a_plan_waits_for_room_before_it_writes() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.record(&[(at(orders, 0), 1, 100)]);
    sleep(SPLIT_DELAY).await;
    let full = setup.gate.admit(MIB).await;
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    let mut plan = std::pin::pin!(compactor.plan(&mut planner));
    let waited = tokio::time::timeout(Duration::from_secs(60), &mut plan).await;
    assert!(waited.is_err(), "the plan ran");
    assert_eq!(setup.fake.keys(b"jb/"), Vec::<Vec<u8>>::new());
    assert_eq!(setup.fake.keys(b"la/"), Vec::<Vec<u8>>::new());
    drop(full);
    plan.await.unwrap();
    assert_eq!(setup.jobs().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_split_starts_after_what_is_planned_though_its_first_records_are_trimmed() {
    // No watermark and the oldest record 5001; records trimmed just after the watermark 2.
    for (watermark, last_trimmed) in [(None, 5000), (Some(2), 5)] {
        let mut setup = Setup::start();
        if let Some(watermark) = watermark {
            setup.fake.put(b"pl/wm", &encode_counter(watermark));
        }
        setup.committed = last_trimmed;
        let orders = setup.topic("orders", 1, &[]).await;
        setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
        let compactor = setup.compactor(0, Knobs::default());
        let mut planner = Planner::default();
        plan_when_due(&compactor, &mut planner).await;
        let first = watermark.unwrap_or(0) + 1;
        let works: Vec<Work> = setup.jobs().await.iter().map(|job| job.work).collect();
        assert_eq!(works, [split(first, last_trimmed + 1)]);
        compactor.work().await.unwrap();
        compactor.plan(&mut planner).await.unwrap();
        let finished = setup.compaction.jobs().await.unwrap().watermark;
        assert_eq!(finished, IngestSeq(last_trimmed + 1));
        assert_eq!(setup.jobs().await, []);
    }
}

#[tokio::test(start_paused = true)]
async fn jobs_whose_leases_end_together_are_spread_over_the_brokers() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.alive(&[9]);
    let knobs = Knobs {
        split_files: 1,
        ..Knobs::default()
    };
    let compactor = setup.compactor(9, knobs);
    let mut planner = Planner::default();
    for _ in 0..3 {
        setup.record(&[(at(orders, 0), 1, 100)]);
        compactor.plan(&mut planner).await.unwrap();
    }
    setup.alive(&[1, 2, 3]);
    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    compactor.plan(&mut planner).await.unwrap();
    let mut nodes: Vec<i32> = setup.jobs().await.iter().map(|j| j.lease.node.0).collect();
    nodes.sort_unstable();
    assert_eq!(nodes, [1, 2, 3]);
}

#[tokio::test(start_paused = true)]
async fn a_new_planner_counts_windows_on_from_that_of_the_last_split_file() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    // The last file split was in window 5; the broker of the next one has a slow clock.
    setup.fake.put(b"pl/w", &encode_counter(5));
    setup.commit(&[(partition, 1, batch(1, 200))]).await;
    let compactor = setup.compactor(0, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    assert_eq!(planner.window, Window(5));
    compactor.work().await.unwrap();
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let found = crate::compaction::workers::split::entries(&setup, partition);
    assert_eq!(found[0].1.object, format!("ln/{lane}/5/1/0"));
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.value(b"pl/w"), Some(encode_counter(5)));
    assert_eq!(setup.jobs().await, []);
}

#[tokio::test(start_paused = true)]
async fn the_window_of_a_finish_is_not_below_one_the_split_wrote_to() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let knobs = Knobs {
        window: Duration::from_secs(8),
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    // One split before, so that the planner counts from window 0.
    setup.commit(&[(partition, 1, batch(1, 200))]).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    for _ in 0..2 {
        setup.commit(&[(partition, 1, batch(1, 200))]).await;
    }
    // The broker of the first of these files is two windows of 8 s ahead.
    setup.committed_at(2, 17_000);
    sleep(Duration::from_secs(25)).await;
    plan_when_due(&compactor, &mut planner).await;
    compactor.work().await.unwrap();
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let found = crate::compaction::workers::split::entries(&setup, partition);
    assert_eq!(found[1].1.object, format!("ln/{lane}/2/2/0"));
    // As a trim before the finish does.
    setup.fake.delete(format!("i/{:020}", 2).as_bytes());
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    // The finish is the first Submit; the cluster is quiet then, and the plan moves the window
    // on to that of its clock.
    let finish = &setup.fake.submits()[before];
    let window = finish.iter().find_map(|op| match &op.op {
        Some(op::Op::Put(put)) if put.key == b"pl/w" => Some(put.value.clone()),
        _ => None,
    });
    assert_eq!(window, Some(encode_counter(2)));
    assert_eq!(setup.fake.value(b"pl/w"), Some(encode_counter(4)));
}

#[tokio::test(start_paused = true)]
async fn a_file_from_a_clock_hours_ahead_counts_in_the_window_of_the_planners_clock() {
    let recorder = crate::common::recorder();
    let _guard = metrics::set_default_local_recorder(&recorder.0);
    let ahead = || crate::common::value(&recorder.1, "kafka_window_ahead_ms");
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let knobs = Knobs {
        window: Duration::from_secs(8),
        ..Knobs::default()
    };
    sleep(Duration::from_secs(24)).await;
    for _ in 0..2 {
        setup.commit(&[(partition, 1, batch(1, 200))]).await;
    }
    setup.committed_at(1, 6 * 60 * 60 * 1000);
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    assert_eq!(planner.window, Window(3));
    compactor.work().await.unwrap();
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let found = crate::compaction::workers::split::entries(&setup, partition);
    let objects: Vec<&str> = found.iter().map(|(_, e)| e.object.as_str()).collect();
    assert_eq!(objects, [format!("ln/{lane}/3/1/0")]);
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.value(b"pl/w"), Some(encode_counter(3)));
    assert!(ahead().abs() < f64::EPSILON, "{}", ahead());

    // 6 hours of 8 s windows.
    setup.fake.put(b"pl/w", &encode_counter(2700));
    compactor.plan(&mut planner).await.unwrap();
    let expected = 2700 * 8000 - setup.fake.wall().now_ms();
    let expected = f64::from(u32::try_from(expected).unwrap());
    assert!((ahead() - expected).abs() < f64::EPSILON, "{}", ahead());
}
