//! What a plan does once a window has closed, and what a broker does with the jobs it holds:
//! the window of a quiet cluster, one closeout a broker and one seal at a time, and the jobs
//! that wait behind another.
use crate::compaction::workers::split::entries;
use crate::compaction::{Setup, WINDOW, at, batch, each_file, fast};
use mds_kafka_broker_core::ids::{NodeId, TopicPartition};
use mds_kafka_broker_core::lanes::{JobId, Knobs, Window};
use mds_kafka_broker_server::compaction::Planner;
use mds_kafka_broker_storage::compaction::Work;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::values::{JobState, LaneWindowState, encode_counter};
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// What each job is, on which lane-window, and who holds it: `closeout bs0/0 @5`.
pub async fn held(setup: &Setup) -> Vec<String> {
    let jobs = setup.jobs().await;
    let shown = jobs.iter().map(|job| {
        let (kind, on) = match job.work {
            Work::Split { first, .. } => ("split", format!("{}", first.0)),
            Work::Closeout { lane, window } => ("closeout", format!("{lane}/{}", window.0)),
            Work::Seal { lane, window } => ("seal", format!("{lane}/{}", window.0)),
        };
        format!("{} {kind} {on} @{}", job.id.0, job.lease.node.0)
    });
    shown.collect()
}

fn window_of_watermark(setup: &Setup) -> Option<Vec<u8>> {
    setup.fake.value(b"pl/w")
}

#[tokio::test(start_paused = true)]
async fn the_last_window_of_a_quiet_cluster_closes_by_the_planners_clock_and_is_sealed() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    let batches = [(partition, 10, batch(10, 300))];
    setup.split(&compactor, &mut planner, &batches).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(window_of_watermark(&setup), Some(encode_counter(0)));

    // The last second of the window, by this clock.
    sleep(Duration::from_secs(298)).await;
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.submits().len(), before, "the window is open");
    sleep(Duration::from_secs(1)).await;
    compactor.plan(&mut planner).await.unwrap();
    let created = [
        vec!["put pl/wm", "check jobs", "put pl/w"],
        vec!["put jobs", "check pl/wm", "put jb/2", "put lw/bf0/0"],
    ];
    assert_eq!(setup.submits_after(before), created);
    assert_eq!(window_of_watermark(&setup), Some(encode_counter(1)));
    compactor.work().await.unwrap();
    let sealed = i32::from(LaneWindowState::Sealed);
    assert_eq!(setup.lane_window("bf0", 0).state, sealed);
    assert_eq!(entries(&setup, partition).len(), 1);

    // Once a window, and not again in it.
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.submits().len(), before);
    sleep(2 * WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    let raise = ["put pl/wm", "check jobs", "put pl/w"];
    assert_eq!(setup.submits_after(before), [raise]);
    assert_eq!(window_of_watermark(&setup), Some(encode_counter(3)));
    // A file that comes now counts in no window before that one.
    setup.split(&compactor, &mut planner, &batches).await;
    assert_eq!(entries(&setup, partition)[1].1.object, "ln/bf0/3/3/0");
}

#[tokio::test(start_paused = true)]
async fn the_window_is_not_raised_while_a_file_waits_for_its_split_or_a_split_is_open() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    // A split is planned once its oldest file has waited 6 minutes.
    let knobs = Knobs {
        split_delay: Duration::from_mins(6),
        ..Knobs::default()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(held(&setup).await, Vec::<String>::new());
    assert_eq!(window_of_watermark(&setup), None, "a file waits");

    sleep(Duration::from_mins(1)).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(held(&setup).await, ["1 split 1 @0"]);
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(window_of_watermark(&setup), None, "a split is open");

    // Once it is finished, in the window of its file, the window moves on to the clock's.
    compactor.work().await.unwrap();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(window_of_watermark(&setup), Some(encode_counter(2)));
    let lane = setup.lane(partition).lane;
    assert_eq!(held(&setup).await, [format!("2 closeout {lane}/0 @0")]);
}

#[tokio::test(start_paused = true)]
async fn a_lane_window_that_another_planners_finish_opened_is_sealed_by_this_one() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let (first, second) = (setup.compactor(0, fast()), setup.compactor(0, fast()));
    let (mut mine, mut others) = (Planner::default(), Planner::default());
    first.plan(&mut mine).await.unwrap();
    let batches = [(partition, 10, batch(10, 300))];
    setup.split(&second, &mut others, &batches).await;
    second.plan(&mut others).await.unwrap();
    assert_eq!(setup.fake.keys(b"lo/").len(), 1);

    sleep(WINDOW).await;
    first.plan(&mut mine).await.unwrap();
    assert_eq!(held(&setup).await, ["2 seal bf0/0 @0"]);
    first.work().await.unwrap();
    let sealed = i32::from(LaneWindowState::Sealed);
    assert_eq!(setup.lane_window("bf0", 0).state, sealed);
    assert_eq!(setup.fake.keys(b"lo/"), Vec::<Vec<u8>>::new());
}

#[tokio::test(start_paused = true)]
async fn a_job_that_waits_behind_another_on_a_live_broker_is_not_replaced() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    // Compaction may use a quarter of the NIC: 10,000 bytes a second, each way, so a split of
    // 100 KB takes 20 s.
    let knobs = Knobs {
        nic_bytes_per_sec: 40_000,
        ..each_file()
    };
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    for _ in 0..3 {
        let batches = [(at(orders, 0), 1, batch(1, 100_000))];
        setup.commit(&batches).await;
        compactor.plan(&mut planner).await.unwrap();
    }
    assert_eq!(held(&setup).await.len(), 3);

    let planning = async {
        loop {
            sleep(Duration::from_secs(1)).await;
            compactor.plan(&mut planner).await.unwrap();
        }
    };
    let working = async {
        // The third waits 40 s for the two before it, longer than a lease.
        for _ in 0..3 {
            compactor.work().await.unwrap();
        }
        sleep(Duration::from_secs(2)).await;
    };
    tokio::select! {
        () = working => {}
        () = planning => unreachable!("the planner plans for ever"),
    }
    assert_eq!(setup.fake.value(b"jobs"), Some(encode_counter(3)));
    assert_eq!(setup.fake.value(b"pl/wm"), Some(encode_counter(3)));
    assert_eq!(held(&setup).await, Vec::<String>::new());
}

/// A topic of each of three retention classes, each with a slow partition 0 and a fast
/// partition 1, with one file of them all split and its window closed by the clock.
pub async fn six_lane_windows(setup: &mut Setup, knobs: &Knobs) -> Vec<TopicPartition> {
    let month = [("retention.ms", "2592000000")];
    let day = [("retention.ms", "86400000")];
    let topics: [(&str, &[(&str, &str)]); 3] = [("a", &day), ("b", &[]), ("c", &month)];
    let mut batches = Vec::new();
    for (name, configs) in topics {
        let topic = setup.topic(name, 2, configs).await;
        batches.push((at(topic, 0), 1, batch(1, 300)));
        batches.push((at(topic, 1), 1, batch(1, 2_000)));
    }
    let compactor = setup.compactor(0, knobs.clone());
    let mut planner = Planner::default();
    setup.split(&compactor, &mut planner, &batches).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.fake.keys(b"lo/").len(), 6);
    sleep(WINDOW).await;
    batches.iter().map(|&(at, ..)| at).collect()
}

/// One lane of each kind in a class, and a partition is fast from 1,000 bytes a split.
pub fn one_lane_each() -> Knobs {
    Knobs {
        fast_slice_bytes: 1_000,
        fast_lanes: 1,
        slow_lanes: 1,
        ..each_file()
    }
}

#[tokio::test(start_paused = true)]
async fn each_broker_gets_one_closeout_and_the_planners_node_one_seal_at_a_time() {
    let mut setup = Setup::start();
    let knobs = one_lane_each();
    six_lane_windows(&mut setup, &knobs).await;
    setup.alive(&[0, 5]);
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();

    compactor.plan(&mut planner).await.unwrap();
    let first = ["2 closeout as0/0 @0", "3 seal af0/0 @0"];
    assert_eq!(held(&setup).await, first);
    compactor.plan(&mut planner).await.unwrap();
    let second = [first[0], first[1], "4 closeout bs0/0 @5"];
    assert_eq!(held(&setup).await, second);
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(held(&setup).await, second, "each broker holds a closeout");

    // The oldest of its jobs first. Once the closeout is finished, its broker gets the next.
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    compactor.plan(&mut planner).await.unwrap();
    let third = [first[1], second[2], "5 closeout cs0/0 @0"];
    assert_eq!(held(&setup).await, third);
    let merged = i32::from(LaneWindowState::Merged);
    assert_eq!(setup.lane_window("as0", 0).state, merged);

    // Once the seal has ended, the next one: the slow lane's window that is merged.
    compactor.work().await.unwrap();
    assert_eq!(held(&setup).await, third[1..]);
    compactor.plan(&mut planner).await.unwrap();
    let fourth = [third[1], third[2], "6 seal as0/0 @0"];
    assert_eq!(held(&setup).await, fourth);
}

#[tokio::test(start_paused = true)]
async fn a_split_a_closeout_and_a_seal_planned_in_one_plan_do_not_abort_each_other() {
    let mut setup = Setup::start();
    let knobs = one_lane_each();
    let partitions = six_lane_windows(&mut setup, &knobs).await;
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    // A file of the next window is split, and one more waits for its split.
    let batches = [(partitions[0], 1, batch(1, 300))];
    setup.split(&compactor, &mut planner, &batches).await;
    assert_eq!(held(&setup).await, ["2 split 2 @0"], "no window has closed");
    setup.commit(&batches).await;
    let before = setup.fake.submits().len();
    compactor.plan(&mut planner).await.unwrap();
    // The finish of the first split, which closes window 0, and then the three.
    let jobs = ["3 split 3 @0", "4 closeout as0/0 @0", "5 seal af0/0 @0"];
    assert_eq!(held(&setup).await, jobs);
    let submits = setup.submits_after(before);
    assert_eq!(submits.len(), 5);
    // Right after the finish, the record of the file that was split is deleted, and no other.
    assert_eq!(
        submits[1],
        [format!("delete i/{:020}", setup.committed - 1)]
    );
    assert_eq!(setup.jobs().await[2].id, JobId(5));
    assert_eq!(setup.jobs().await[1].work, closeout("as0"));

    // A broker runs a split first, and then the oldest of its other jobs.
    let states = || async {
        let jobs = setup.jobs().await;
        jobs.iter().map(|job| job.state).collect::<Vec<_>>()
    };
    let (reserved, done) = (JobState::Reserved, JobState::Done);
    compactor.work().await.unwrap();
    assert_eq!(states().await, [done, reserved, reserved]);
    compactor.work().await.unwrap();
    assert_eq!(states().await, [done, done, reserved]);
    compactor.work().await.unwrap();
    assert_eq!(held(&setup).await, jobs[..2]);
}

fn closeout(lane: &str) -> Work {
    Work::Closeout {
        lane: lane.parse().unwrap(),
        window: Window(0),
    }
}

#[tokio::test(start_paused = true)]
async fn a_plan_fails_and_lists_nothing_when_a_split_wrote_into_a_window_that_has_closed() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    let batches = [(at(orders, 0), 10, batch(10, 300))];
    setup.split(&compactor, &mut planner, &batches).await;
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    // As if the window had been moved past the split's file while it was open.
    setup.fake.put(b"pl/w", &encode_counter(1));
    let failed = compactor.plan(&mut planner).await;
    let Err(StoreError::Corrupt { .. }) = failed else {
        panic!("expected the finish to be refused, got {failed:?}");
    };
    assert_eq!(setup.fake.keys(b"lw/"), Vec::<Vec<u8>>::new());
    assert_eq!(setup.fake.keys(b"gc/"), Vec::<Vec<u8>>::new());
    assert_eq!(setup.fake.value(b"pl/wm"), None);
    assert_eq!(setup.jobs().await[0].lease.node, NodeId(0));
}

#[tokio::test(start_paused = true)]
async fn a_job_that_waits_while_another_runs_for_longer_than_a_lease_is_renewed() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    for _ in 0..2 {
        let batches = [(at(orders, 0), 1, batch(1, 200))];
        setup.commit(&batches).await;
        compactor.plan(&mut planner).await.unwrap();
    }
    let both = ["1 split 1 @0", "2 split 2 @0"];
    assert_eq!(held(&setup).await, both);
    // S3 does not answer, so the first split waits and reads again, for longer than a lease.
    setup.bucket.unreadable(true);
    let planning = async {
        loop {
            sleep(Duration::from_secs(1)).await;
            compactor.plan(&mut planner).await.unwrap();
        }
    };
    let working = async {
        let mut work = std::pin::pin!(compactor.work());
        let waited = timeout(Duration::from_secs(100), &mut work).await;
        assert!(waited.is_err(), "ended while S3 did not answer: {waited:?}");
        assert_eq!(held(&setup).await, both, "the waiting one is replaced");
        setup.bucket.unreadable(false);
        work.await.unwrap();
    };
    tokio::select! {
        () = working => {}
        () = planning => unreachable!("the planner plans for ever"),
    }
    assert_eq!(setup.fake.value(b"jobs"), Some(encode_counter(2)));
    let waiting = setup.jobs().await.pop().unwrap();
    assert_eq!((waiting.id, waiting.lease.node), (JobId(2), NodeId(0)));
    assert_eq!(waiting.state, JobState::Reserved);
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_holds_a_split_and_a_closeout_runs_the_split_and_renews_the_closeout() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    let batches = [(partition, 10, batch(10, 300))];
    setup.split(&compactor, &mut planner, &batches).await;
    compactor.plan(&mut planner).await.unwrap();
    // The window closes by the clock and its closeout is planned, and then a file comes.
    sleep(WINDOW).await;
    compactor.plan(&mut planner).await.unwrap();
    setup.commit(&batches).await;
    compactor.plan(&mut planner).await.unwrap();
    let lane = setup.lane(partition).lane;
    let both = [format!("2 closeout {lane}/0 @0"), "3 split 2 @0".to_owned()];
    assert_eq!(held(&setup).await, both);
    let leased = setup.jobs().await[0].lease.until_ms;

    sleep(Duration::from_secs(20)).await;
    let before = setup.fake.submits().len();
    compactor.work().await.unwrap();
    // The closeout, which waits, is renewed before the split starts.
    assert_eq!(setup.submits_after(before)[0], ["put jb/2"]);
    let jobs = setup.jobs().await;
    let states: Vec<_> = jobs.iter().map(|job| job.state).collect();
    assert_eq!(states, [JobState::Reserved, JobState::Done]);
    assert_eq!(jobs[0].lease.until_ms, leased + 20_000);
    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
    assert_eq!(entries(&setup, partition).len(), 2);
}
