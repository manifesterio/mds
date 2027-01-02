//! The loops of a run: every second a plan on the planner and a round of work on every broker,
//! and the turns that a broker's jobs take.
use super::removal::lane_step::seal;
use super::removal::retention::cluster;
use super::workers::split::entries;
use super::{Setup, WINDOW, at, batch, fast};
use crate::common::{Step, broker};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{IngestSeq, NodeId};
use mds_kafka_broker_server::compaction::{Compactor, JobError, Planner};
use mds_kafka_broker_storage::values::{JobState, LaneWindowState};
use std::time::Duration;
use tokio::time::sleep;
use tonic::Code;

/// Runs the loops of `compactor` for as long as `script` takes.
async fn during(compactor: &Compactor, script: impl Future<Output = ()>) {
    tokio::select! {
        () = compactor.run() => panic!("the loops ended"),
        () = script => {}
    }
}

async fn watermark(setup: &Setup) -> IngestSeq {
    setup.compaction.jobs().await.unwrap().watermark
}

#[tokio::test(start_paused = true)]
async fn the_planner_plans_within_a_second_and_its_worker_splits_in_the_round_after() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    let compactor = setup.compactor(0, fast());
    let script = async {
        sleep(Duration::from_millis(900)).await;
        assert_eq!(
            setup.jobs().await,
            [],
            "the first round is a second after the start"
        );
        sleep(Duration::from_millis(200)).await;
        let planned = setup.jobs().await;
        assert_eq!(planned.len(), 1, "{planned:?}");
        sleep(Duration::from_secs(1)).await;
        assert_eq!(setup.jobs().await[0].state, JobState::Done);
        assert_eq!(entries(&setup, partition).len(), 1);
        // The plan of the round after finishes it, and the record of the file goes.
        sleep(Duration::from_secs(1)).await;
        assert_eq!(watermark(&setup).await, IngestSeq(1));
        assert_eq!(
            (setup.jobs().await.len(), setup.fake.keys(b"i/").len()),
            (0, 0)
        );
    };
    during(&compactor, script).await;
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_is_not_the_planner_plans_nothing() {
    let mut setup = Setup::start();
    let both = LiveBrokers::new(vec![broker(0, None), broker(1, None)]);
    let planner = both.planner().unwrap().node_id.0;
    setup.alive(&[0, 1]);
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 10, batch(10, 300))]).await;
    let other = setup.compactor(1 - planner, fast());
    let before = setup.fake.submits().len();
    during(&other, sleep(Duration::from_secs(5))).await;
    assert_eq!(setup.jobs().await, []);
    assert_eq!(setup.fake.submits().len(), before, "it wrote nothing");

    // The planner, on the same tables, plans at its first round.
    let chosen = setup.compactor(planner, fast());
    during(&chosen, sleep(Duration::from_millis(1_100))).await;
    assert_eq!(setup.jobs().await.len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_round_that_fails_does_not_end_the_loops() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 10, batch(10, 300))]).await;
    let compactor = setup.compactor(0, fast());
    // Pulicat refuses the first call of the first plan and of the first round of work.
    let refused = || Step::Fail(Code::InvalidArgument);
    setup.fake.script([refused(), refused()]);
    let script = async {
        sleep(Duration::from_millis(1_100)).await;
        assert_eq!(setup.jobs().await, [], "both rounds failed");
        sleep(Duration::from_secs(3)).await;
        assert_eq!(watermark(&setup).await, IngestSeq(1));
        assert_eq!(entries(&setup, partition).len(), 1);
    };
    during(&compactor, script).await;
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_becomes_the_planner_again_waits_a_lease_before_it_takes_a_job() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 10, batch(10, 300))]).await;
    // Broker 7 planned a split for itself and stopped.
    setup.alive(&[7]);
    let stopped = setup.compactor(7, fast());
    stopped.plan(&mut Planner::default()).await.unwrap();
    let held = setup.jobs().await.remove(0);
    assert_eq!(held.lease.node, NodeId(7));
    setup.alive(&[0]);
    let compactor = setup.compactor(0, fast());
    let script = async {
        // It sees the job from its first round on, is not the planner from 10 s to 20 s after
        // the start, and sees the job anew at 21 s.
        sleep(Duration::from_secs(10)).await;
        setup.alive(&[1]);
        sleep(Duration::from_secs(10)).await;
        setup.alive(&[0]);
        sleep(Duration::from_millis(30_500)).await;
        assert_eq!(setup.jobs().await, std::slice::from_ref(&held), "at 50.5 s");
        sleep(Duration::from_secs(2)).await;
        let jobs = setup.jobs().await;
        let [new] = &jobs[..] else {
            panic!("expected the job that replaced it, got {jobs:?}");
        };
        assert_eq!(new.lease.node, NodeId(0));
        assert!(new.id > held.id, "{new:?}");
    };
    during(&compactor, script).await;
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_lost_the_planners_role_holds_no_directory() {
    let setup = cluster();
    let orders = at(setup.topic("orders", 4, &[]).await, 3);
    seal(&setup, "bf9", 5907, 1, &[(orders, &[(1_000, 1_100)])]).await;
    let compactor = setup.compactor(0, fast());
    let script = async {
        compactor.lane_step().await.unwrap();
        compactor.lane_step().await.unwrap();
        assert_eq!(setup.bucket.reads().len(), 1, "the directory is kept");
        setup.alive(&[1]);
        sleep(Duration::from_millis(1_100)).await;
        setup.alive(&[0]);
        compactor.lane_step().await.unwrap();
        assert_eq!(
            setup.bucket.reads().len(),
            2,
            "and read again by a new planner"
        );
    };
    during(&compactor, script).await;
}

#[tokio::test(start_paused = true)]
async fn a_broker_that_gets_a_new_split_every_round_runs_its_seal_within_two_rounds() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    let ten = [(partition, 10, batch(10, 300))];
    setup.split(&compactor, &mut planner, &ten).await;
    sleep(WINDOW).await;
    // A file each round, in the next window. The finish of the first of them closes window 0,
    // and its seal is planned for this broker, which holds a split in every round.
    setup.split(&compactor, &mut planner, &ten).await;
    let state = |setup: &Setup| setup.lane_window("bf0", 0).state;
    let mut rounds = 0;
    while state(&setup) != i32::from(LaneWindowState::Sealed) {
        let sealing = state(&setup) == i32::from(LaneWindowState::Sealing);
        rounds += usize::from(sealing);
        assert!(rounds <= 2, "the seal waits behind the splits");
        setup.split(&compactor, &mut planner, &ten).await;
    }
    // No split is left behind either: the broker ends with none to run.
    setup.commit(&ten).await;
    for _ in 0..4 {
        compactor.plan(&mut planner).await.unwrap();
        compactor.work().await.unwrap();
    }
    assert_eq!(setup.jobs().await, []);
    assert_eq!(watermark(&setup).await.0, setup.committed);
}

#[tokio::test(start_paused = true)]
async fn a_round_that_could_not_renew_the_jobs_that_wait_does_not_use_up_the_turn_of_the_seal() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, fast());
    let mut planner = Planner::default();
    let ten = [(partition, 10, batch(10, 300))];
    setup.split(&compactor, &mut planner, &ten).await;
    sleep(WINDOW).await;
    // The finish of the second split closes window 0, and its seal waits behind the third.
    setup.split(&compactor, &mut planner, &ten).await;
    setup.split(&compactor, &mut planner, &ten).await;
    let state = |setup: &Setup| setup.lane_window("bf0", 0).state;
    assert_eq!(state(&setup), i32::from(LaneWindowState::Sealing));
    // The broker holds the seal, whose turn it is, and a new split. Half a lease later a round
    // renews the split, which waits, and pulicat does not take that write.
    setup.commit(&ten).await;
    compactor.plan(&mut planner).await.unwrap();
    let split = setup.splits().await.remove(0);
    assert_eq!(split.state, JobState::Reserved);
    sleep(Duration::from_secs(16)).await;
    let key = format!("jb/{}", split.id.0);
    setup.fake.lose_writes_of(Some(key.as_bytes()));
    let failed = compactor.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    assert_eq!(state(&setup), i32::from(LaneWindowState::Sealing));

    // That round ran no job, so the next one is still the seal's.
    compactor.work().await.unwrap();
    assert_eq!(state(&setup), i32::from(LaneWindowState::Sealed));
}

#[tokio::test(start_paused = true)]
async fn under_the_loops_a_seal_runs_within_two_rounds_on_a_broker_that_gets_a_split_each_second() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let compactor = setup.compactor(0, fast());
    let ten = [(partition, 10, batch(10, 300))];
    let script = async {
        // A file each second, half a second before each round, from the last seconds of
        // window 0 on: the broker holds a new split in every round, also in the one that its
        // seal of window 0 is planned in.
        sleep(Duration::from_millis(296_500)).await;
        let state = |setup: &Setup| setup.lane_window("bf0", 0).state;
        let (mut seconds, mut sealing) = (0, 0);
        loop {
            setup.commit(&ten).await;
            sleep(Duration::from_secs(1)).await;
            seconds += 1;
            assert!(seconds < 30, "window 0 was not sealed in {seconds} s");
            if setup.fake.keys(b"lw/bf0/0").is_empty() {
                continue;
            }
            if state(&setup) == i32::from(LaneWindowState::Sealed) {
                break;
            }
            sealing += usize::from(state(&setup) == i32::from(LaneWindowState::Sealing));
            assert!(sealing <= 2, "the seal waits behind the splits");
        }
        assert!(sealing >= 1, "the seal waited behind no split");
        // No split is left behind either.
        assert!(watermark(&setup).await.0 + 3 >= setup.committed);
    };
    during(&compactor, script).await;
}
