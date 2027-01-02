//! A closeout or a seal whose round fails: it is marked failing in its record once and counted
//! each time, its broker runs its other jobs first, and the planner gives its holder another.
use crate::common::{recorder, value};
use crate::compaction::planner::closed::{held, one_lane_each, six_lane_windows};
use crate::compaction::{Setup, at, batch, each_file};
use mds_kafka_broker_core::ids::NodeId;
use mds_kafka_broker_server::compaction::{Compactor, JobError, Planner};
use mds_kafka_broker_storage::values::{JobState, LaneWindowState};
use std::time::Duration;
use tokio::time::sleep;

const FAILURES: &str = "kafka_compaction_job_failures_total";

/// Three slow and three fast lane-windows whose window has closed, with the closeout of `as0`
/// planned as job 2 and the seal of `af0` as job 3, both for broker 0, the planner.
async fn closeout_and_seal_planned() -> (Setup, Compactor, Planner) {
    let mut setup = Setup::start();
    let knobs = one_lane_each();
    six_lane_windows(&mut setup, &knobs).await;
    let compactor = setup.compactor(0, knobs);
    let mut planner = Planner::default();
    compactor.plan(&mut planner).await.unwrap();
    let both = ["2 closeout as0/0 @0", "3 seal af0/0 @0"];
    assert_eq!(held(&setup).await, both);
    (setup, compactor, planner)
}

/// Runs a round of `compactor` that must fail at a read of S3.
async fn failing_round(compactor: &Compactor) {
    let failed = compactor.work().await;
    let Err(JobError::File(_)) = failed else {
        panic!("expected File, got {failed:?}");
    };
}

/// The number of each job that is marked failing.
async fn failing(setup: &Setup) -> Vec<u64> {
    let jobs = setup.jobs().await;
    let failing = jobs.iter().filter(|job| job.failing);
    failing.map(|job| job.id.0).collect()
}

#[track_caller]
fn assert_counted(counted: f64, expected: f64) {
    assert!((counted - expected).abs() < f64::EPSILON, "{counted}");
}

#[tokio::test(start_paused = true)]
async fn a_closeout_that_cannot_read_an_input_is_marked_failing_once_and_counted_each_time() {
    let recorder = recorder();
    let _guard = metrics::set_default_local_recorder(&recorder.0);
    let (setup, compactor, _planner) = closeout_and_seal_planned().await;
    // The footer of the one input of the closeout cannot be read.
    setup.bucket.unreadable_object("c1/ln/as0/0/1/0", true);
    let before = setup.fake.submits().len();
    failing_round(&compactor).await;
    // Its lease, on entry, and then the mark.
    assert_eq!(setup.submits_after(before), [["put jb/2"], ["put jb/2"]]);
    assert_eq!(failing(&setup).await, [2]);
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.state, job.outputs.len()), (JobState::Reserved, 0));
    assert_counted(value(&recorder.1, FAILURES), 1.0);

    // The seal, which is not failing, runs before it. Then it fails again: its lease only.
    compactor.work().await.unwrap();
    assert_eq!(held(&setup).await, ["2 closeout as0/0 @0"]);
    let before = setup.fake.submits().len();
    failing_round(&compactor).await;
    assert_eq!(setup.submits_after(before), [["put jb/2"]]);
    assert_eq!(failing(&setup).await, [2]);
    assert_counted(value(&recorder.1, FAILURES), 2.0);

    // Once its input can be read it ends like any other, and nothing clears the mark.
    setup.bucket.unreadable_object("c1/ln/as0/0/1/0", false);
    compactor.work().await.unwrap();
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.state, job.failing), (JobState::Done, true));
    assert_counted(value(&recorder.1, FAILURES), 2.0);
}

#[tokio::test(start_paused = true)]
async fn a_broker_whose_closeout_is_failing_gets_another_and_runs_it_first() {
    let (setup, compactor, mut planner) = closeout_and_seal_planned().await;
    setup.bucket.unreadable_object("c1/ln/as0/0/1/0", true);
    failing_round(&compactor).await;
    compactor.plan(&mut planner).await.unwrap();
    // Broker 0 holds a seal that is not failing, so it gets no second seal.
    let jobs = [
        "2 closeout as0/0 @0",
        "3 seal af0/0 @0",
        "4 closeout bs0/0 @0",
    ];
    assert_eq!(held(&setup).await, jobs);
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(held(&setup).await, jobs, "one that is not failing");

    // Those that are not failing, the oldest first, and then the failing one.
    compactor.work().await.unwrap();
    assert_eq!(held(&setup).await, [jobs[0], jobs[2]]);
    compactor.work().await.unwrap();
    let states: Vec<_> = setup.jobs().await.iter().map(|job| job.state).collect();
    assert_eq!(states, [JobState::Reserved, JobState::Done]);
    failing_round(&compactor).await;
    assert_eq!(failing(&setup).await, [2]);
}

#[tokio::test(start_paused = true)]
async fn the_planners_node_whose_seal_is_failing_gets_another_seal() {
    let (setup, compactor, mut planner) = closeout_and_seal_planned().await;
    // The closeout ends, and the seal cannot read the footer of its one file.
    setup.bucket.unreadable_object("c1/ln/af0/0/1/0", true);
    compactor.work().await.unwrap();
    let before = setup.fake.submits().len();
    failing_round(&compactor).await;
    assert_eq!(setup.submits_after(before), [["put jb/3"], ["put jb/3"]]);
    assert_eq!(failing(&setup).await, [3]);

    // The plan finishes the closeout, and plans the next closeout and a second seal.
    compactor.plan(&mut planner).await.unwrap();
    let jobs = ["3 seal af0/0 @0", "4 closeout bs0/0 @0", "5 seal as0/0 @0"];
    assert_eq!(held(&setup).await, jobs);
    compactor.work().await.unwrap();
    compactor.work().await.unwrap();
    let sealed = i32::from(LaneWindowState::Sealed);
    assert_eq!(setup.lane_window("as0", 0).state, sealed);
    failing_round(&compactor).await;
    let sealing = i32::from(LaneWindowState::Sealing);
    assert_eq!(setup.lane_window("af0", 0).state, sealing);

    // The failing seal ends once the file can be read.
    setup.bucket.unreadable_object("c1/ln/af0/0/1/0", false);
    compactor.work().await.unwrap();
    assert_eq!(setup.lane_window("af0", 0).state, sealed);
}

#[tokio::test(start_paused = true)]
async fn a_closeout_that_another_broker_took_is_not_marked_failing() {
    let recorder = recorder();
    let _guard = metrics::set_default_local_recorder(&recorder.0);
    let (setup, compactor, _planner) = closeout_and_seal_planned().await;
    // While the footer of its input is read, the planner gives the closeout to broker 5.
    setup.bucket.slow_reads(Duration::from_secs(1));
    let other = async {
        sleep(Duration::from_millis(500)).await;
        let job = setup.jobs().await.remove(0);
        let until = job.lease.until_ms;
        let new = setup.compaction.replace(&job, NodeId(5), until).await;
        new.unwrap().unwrap();
    };
    let (ended, ()) = tokio::join!(compactor.work(), other);
    let Err(JobError::Taken) = ended else {
        panic!("expected Taken, got {ended:?}");
    };
    assert_eq!(failing(&setup).await, Vec::<u64>::new());
    assert_counted(value(&recorder.1, FAILURES), 0.0);
    assert_eq!(setup.bucket.open_uploads(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_split_that_fails_is_not_marked_failing() {
    let recorder = recorder();
    let _guard = metrics::set_default_local_recorder(&recorder.0);
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    let compactor = setup.compactor(0, each_file());
    compactor.plan(&mut Planner::default()).await.unwrap();
    // Its entry never arrives.
    let entry = format!("d/{}/0/l/{:020}", orders.0, 1);
    setup.fake.lose_writes_of(Some(entry.as_bytes()));
    let failed = compactor.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    assert_eq!(setup.jobs().await.len(), 1);
    assert_eq!(failing(&setup).await, Vec::<u64>::new());
    assert_counted(value(&recorder.1, FAILURES), 0.0);
}
