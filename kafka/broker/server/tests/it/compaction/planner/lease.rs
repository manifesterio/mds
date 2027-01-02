//! A job whose lease ended: replaced before it is written, taken over after, and its first
//! holder refused.
use crate::common::Fault;
use crate::compaction::workers::split::entries;
use crate::compaction::{Setup, at, batch, plan_when_due};
use mds_kafka_broker_core::ids::{IngestSeq, NodeId};
use mds_kafka_broker_core::lanes::{JobId, Knobs};
use mds_kafka_broker_server::compaction::{Compactor, JobError, Planner};
use mds_kafka_broker_storage::compaction::{Output, Work};
use mds_kafka_broker_storage::kv::WallClock;
use mds_kafka_broker_storage::values::JobState;
use std::time::Duration;
use tokio::time::{sleep, timeout};

#[tokio::test(start_paused = true)]
async fn a_reserved_job_whose_holder_stopped_is_replaced_by_a_new_one() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.record(&[(at(orders, 0), 1, 100)]);
    setup.alive(&[3, 5]);
    let compactor = setup.compactor(5, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    let first = setup.jobs().await;
    assert_eq!((first[0].id, first[0].lease.node), (JobId(1), NodeId(3)));

    setup.alive(&[5]);
    // The planner sees the job.
    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(30)).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.jobs().await, first, "the lease ends now, not before");
    sleep(Duration::from_millis(1)).await;
    compactor.plan(&mut planner).await.unwrap();
    let jobs = setup.jobs().await;
    let [job] = &jobs[..] else {
        panic!("expected one job, got {jobs:?}");
    };
    assert_eq!((job.id, job.lease.node), (JobId(2), NodeId(5)));
    assert_eq!(job.work, first[0].work);
}

#[tokio::test(start_paused = true)]
async fn the_next_write_of_a_holder_whose_job_was_replaced_is_refused() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    setup.alive(&[3, 5]);
    let first = setup.compactor(3, Knobs::default());
    let second = setup.compactor(5, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&second, &mut planner).await;
    let held = setup.jobs().await.remove(0);
    setup.alive(&[5]);
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    second.plan(&mut planner).await.unwrap();

    let ended = first.split(held).await;
    let Err(JobError::Taken) = ended else {
        panic!("expected Taken, got {ended:?}");
    };
    assert_eq!(
        setup
            .fake
            .keys(format!("d/{}/0/l/", orders.0).as_bytes())
            .len(),
        0
    );
    second.work().await.unwrap();
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
}

#[tokio::test(start_paused = true)]
async fn a_written_job_is_taken_over_and_its_rows_are_put_from_its_outputs() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    setup.commit(&[(partition, 1, batch(1, 200))]).await;
    setup.commit(&[(partition, 2, batch(2, 300))]).await;
    setup.delete(1).await;
    setup.alive(&[3, 5]);
    let first = setup.compactor(3, Knobs::default());
    let second = setup.compactor(5, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&second, &mut planner).await;
    let key = format!("d/{}/0/l/{:020}", orders.0, 3);
    setup.fake.lose_writes_of(Some(key.as_bytes()));
    let failed = first.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    let held = setup.jobs().await.remove(0);
    assert_eq!(held.state, JobState::Written);

    setup.alive(&[5]);
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    second.plan(&mut planner).await.unwrap();
    let taken = setup.jobs().await.remove(0);
    assert_eq!(taken.id, held.id);
    assert_eq!((taken.lease.node, taken.lease.epoch), (NodeId(5), 1));
    let reads = setup.bucket.reads().len();
    second.work().await.unwrap();
    // The footer of the one output; no level-0 file again.
    assert_eq!(setup.bucket.reads().len(), reads + 1);
    let found = entries(&setup, partition);
    let objects: Vec<&str> = found.iter().map(|(_, e)| e.object.as_str()).collect();
    assert_eq!(objects, ["wal/42/1", &held.outputs[0].name]);
    assert_eq!(setup.jobs().await[0].state, JobState::Done);

    let late = first.split(held).await;
    let Err(JobError::Taken) = late else {
        panic!("expected Taken, got {late:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_split_whose_reserve_is_refused_leaves_no_upload_open() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;
    let held = setup.jobs().await.remove(0);
    // Written by another while the file is read: the reserve is the first refusal.
    setup.bucket.slow_reads(Duration::from_secs(1));
    let other = async {
        sleep(Duration::from_millis(500)).await;
        let job = setup.jobs().await.remove(0);
        let until = job.lease.until_ms;
        setup.compaction.renew(&job, until).await.unwrap().unwrap();
    };
    let (ended, ()) = tokio::join!(compactor.split(held), other);
    let Err(JobError::Taken) = ended else {
        panic!("expected Taken, got {ended:?}");
    };
    assert_eq!(setup.bucket.open_uploads(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_split_that_failed_with_names_reserved_is_left_to_be_replaced() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    setup.alive(&[3, 5]);
    let compactor = setup.compactor(3, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    // The part takes longer than a call to S3 may.
    setup.bucket.slow_puts([Duration::from_secs(10)]);
    let failed = compactor.work().await;
    let Err(JobError::File(_)) = failed else {
        panic!("expected File, got {failed:?}");
    };
    let held = setup.jobs().await.remove(0);
    assert_eq!(held.state, JobState::Reserved);

    compactor.work().await.unwrap();
    assert_eq!(setup.jobs().await, std::slice::from_ref(&held), "run again");
    assert_eq!(setup.bucket.parts_put(), 1);

    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    compactor.plan(&mut planner).await.unwrap();
    let due_ms = setup.fake.wall().now_ms() + 15 * 60 * 1000;
    let jobs = setup.jobs().await;
    assert_eq!((jobs.len(), jobs[0].id), (1, JobId(2)));
    let [output] = &held.outputs[..] else {
        panic!("expected one output, got {held:?}");
    };
    let queued = format!("gc/{due_ms:020}/{}", output.name).into_bytes();
    assert_eq!(setup.fake.keys(b"gc/"), std::slice::from_ref(&queued));
    let upload = output.upload_id.as_ref().unwrap();
    assert_eq!(setup.fake.value(&queued), Some(upload.clone().into_bytes()));
}

#[tokio::test(start_paused = true)]
async fn a_replaced_job_left_by_a_planner_that_stopped_is_nobodys_and_is_cleared() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    setup.alive(&[3, 5]);
    let first = setup.compactor(3, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&first, &mut planner).await;
    let held = setup.jobs().await.remove(0);
    let until = held.lease.until_ms;
    let named = Output {
        name: "ln/bs1/0/1/0".to_owned(),
        upload_id: Some("1".to_owned()),
        bytes: 0,
    };
    let held = setup.compaction.reserve(&held, vec![named]).await;
    let held = held.unwrap().unwrap();
    // The planner that replaces it stops before it clears the old job.
    let new = setup.compaction.replace(&held, NodeId(5), until).await;
    new.unwrap().unwrap();
    let both = setup.jobs().await;
    first.work().await.unwrap();
    assert_eq!(setup.jobs().await, both, "node 3 runs nothing");

    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    plan_when_due(&first, &mut planner).await;
    let jobs = setup.jobs().await;
    let ids: Vec<_> = jobs.iter().map(|job| (job.id, job.lease.node)).collect();
    // The abandoned job is not held by node 3, and its records are planned only once.
    assert_eq!(ids, [(JobId(2), NodeId(5)), (JobId(3), NodeId(3))]);
    let Work::Split { first: from, .. } = jobs[1].work else {
        panic!("expected a split, got {jobs:?}");
    };
    assert_eq!(from, IngestSeq(2));
    assert_eq!(setup.fake.keys(b"gc/").len(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_split_whose_reserve_fails_leaves_no_upload_open() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;
    // Every write of the job from the reserve on: the renewal on entry is before the read.
    setup.bucket.slow_reads(Duration::from_secs(1));
    let breaks = async {
        sleep(Duration::from_millis(500)).await;
        setup.fake.fault_writes_of(Some(b"jb/1"), Fault::Refused);
    };
    let (ended, ()) = tokio::join!(compactor.work(), breaks);
    let Err(JobError::Store(_)) = ended else {
        panic!("expected Store, got {ended:?}");
    };
    assert_eq!(setup.bucket.open_uploads(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_new_planner_waits_one_lease_before_it_takes_a_job() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.record(&[(at(orders, 0), 1, 100)]);
    let compactor = setup.compactor(0, Knobs::default());
    plan_when_due(&compactor, &mut Planner::default()).await;
    let first = setup.jobs().await;

    sleep(Duration::from_secs(100)).await;
    let mut planner = Planner::default();
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.jobs().await, first, "not at its first plan");
    sleep(Duration::from_secs(30)).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.jobs().await, first, "not before the lease is over");
    sleep(Duration::from_millis(1)).await;
    compactor.plan(&mut planner).await.unwrap();
    assert_eq!(setup.jobs().await[0].id, JobId(2));
}

#[tokio::test(start_paused = true)]
async fn a_holder_whose_clock_is_60_s_behind_keeps_its_job_while_it_renews() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    setup.alive(&[0, 5]);
    let holder = setup.compactor(0, Knobs::default());
    let wall = setup.fake.wall();
    let ahead = WallClock::from_fn(move || wall.now_ms() + 60_000);
    let other = setup.compactor_at(5, Knobs::default(), ahead);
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
        let mut work = std::pin::pin!(holder.work());
        let waited = timeout(Duration::from_secs(200), &mut work).await;
        assert!(waited.is_err(), "ended while S3 did not answer: {waited:?}");
        let job = setup.jobs().await.remove(0);
        assert_eq!(
            (job.id, job.lease.node, job.lease.epoch),
            (JobId(1), NodeId(0), 0)
        );
        setup.bucket.unreadable(false);
        work.await.unwrap();
    };
    tokio::select! {
        () = splitting => {}
        () = planning => unreachable!("the planner plans for ever"),
    }
    assert_eq!(setup.jobs().await[0].state, JobState::Done);
}

/// Plans every second on `other`, which sees the holder's writes, until `work` is done.
async fn planning_beside(other: &Compactor, planner: &mut Planner, work: impl Future<Output = ()>) {
    let planning = async {
        loop {
            sleep(Duration::from_secs(1)).await;
            other.plan(planner).await.unwrap();
        }
    };
    tokio::select! {
        () = work => {}
        () = planning => unreachable!("the planner plans for ever"),
    }
}

#[tokio::test(start_paused = true)]
async fn a_job_picked_up_late_by_a_holder_whose_clock_is_20_s_behind_stays_its_own() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    setup.alive(&[0, 5]);
    let holder = setup.compactor(0, Knobs::default());
    let wall = setup.fake.wall();
    let ahead = WallClock::from_fn(move || wall.now_ms() + 20_000);
    let other = setup.compactor_at(5, Knobs::default(), ahead);
    let mut planner = Planner::default();
    plan_when_due(&other, &mut planner).await;
    other.plan(&mut planner).await.unwrap();
    setup.bucket.unreadable(true);

    let picked_up = async {
        sleep(Duration::from_secs(18)).await;
        let mut work = std::pin::pin!(holder.work());
        let waited = timeout(Duration::from_secs(120), &mut work).await;
        assert!(waited.is_err(), "ended while S3 did not answer: {waited:?}");
        setup.bucket.unreadable(false);
        work.await.unwrap();
    };
    planning_beside(&other, &mut planner, picked_up).await;
    let job = setup.jobs().await.remove(0);
    assert_eq!(
        (job.id, job.lease.node, job.state),
        (JobId(1), NodeId(0), JobState::Done)
    );
}

#[tokio::test(start_paused = true)]
async fn a_written_job_of_120_outputs_is_not_taken_over_while_their_footers_are_read() {
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    // Each file is in a window of its own, so each is an output.
    let knobs = Knobs {
        window: Duration::from_secs(1),
        ..Knobs::default()
    };
    for _ in 0..120 {
        setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
        sleep(Duration::from_secs(1)).await;
    }
    setup.alive(&[0, 5]);
    let holder = setup.compactor(0, knobs.clone());
    let other = setup.compactor(5, knobs);
    let mut planner = Planner::default();
    plan_when_due(&other, &mut planner).await;
    let entry = format!("d/{}/0/l/{:020}", orders.0, 1);
    setup.fake.lose_writes_of(Some(entry.as_bytes()));
    assert!(holder.work().await.is_err());
    setup.fake.lose_writes_of(None);
    let written = setup.jobs().await.remove(0);
    assert_eq!(
        (written.state, written.outputs.len()),
        (JobState::Written, 120)
    );

    setup.bucket.slow_reads(Duration::from_secs(1));
    let work = async { holder.work().await.unwrap() };
    planning_beside(&other, &mut planner, work).await;
    let job = setup.jobs().await.remove(0);
    assert_eq!((job.lease.node, job.lease.epoch), (NodeId(0), 0));
    assert_eq!(job.state, JobState::Done);
}
