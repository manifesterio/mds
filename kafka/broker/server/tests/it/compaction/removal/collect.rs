//! The deletion of dead lane files and index objects: each object of the planner's queue that
//! is due is deleted by its name, after the upload recorded with it is aborted, and then taken
//! off the queue. Nothing is listed: the bucket of these tests refuses a LIST.
use super::lane_step::queued;
use crate::common::{recorder, value};
use crate::compaction::reads::rows::settle;
use crate::compaction::workers::split::{batches_from, reader};
use crate::compaction::{Setup, WINDOW, at, batch, each_file, fast, lane_name, plan_when_due};
use bytes::Bytes;
use mds_kafka_broker_core::lanes::{Knobs, RateClass, RetentionClass};
use mds_kafka_broker_server::compaction::{JobError, Planner};
use mds_kafka_broker_server::reader::ReadError;
use mds_kafka_broker_storage::compaction::Output;
use mds_kafka_broker_storage::kv::StoreError;
use mds_kafka_broker_storage::values::JobState;
use object_store::PutPayload;
use std::time::Duration;
use tokio::time::{Instant, sleep};

const GC_DELAY: Duration = Duration::from_mins(10);

/// Puts the object `name` and queues it, due at `due_ms`, with the upload `upload` if any.
async fn dead(setup: &Setup, name: &str, due_ms: u64, upload: &str) {
    let stored = Bytes::from_static(b"dead");
    setup.files.put_index(name, stored).await.unwrap();
    let key = format!("gc/{due_ms:020}/{name}");
    setup.fake.put(key.as_bytes(), upload.as_bytes());
}

/// The names of the objects that S3 was asked to delete after the first `before`.
fn deleted(setup: &Setup, before: usize) -> Vec<String> {
    let deletes = setup.bucket.deletes().split_off(before).into_iter();
    deletes.map(|(name, _)| name).collect()
}

#[tokio::test(start_paused = true)]
async fn a_lane_file_is_deleted_by_its_name_once_it_is_due_and_not_before() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    let due_ms = setup.fake.wall().now_ms() + 600_000;
    dead(&setup, "ln/bf9/5907/812/0", due_ms, "").await;
    dead(&setup, "ix/bf9/5907/830", due_ms + 1, "").await;
    // The queue of a run, which the run itself collects.
    setup.fake.put(b"gc/42/00000000000000000001/17", b"");
    sleep(Duration::from_millis(599_999)).await;
    let before = setup.fake.submits().len();
    compactor.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), Vec::<String>::new());
    assert_eq!(setup.fake.submits().len(), before);

    sleep(Duration::from_millis(1)).await;
    compactor.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), ["c1/ln/bf9/5907/812/0"]);
    assert_eq!(setup.bucket.object("c1/ln/bf9/5907/812/0").await, None);
    let taken = format!("delete gc/{due_ms:020}/ln/bf9/5907/812/0");
    assert_eq!(setup.submits_after(before), [[taken]]);
    let left = [
        format!("gc/{:020}/ix/bf9/5907/830", due_ms + 1).into_bytes(),
        b"gc/42/00000000000000000001/17".to_vec(),
    ];
    assert_eq!(setup.fake.keys(b"gc/"), left);
    assert!(setup.bucket.object("c1/ix/bf9/5907/830").await.is_some());
    assert_eq!(setup.bucket.open_uploads(), 0);
}

#[tokio::test(start_paused = true)]
async fn the_upload_of_a_split_that_stopped_is_aborted_by_its_id_15_minutes_after_it_was_replaced()
{
    let mut setup = Setup::start();
    let orders = setup.topic("orders", 1, &[]).await;
    setup.commit(&[(at(orders, 0), 1, batch(1, 200))]).await;
    setup.alive(&[3, 5]);
    let compactor = setup.compactor(3, Knobs::default());
    let mut planner = Planner::default();
    plan_when_due(&compactor, &mut planner).await;
    // The part takes longer than a call to S3 may: the split stops with its name reserved.
    setup.bucket.slow_puts([Duration::from_secs(10)]);
    let failed = compactor.work().await;
    let Err(JobError::File(_)) = failed else {
        panic!("expected File, got {failed:?}");
    };
    let held = setup.jobs().await.remove(0);
    let name = held.outputs[0].name.clone();
    compactor.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    compactor.plan(&mut planner).await.unwrap();
    let replaced = Instant::now();
    assert_eq!(queued(&setup), std::slice::from_ref(&name));
    assert_eq!(setup.bucket.open_uploads(), 1);

    sleep(Duration::from_secs(899)).await;
    compactor.collect_objects().await.unwrap();
    assert_eq!((setup.bucket.open_uploads(), queued(&setup).len()), (1, 1));
    sleep(Duration::from_secs(1)).await;
    assert_eq!(replaced.elapsed(), Duration::from_mins(15));
    compactor.collect_objects().await.unwrap();
    assert_eq!(setup.bucket.open_uploads(), 0, "aborted by the id recorded");
    assert_eq!(deleted(&setup, 0), [format!("c1/{name}")]);
    assert_eq!(queued(&setup), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn an_upload_that_was_completed_before_its_job_was_abandoned_is_deleted_as_an_object() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    let name = "ln/bf9/5907/812/0";
    let upload = setup.files.start_upload(name).await.unwrap();
    let part = PutPayload::from_static(b"a whole lane file");
    let part = setup.files.put_part(name, &upload, 0, part).await.unwrap();
    let completed = setup.files.complete_upload(name, &upload, vec![part]);
    completed.await.unwrap();
    assert!(setup.bucket.object("c1/ln/bf9/5907/812/0").await.is_some());
    let key = format!("gc/{:020}/{name}", 1);
    setup.fake.put(key.as_bytes(), upload.as_bytes());
    // The abort finds no upload, and the DELETE runs.
    compactor.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), ["c1/ln/bf9/5907/812/0"]);
    assert_eq!(setup.bucket.object("c1/ln/bf9/5907/812/0").await, None);
    assert_eq!(setup.fake.keys(b"gc/").len(), 0);
}

/// Twenty objects that are due, each a millisecond after the one before.
async fn twenty_due(setup: &Setup) -> Vec<String> {
    let names: Vec<String> = (0..20)
        .map(|number| format!("ln/bf9/5907/812/{number}"))
        .collect();
    for (due_ms, name) in (1..).zip(&names) {
        dead(setup, name, due_ms, "").await;
    }
    names
}

#[tokio::test(start_paused = true)]
async fn objects_are_deleted_8_at_once_and_all_that_are_due_in_one_pass() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    for window in 0..150 {
        dead(&setup, &format!("ix/bf9/{window}/830"), 1, "").await;
    }
    setup.bucket.slow_deletes(Duration::from_secs(1));
    let started = Instant::now();
    compactor.collect_objects().await.unwrap();
    let deletes = setup.bucket.deletes();
    assert_eq!(deletes.len(), 150);
    // Eight each second, within a page of 100 of the queue.
    let second = |n: usize| (deletes[n].1 - started).as_secs();
    assert_eq!(
        [0, 7, 8, 96, 99, 100, 107, 108].map(second),
        [0, 0, 1, 12, 12, 13, 13, 14]
    );
    assert_eq!(setup.fake.keys(b"gc/").len(), 0);
}

#[tokio::test(start_paused = true)]
async fn a_delete_that_fails_is_counted_and_keeps_its_key_alone_for_the_next_pass() {
    let (recorder, metrics) = recorder();
    let _local = metrics::set_default_local_recorder(&recorder);
    let failures = || value(&metrics, "kafka_compaction_job_failures_total");
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    let names = twenty_due(&setup).await;
    setup.bucket.undeletable(&format!("c1/{}", names[10]), true);
    compactor.collect_objects().await.unwrap();
    assert_eq!(queued(&setup), std::slice::from_ref(&names[10]));
    // It is asked for once more, after the others are off the queue, and then left.
    assert_eq!(setup.bucket.deletes().len(), 21);
    assert!((failures() - 2.0).abs() < 0.5, "{} failures", failures());

    setup
        .bucket
        .undeletable(&format!("c1/{}", names[10]), false);
    compactor.collect_objects().await.unwrap();
    assert_eq!(setup.fake.keys(b"gc/").len(), 0);
    for name in &names {
        assert_eq!(setup.bucket.object(&format!("c1/{name}")).await, None);
    }
}

#[tokio::test(start_paused = true)]
async fn a_pass_that_stopped_between_the_deletes_and_their_submit_is_made_up_for() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    let names = twenty_due(&setup).await;
    let first = setup.fake.keys(b"gc/").remove(0);
    setup.fake.lose_writes_of(Some(&first));
    let stopped = compactor.collect_objects().await;
    let Err(StoreError::OutcomeUnknown) = stopped else {
        panic!("expected OutcomeUnknown, got {stopped:?}");
    };
    setup.fake.lose_writes_of(None);
    assert_eq!(
        (setup.bucket.deletes().len(), queued(&setup).len()),
        (20, 20)
    );
    // S3 answers a DELETE of an object that is gone as it answers the first.
    compactor.collect_objects().await.unwrap();
    assert_eq!(setup.bucket.deletes().len(), 40);
    assert_eq!(queued(&setup), Vec::<String>::new());
    assert_eq!(setup.bucket.object(&format!("c1/{}", names[0])).await, None);
}

#[tokio::test(start_paused = true)]
async fn the_inputs_of_a_closeout_are_deleted_one_gc_delay_after_its_finish_and_read_meanwhile() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    let compactor = setup.compactor(0, each_file());
    let mut planner = Planner::default();
    for _ in 0..3 {
        let slice = [(partition, 10, batch(10, 300))];
        setup.split(&compactor, &mut planner, &slice).await;
    }
    compactor.plan(&mut planner).await.unwrap();
    let reader = reader(&setup);
    // A search by time holds the rows it scanned.
    let scanned = reader.rows(partition, 0).await.unwrap();
    let sent = batches_from(&reader, partition, 0).await;
    assert_eq!((scanned.len(), sent.len()), (3, 3));
    sleep(WINDOW).await;
    settle(&setup, &compactor, &mut planner).await;
    let finished = Instant::now();
    let inputs = [1, 2, 3].map(|job| format!("ln/{lane}/0/{job}/0"));
    assert_eq!(queued(&setup), inputs);

    sleep(Duration::from_secs(599)).await;
    compactor.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), Vec::<String>::new());
    // Read from S3, by a reader that keeps nothing yet.
    let meanwhile = crate::compaction::workers::split::reader(&setup);
    let through = meanwhile.through(partition, 25, &scanned[2], i64::MIN);
    assert_eq!(through.await.unwrap().base, 20);

    sleep(Duration::from_secs(1)).await;
    assert!(finished.elapsed() <= GC_DELAY + Duration::from_secs(1));
    compactor.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), inputs.map(|name| format!("c1/{name}")));
    assert_eq!(queued(&setup), Vec::<String>::new());
    // A reader that still goes by a row of before the closeout gets a storage error, once; the
    // row of now reads the same batches.
    let afterwards = crate::compaction::workers::split::reader(&setup);
    let refused = afterwards.through(partition, 25, &scanned[2], i64::MIN);
    let refused = refused.await;
    let Err(ReadError::File(_)) = refused else {
        panic!("expected a file that cannot be read, got {refused:?}");
    };
    assert_eq!(batches_from(&reader, partition, 0).await, sent);
}

#[tokio::test(start_paused = true)]
async fn the_outputs_of_a_written_closeout_whose_holder_stopped_are_never_queued() {
    let mut setup = Setup::start();
    let audit = setup.topic("audit", 1, &[]).await;
    let partition = at(audit, 0);
    let lane = lane_name(RetentionClass::B, RateClass::Slow, partition);
    setup.alive(&[5]);
    let first = setup.compactor(3, each_file());
    let second = setup.compactor(5, each_file());
    let mut planner = Planner::default();
    for _ in 0..3 {
        let slice = [(partition, 10, batch(10, 300))];
        setup.split(&second, &mut planner, &slice).await;
    }
    second.plan(&mut planner).await.unwrap();
    setup.alive(&[3]);
    sleep(WINDOW).await;
    second.plan(&mut planner).await.unwrap();
    // Broker 3 writes the closeout's file, and stops before its swap arrives.
    let last = format!("d/{}/0/l/{:020}", audit.0, 30);
    setup.fake.lose_writes_of(Some(last.as_bytes()));
    let failed = first.work().await;
    let Err(JobError::Store(_)) = failed else {
        panic!("expected Store, got {failed:?}");
    };
    setup.fake.lose_writes_of(None);
    let held = setup.jobs().await.remove(0);
    assert_eq!(held.state, JobState::Written);
    let output = format!("c1/{}", held.outputs[0].name);

    // Broker 5 takes the job over as it is, ends it and seals the window.
    setup.alive(&[5]);
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    settle(&setup, &second, &mut planner).await;
    let inputs = [1, 2, 3].map(|job| format!("ln/{lane}/0/{job}/0"));
    assert_eq!(
        queued(&setup),
        inputs,
        "no name of the job that was taken over"
    );
    sleep(Duration::from_mins(15)).await;
    second.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), inputs.map(|name| format!("c1/{name}")));
    assert!(setup.bucket.object(&output).await.is_some());
    assert_eq!(batches_from(&reader(&setup), partition, 0).await.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn the_index_object_of_a_seal_that_was_replaced_goes_after_the_reservation_ttl() {
    let mut setup = Setup::start();
    setup.alive(&[3]);
    let orders = setup.topic("orders", 1, &[]).await;
    let partition = at(orders, 0);
    let first = setup.compactor(3, fast());
    let mut planner = Planner::default();
    for _ in 0..3 {
        let slice = [(partition, 10, batch(10, 300))];
        setup.split(&first, &mut planner, &slice).await;
    }
    first.plan(&mut planner).await.unwrap();
    sleep(WINDOW).await;
    first.plan(&mut planner).await.unwrap();
    // The first planner put the index object and stopped before it marked the seal written.
    let held = setup.jobs().await.remove(0);
    let name = format!("ix/bf0/0/{}", held.id.0);
    let output = Output {
        name: name.clone(),
        upload_id: None,
        bytes: 0,
    };
    let reserved = setup.compaction.reserve(&held, vec![output]).await;
    reserved.unwrap().unwrap();
    let left = Bytes::from_static(b"the first holder's");
    setup.files.put_index(&name, left).await.unwrap();

    setup.alive(&[5]);
    let second = setup.compactor(5, fast());
    let mut planner = Planner::default();
    second.plan(&mut planner).await.unwrap();
    sleep(Duration::from_secs(31)).await;
    settle(&setup, &second, &mut planner).await;
    let replaced = Instant::now();
    assert_eq!(queued(&setup), std::slice::from_ref(&name));
    let new = format!("c1/ix/bf0/0/{}", held.id.0 + 1);
    assert!(setup.bucket.object(&new).await.is_some());

    sleep(Duration::from_secs(899)).await;
    second.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), Vec::<String>::new());
    sleep(Duration::from_secs(1)).await;
    assert!(replaced.elapsed() <= Duration::from_mins(15));
    second.collect_objects().await.unwrap();
    assert_eq!(deleted(&setup, 0), [format!("c1/{name}")]);
    assert_eq!(setup.bucket.object(&format!("c1/{name}")).await, None);
    assert!(setup.bucket.object(&new).await.is_some());
    assert_eq!(batches_from(&reader(&setup), partition, 0).await.len(), 3);
}

#[tokio::test(start_paused = true)]
async fn an_object_that_cannot_be_deleted_stops_no_later_page_of_the_queue() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    for window in 0..250 {
        dead(&setup, &format!("ix/bf9/{window}/830"), 1 + window, "").await;
    }
    setup.bucket.undeletable("c1/ix/bf9/0/830", true);
    compactor.collect_objects().await.unwrap();
    assert_eq!(queued(&setup), ["ix/bf9/0/830"]);
    assert!(setup.bucket.object("c1/ix/bf9/0/830").await.is_some());
}

#[tokio::test(start_paused = true)]
async fn an_upload_whose_abort_fails_keeps_its_object_and_its_key_and_stops_no_other() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    let name = "ln/bf9/5907/812/0";
    let upload = setup.files.start_upload(name).await.unwrap();
    dead(&setup, name, 1, &upload).await;
    dead(&setup, "ix/bf9/5907/830", 2, "").await;
    setup.bucket.undeletable(&format!("c1/{name}"), true);
    compactor.collect_objects().await.unwrap();
    assert_eq!(
        deleted(&setup, 0),
        ["c1/ix/bf9/5907/830"],
        "no DELETE after the abort that failed"
    );
    assert_eq!(setup.bucket.open_uploads(), 1);
    assert!(setup.bucket.object(&format!("c1/{name}")).await.is_some());
    assert_eq!(queued(&setup), [name]);

    setup.bucket.undeletable(&format!("c1/{name}"), false);
    compactor.collect_objects().await.unwrap();
    assert_eq!(setup.bucket.open_uploads(), 0);
    assert_eq!(setup.bucket.object(&format!("c1/{name}")).await, None);
    assert_eq!(queued(&setup), Vec::<String>::new());
}

#[tokio::test(start_paused = true)]
async fn an_object_queued_under_two_keys_is_gone_after_one_pass_and_both_keys_with_it() {
    let setup = Setup::start();
    let compactor = setup.compactor(0, Knobs::default());
    let name = "ln/bf9/5907/812/0";
    dead(&setup, name, 1, "").await;
    // Queued a second time, as by a free that stopped halfway and was sent again.
    let again = format!("gc/{:020}/{name}", 2);
    setup.fake.put(again.as_bytes(), b"");
    compactor.collect_objects().await.unwrap();
    assert_eq!(setup.bucket.object(&format!("c1/{name}")).await, None);
    assert_eq!(setup.fake.keys(b"gc/"), Vec::<Vec<u8>>::new());
    // S3 answers the DELETE of an object that is gone as it answers the first.
    assert_eq!(
        deleted(&setup, 0),
        [format!("c1/{name}"), format!("c1/{name}")]
    );
}
