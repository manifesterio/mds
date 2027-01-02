//! Who owns a producer: owners read a hundred at a time, and producers taken from other runs,
//! each `po/` checked against the version read and `pt/` of the run it is taken from written
//! beside it. Then the producers one run owns, and the delete of their owners.
use crate::common::{Bucket, EPOCH_MS, Fake, Step, counting};
use mds_kafka_broker_core::ids::{ProducerId, RunId};
use mds_kafka_broker_storage::files::Files;
use mds_kafka_broker_storage::owners::{Owner, Owners};
use mds_kafka_broker_storage::values::{EarlierOwner, OwnerValue};
use prost::Message as _;
use pulicat_proto::v1::op;
use std::time::Duration;
use tokio::time::sleep;

const RETRY_FOR: Duration = Duration::from_secs(1);

const MINUTE_MS: u64 = 60 * 1000;

/// The owners, with a producer history of 5 minutes.
fn owners(fake: &Fake) -> Owners {
    owners_with(fake, Duration::from_mins(5))
}

fn owners_with(fake: &Fake, history: Duration) -> Owners {
    let bucket = Bucket::default();
    let files = Files::new(bucket.store(), bucket.parts(), "c1");
    Owners::new(fake.kv(RETRY_FOR, counting()), files, history)
}

fn owned(run: u64, earlier: &[(u64, u64)]) -> Vec<u8> {
    let earlier = earlier
        .iter()
        .map(|&(run, replaced_ms)| EarlierOwner { run, replaced_ms });
    OwnerValue {
        run,
        earlier: earlier.collect(),
    }
    .encode_to_vec()
}

fn po(producer: i64) -> Vec<u8> {
    format!("po/{producer}").into_bytes()
}

#[track_caller]
fn owner_of(fake: &Fake, producer: i64) -> (u64, Vec<(u64, u64)>) {
    let value = fake.value(&po(producer)).expect("an owner record");
    let value = OwnerValue::decode(value.as_slice()).unwrap();
    let earlier = value.earlier.iter().map(|e| (e.run, e.replaced_ms));
    (value.run, earlier.collect())
}

/// The keys of the puts of every Submit sent.
fn puts(fake: &Fake) -> Vec<Vec<String>> {
    let key = |o: &pulicat_proto::v1::Op| match &o.op {
        Some(op::Op::Put(put)) => String::from_utf8(put.key.clone()).unwrap(),
        other => panic!("a take only puts, not {other:?}"),
    };
    let submits = fake.submits();
    submits
        .iter()
        .map(|ops| ops.iter().map(key).collect())
        .collect()
}

#[tokio::test(start_paused = true)]
async fn owners_are_read_a_hundred_at_a_time_and_nobody_owns_a_producer_without_a_record() {
    let fake = Fake::default();
    for producer in (0..250).step_by(2) {
        fake.put(&po(producer), &owned(7, &[(3, 500)]));
    }
    let producers: Vec<ProducerId> = (0..250).map(ProducerId).collect();
    let read = owners(&fake).read(&producers).await.unwrap();
    let sizes: Vec<usize> = fake.transact_reads().iter().map(Vec::len).collect();
    assert_eq!(sizes, [100, 100, 50]);
    assert_eq!(read.len(), 250);
    let first = read[0].as_ref().unwrap();
    assert_eq!(
        (first.run, first.earlier.clone(), Some(first.version)),
        (RunId(7), vec![(RunId(3), 500)], fake.version(&po(0)))
    );
    assert_eq!(read[1], None);
}

#[tokio::test(start_paused = true)]
async fn a_take_checks_each_owner_and_writes_pt_of_each_run_taken_from() {
    let fake = Fake::default();
    sleep(Duration::from_mins(10)).await;
    let now_ms = EPOCH_MS + 10 * MINUTE_MS;
    let recent = now_ms - 2 * MINUTE_MS;
    fake.put(
        &po(1),
        &owned(3, &[(2, now_ms - 6 * MINUTE_MS), (5, recent)]),
    );
    fake.put(&po(2), &owned(4, &[]));
    let owners = owners(&fake);
    let read = owners.read(&[ProducerId(1), ProducerId(2)]).await.unwrap();
    let pairs = vec![
        (ProducerId(1), read[0].clone()),
        (ProducerId(2), read[1].clone()),
    ];
    let mut taken = owners.take(RunId(9), pairs).await.unwrap();
    taken.sort();
    assert_eq!(
        taken,
        [
            (ProducerId(1), vec![RunId(5), RunId(3)]),
            (ProducerId(2), vec![RunId(4)])
        ]
    );
    assert_eq!(owner_of(&fake, 1), (9, vec![(5, recent), (3, now_ms)]));
    assert_eq!(owner_of(&fake, 2), (9, vec![(4, now_ms)]));
    let mut keys = puts(&fake).concat();
    keys.sort();
    assert_eq!(keys, ["po/1", "po/2", "pt/3", "pt/4"], "one Submit");
    assert_eq!(puts(&fake).len(), 1);
    assert!(fake.value(b"pt/3").is_some() && fake.value(b"pt/4").is_some());
    assert_eq!(owners.taken(RunId(3)).await.unwrap(), fake.version(b"pt/3"));
    assert_eq!(owners.taken(RunId(9)).await.unwrap(), None);
}

#[tokio::test(start_paused = true)]
async fn a_take_holds_at_most_100_ops_in_a_submit() {
    let fake = Fake::default();
    for producer in 0..150 {
        let run = 3 + u64::try_from(producer % 2).unwrap();
        fake.put(&po(producer), &owned(run, &[]));
    }
    let owners = owners(&fake);
    let producers: Vec<ProducerId> = (0..150).map(ProducerId).collect();
    let read = owners.read(&producers).await.unwrap();
    let taken = owners
        .take(RunId(9), producers.into_iter().zip(read).collect())
        .await
        .unwrap();
    assert_eq!(taken.len(), 150);
    let sizes: Vec<usize> = puts(&fake).iter().map(Vec::len).collect();
    assert!(sizes.iter().all(|&n| n <= 100), "{sizes:?}");
    assert_eq!(sizes.iter().sum::<usize>(), 150 + 2 * sizes.len());
    for producer in 0..150 {
        assert_eq!(owner_of(&fake, producer).0, 9);
    }
}

#[tokio::test(start_paused = true)]
async fn a_take_that_aborts_reads_again_and_takes_from_the_new_owner() {
    let fake = Fake::default();
    fake.put(&po(1), &owned(3, &[]));
    let owners = owners(&fake);
    let read = owners.read(&[ProducerId(1)]).await.unwrap();
    fake.put(&po(1), &owned(4, &[(3, EPOCH_MS)]));
    let taken = owners
        .take(RunId(9), vec![(ProducerId(1), read[0].clone())])
        .await
        .unwrap();
    assert_eq!(taken, [(ProducerId(1), vec![RunId(3), RunId(4)])]);
    assert_eq!(owner_of(&fake, 1), (9, vec![(3, EPOCH_MS), (4, EPOCH_MS)]));
    assert!(fake.value(b"pt/4").is_some());
    assert_eq!(puts(&fake).len(), 2);
}

#[tokio::test(start_paused = true)]
async fn a_take_whose_outcome_is_unknown_is_read_again_and_not_sent_twice() {
    let fake = Fake::default();
    fake.put(&po(1), &owned(3, &[]));
    let owners = owners(&fake);
    let read: Vec<Option<Owner>> = owners.read(&[ProducerId(1)]).await.unwrap();
    fake.script([Step::Forget]);
    let taken = owners
        .take(RunId(9), vec![(ProducerId(1), read[0].clone())])
        .await
        .unwrap();
    assert_eq!(taken, [(ProducerId(1), vec![RunId(3)])]);
    assert_eq!(owner_of(&fake, 1), (9, vec![(3, EPOCH_MS)]));
    let txn_ids = fake.txn_ids();
    assert!(
        txn_ids.windows(2).all(|w| w[0] == w[1]),
        "one transaction, sent again"
    );
}

#[tokio::test(start_paused = true)]
async fn a_producer_found_owned_by_nobody_when_read_again_is_put_if_absent() {
    let fake = Fake::default();
    fake.put(&po(1), &owned(3, &[]));
    let owners = owners(&fake);
    let read = owners.read(&[ProducerId(1)]).await.unwrap();
    fake.delete(&po(1));
    let taken = owners
        .take(RunId(9), vec![(ProducerId(1), read[0].clone())])
        .await
        .unwrap();
    assert_eq!(taken, [(ProducerId(1), vec![])]);
    assert_eq!(owner_of(&fake, 1), (9, vec![]));
}

#[tokio::test(start_paused = true)]
async fn a_take_keeps_every_earlier_owner_from_the_first_replaced_in_the_last_5_minutes_on() {
    let fake = Fake::default();
    sleep(Duration::from_mins(10)).await;
    let now_ms = EPOCH_MS + 10 * MINUTE_MS;
    let edge = now_ms - 5 * MINUTE_MS;
    // Run 5 was replaced after run 2, by a run whose clock was behind, so its time looks older.
    // Leaving run 5 out while run 2 stays would rebuild the producer without its newer files.
    fake.put(
        &po(1),
        &owned(
            3,
            &[(1, edge - MINUTE_MS), (2, edge + 200), (5, edge - 150)],
        ),
    );
    let owners = owners(&fake);
    let read = owners.read(&[ProducerId(1)]).await.unwrap();
    let taken = owners
        .take(RunId(9), vec![(ProducerId(1), read[0].clone())])
        .await
        .unwrap();
    assert_eq!(taken, [(ProducerId(1), vec![RunId(2), RunId(5), RunId(3)])]);
    assert_eq!(
        owner_of(&fake, 1),
        (9, vec![(2, edge + 200), (5, edge - 150), (3, now_ms)])
    );
}

#[tokio::test(start_paused = true)]
async fn a_shorter_producer_history_keeps_fewer_earlier_owners() {
    let fake = Fake::default();
    sleep(Duration::from_mins(10)).await;
    let now_ms = EPOCH_MS + 10 * MINUTE_MS;
    let (two, one) = (now_ms - 2 * MINUTE_MS, now_ms - MINUTE_MS);
    fake.put(&po(1), &owned(3, &[(1, two), (2, one)]));
    let owners = owners_with(&fake, Duration::from_mins(1));
    let read = owners.read(&[ProducerId(1)]).await.unwrap();
    let taken = owners.take(RunId(9), vec![(ProducerId(1), read[0].clone())]);
    let taken = taken.await.unwrap();
    assert_eq!(taken, [(ProducerId(1), vec![RunId(2), RunId(3)])]);
    assert_eq!(owner_of(&fake, 1), (9, vec![(2, one), (3, now_ms)]));
}

#[tokio::test(start_paused = true)]
async fn the_producers_of_a_run_are_all_found_among_those_of_others() {
    let fake = Fake::default();
    // More of them than a page of a scan holds.
    for producer in 0..2_500 {
        let run = if producer % 2 == 0 { 7 } else { 77 };
        fake.put(&po(producer), &owned(run, &[(3, 500)]));
    }
    let mut found = owners(&fake).of_run(RunId(7)).await.unwrap();
    found.sort_by_key(|(producer, _)| *producer);
    let expected = (0..2_500).step_by(2).map(|producer| {
        let owner = Owner {
            run: RunId(7),
            earlier: vec![(RunId(3), 500)],
            version: fake.version(&po(producer)).unwrap(),
        };
        (ProducerId(producer), owner)
    });
    assert_eq!(found, expected.collect::<Vec<_>>());
}

#[tokio::test(start_paused = true)]
async fn owners_are_deleted_and_a_producer_taken_since_keeps_its_owner() {
    let fake = Fake::default();
    for producer in 0..100 {
        fake.put(&po(producer), &owned(7, &[]));
    }
    let owners = owners(&fake);
    let read = owners.of_run(RunId(7)).await.unwrap();
    for producer in [3, 99] {
        fake.put(&po(producer), &owned(9, &[(7, 500)]));
    }
    // The run took this one back meanwhile: it is not the one that was read.
    fake.put(&po(50), &owned(7, &[(9, 600)]));
    owners.forget(&read).await.unwrap();
    assert_eq!(fake.keys(b"po/"), [po(3), po(50), po(99)]);
    owners.forget(&read).await.unwrap();
    assert_eq!(fake.keys(b"po/").len(), 3, "safe to repeat");
}

#[tokio::test(start_paused = true)]
async fn a_delete_of_owners_ends_only_once_pulicat_answered() {
    let fake = Fake::default();
    fake.put(&po(1), &owned(7, &[]));
    let owners = owners(&fake);
    let read = owners.of_run(RunId(7)).await.unwrap();
    fake.cut_off(true);
    let away = fake.clone();
    tokio::spawn(async move {
        sleep(Duration::from_mins(3)).await;
        away.cut_off(false);
    });
    owners.forget(&read).await.unwrap();
    assert_eq!(fake.keys(b"po/").len(), 0);
}
