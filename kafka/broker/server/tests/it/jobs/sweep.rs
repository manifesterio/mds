//! What a run leaves behind when it is fenced: the sweep of the objects it put and never committed,
//! when, by whom and how often, a sweep that S3 stops halfway, and the delete of the run's own
//! records, which leaves its fence and what other runs took from it. The bucket panics when it is
//! listed, or asked to delete two objects in one call.
use crate::common::{EPOCH_MS, Fake, Fault, Serving, broker, counting};
use crate::jobs::collect::{code, deletes, name, run};
use crate::jobs::{FOR_EVER, MINUTE, at, delete_before, with_topics};
use crate::produce::{request, sending, sequenced};
use mds_kafka_broker_core::cluster::LiveBrokers;
use mds_kafka_broker_core::ids::{FileName, RunId, TopicNum, TopicPartition};
use mds_kafka_broker_storage::commits::{CommitError, Commits, FileCommit};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::values::{FenceValue, OwnerValue, RunValue, encode_counter};
use prost::Message as _;
use std::time::Duration;
use tokio::time::Instant;

/// A fake on which run 1 was fenced at the start. It had reserved the numbers up to `reserved` and
/// collected its files up to `collected`.
fn fenced(reserved: u64, collected: u64) -> Fake {
    let fake = Fake::default();
    let record = RunValue {
        reserved,
        collected,
        ..RunValue::default()
    };
    let fence = FenceValue {
        fenced_ms: EPOCH_MS,
        by_node: 8,
    };
    fake.put(b"runs", &encode_counter(1));
    fake.put(b"r/1", &record.encode_to_vec());
    fake.put(b"f/1", &fence.encode_to_vec());
    fake
}

/// The records of run 1 of these kinds that are left, by key.
fn left(fake: &Fake) -> Vec<String> {
    let kinds = ["r/1", "pt/1", "w/1/", "gc/1/", "f/1"];
    let keys = kinds.iter().flat_map(|kind| fake.keys(kind.as_bytes()));
    keys.map(|key| String::from_utf8(key).unwrap()).collect()
}

/// The run that owns `producer`, if one does.
fn owner(fake: &Fake, producer: i64) -> Option<u64> {
    let value = fake.value(format!("po/{producer}").as_bytes())?;
    Some(OwnerValue::decode(value.as_slice()).unwrap().run)
}

#[tokio::test(start_paused = true)]
async fn a_fenced_run_is_swept_once_and_goes_with_its_last_file_but_for_its_fence() {
    let first = Serving::start().await;
    let mut conn = first.connect().await;
    let topics = [
        ("t", &[MINUTE]),
        ("kept", &[FOR_EVER]),
        ("new", &[FOR_EVER]),
    ];
    with_topics(
        &mut conn,
        &topics.map(|(name, configs)| (name, &configs[..])),
    )
    .await;
    for (topic, producer) in [("t", 5), ("kept", 6)] {
        let answered = code(&mut conn, sending(topic, sequenced(producer, 0))).await;
        assert_eq!(answered, 0);
    }
    let refused = Some(&b"w/1/3"[..]);
    first.fake.fault_writes_of(refused, Fault::Refused);
    assert_ne!(code(&mut conn, request(1, "t", &[0], 1)).await, 0);
    first.fake.fault_writes_of(None, Fault::Refused);
    let orphan = name(&first, 3);
    first.task.abort();

    // The next run of the node fences this one, and takes producer 5 from it.
    let next = first.beside(0).await;
    let started = Instant::now();
    let mut conn = next.connect().await;
    let answered = code(&mut conn, sending("new", sequenced(5, 2))).await;
    assert_eq!(answered, 0);
    at(started, 3590).await;
    assert_eq!(deletes(&next), [1], "its records expired");
    assert!(next.bucket.object(&orphan).await.is_some());
    at(started, 3910).await;
    let never_committed: Vec<u64> = (3..=64).collect();
    let sent = [&[1, 1][..], &never_committed].concat();
    assert_eq!(deletes(&next), sent, "all but file 2");
    assert!(next.bucket.object(&orphan).await.is_none());
    assert!(run(&next).swept_ms.is_some());
    at(started, 4510).await;
    assert_eq!(deletes(&next), sent, "swept once");
    assert_eq!(left(&next.fake), ["r/1", "pt/1", "w/1/2", "f/1"]);
    assert_eq!(
        (owner(&next.fake, 5), owner(&next.fake, 6)),
        (Some(2), Some(1))
    );

    delete_before(&mut conn, "kept", 0, -1).await;
    at(started, 5710).await;
    assert_eq!(deletes(&next)[sent.len()..], [2]);
    assert_eq!(left(&next.fake), ["f/1"]);
    assert_eq!(
        (owner(&next.fake, 5), owner(&next.fake, 6)),
        (Some(2), None)
    );

    // A commit that the run sent before it was fenced arrives now.
    let slice = Slice {
        at: TopicPartition {
            topic: TopicNum(2),
            partition: 0,
        },
        start: 0,
        len: 9,
        records: 1,
    };
    let late = FileCommit {
        file: FileName {
            run: RunId(1),
            seq: 4,
        },
        bytes: 9,
        taken: None,
        claims: Vec::new(),
        slices: vec![slice],
        refused: Vec::new(),
    };
    let commits = Commits::new(next.fake.kv(Duration::from_secs(1), counting()));
    let answered = commits.commit(&late).await;
    assert!(matches!(answered, Err(CommitError::Fenced)), "{answered:?}");
    assert_eq!(left(&next.fake), ["f/1"]);
}

#[tokio::test(start_paused = true)]
async fn a_sweep_that_s3_stops_goes_on_after_the_last_hundred_it_finished() {
    // A file that is still needed holds the numbers after it back, so they are swept again.
    for (needed, collected) in [(None, 130), (Some(40), 30)] {
        let fake = fenced(250, 30);
        if let Some(seq) = needed {
            fake.put(format!("w/1/{seq}").as_bytes(), b"x");
        }
        let serving = Serving::on(&fake, 0, None).await;
        let started = Instant::now();
        let stuck = name(&serving, 150);
        serving.bucket.undeletable(&stuck, true);
        at(started, 3610).await;
        let sent = deletes(&serving);
        assert!(sent.contains(&150) && !sent.contains(&200), "{sent:?}");
        let record = run(&serving);
        assert_eq!((record.collected, record.swept_ms), (collected, None));
        serving.bucket.undeletable(&stuck, false);
        at(started, 3910).await;
        let again = (collected + 1..=250).filter(|&seq| Some(seq) != needed);
        let expected: Vec<u64> = again.collect();
        assert_eq!(deletes(&serving)[sent.len()..], expected);
        let rest: &[&str] = match needed {
            Some(_) => &["r/1", "w/1/40", "f/1"],
            None => &["f/1"],
        };
        assert_eq!(left(&fake), rest);
    }
}

#[tokio::test(start_paused = true)]
async fn only_its_owner_sweeps_a_fenced_run_and_at_most_8_objects_at_once() {
    let both = LiveBrokers::new(vec![broker(1, None), broker(2, None)]);
    let owner = both.run_owner(RunId(1)).unwrap().node_id.0;
    let first = Serving::on(&fenced(64, 0), 3 - owner, None).await;
    let started = Instant::now();
    first.bucket.slow_deletes(Duration::from_secs(2));
    at(started, 20).await;
    let _second = first.beside(owner).await;
    at(started, 3619).await;
    assert_eq!(deletes(&first), [0; 0], "the pass of the other broker");
    at(started, 3621).await;
    assert_eq!(deletes(&first), (1..=8).collect::<Vec<_>>());
    at(started, 3640).await;
    assert_eq!(deletes(&first), (1..=64).collect::<Vec<_>>());
    assert_eq!(left(&first.fake), ["f/1"]);
}

#[tokio::test(start_paused = true)]
async fn the_record_of_a_run_goes_last_so_that_a_cleanup_that_stops_is_gone_on_with() {
    let fake = fenced(64, 0);
    let owned = OwnerValue {
        run: 1,
        earlier: Vec::new(),
    };
    fake.put(b"po/5", &owned.encode_to_vec());
    let serving = Serving::on(&fake, 0, None).await;
    let started = Instant::now();
    fake.lose_writes_of(Some(b"po/5"));
    at(started, 3610).await;
    assert_eq!(left(&fake), ["r/1", "f/1"]);
    serving.task.abort();
    fake.lose_writes_of(None);
    let _next = serving.beside(0).await;
    at(started, 3950).await;
    assert_eq!(left(&fake), ["f/1"]);
    assert_eq!(owner(&fake, 5), None);
}
