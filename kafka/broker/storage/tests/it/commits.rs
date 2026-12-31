//! The commit of a file: its ops in order, how each abort ends, and a commit sent again until
//! pulicat answers it for certain.
use crate::common::{EPOCH_MS, Fake, Step, counting, start};
use mds_kafka_broker_core::ids::{
    FileName, IngestSeq, ProducerId, RunId, TopicNum, TopicPartition,
};
use mds_kafka_broker_storage::commits::{CommitError, Commits, CommittedFile, FileCommit};
use mds_kafka_broker_storage::files::Slice;
use mds_kafka_broker_storage::kv::{Cond, append, check, put};
use mds_kafka_broker_storage::values::{FileRecordValue, FileValue, OwnerValue, encode_counter};
use prost::Message as _;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tokio::time::sleep;
use tonic::Code;

const RETRY_FOR: Duration = Duration::from_secs(1);

const FILE: FileName = FileName {
    run: RunId(9),
    seq: 1,
};

fn at(topic: u64, partition: u32) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition,
    }
}

fn slice(at: TopicPartition, start: u64, len: u64, records: u32) -> Slice {
    Slice {
        at,
        start,
        len,
        records,
    }
}

/// A file of topics 17 and 18, partition 17-0 in two slices, the batch between them refused.
fn file() -> FileCommit {
    FileCommit {
        file: FILE,
        bytes: 300,
        taken: None,
        claims: vec![ProducerId(48_000), ProducerId(48_001)],
        slices: vec![
            slice(at(17, 0), 0, 100, 5),
            slice(at(17, 1), 100, 50, 2),
            slice(at(18, 0), 150, 100, 3),
            slice(at(17, 0), 250, 50, 1),
        ],
        refused: vec![2],
    }
}

/// A fake with topics 17 and 18, 4 files committed, and 10 records in partition 17-0.
fn cluster() -> Fake {
    let fake = Fake::default();
    fake.put(b"t/17", b"x");
    fake.put(b"t/18", b"x");
    fake.put(b"i", &encode_counter(4));
    fake.put(b"d/17/0/l", &encode_counter(10));
    fake
}

/// The record of `file()` when it is the 5th file, and the counters after it.
#[track_caller]
fn assert_stored_once(fake: &Fake, ingest: u64) {
    let counter = |key: &[u8]| fake.value(key).map(|v| String::from_utf8(v).unwrap());
    let expected = |n: u64| Some(String::from_utf8(encode_counter(n)).unwrap());
    assert_eq!(counter(b"i"), expected(ingest), "the ingest counter");
    assert_eq!(counter(b"d/17/0/l"), expected(16), "partition 17-0");
    assert_eq!(counter(b"d/17/1/l"), expected(2), "partition 17-1");
    assert_eq!(counter(b"d/18/0/l"), expected(3), "partition 18-0");
}

fn committed(ingest: u64) -> CommittedFile {
    CommittedFile {
        ingest: IngestSeq(ingest),
        ends: BTreeMap::from([(at(17, 0), 16), (at(17, 1), 2), (at(18, 0), 3)]),
    }
}

#[tokio::test(start_paused = true)]
async fn one_submit_puts_the_file_checks_the_fence_takes_and_topics_and_appends_its_record() {
    let fake = cluster();
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let done = commits.commit(&file()).await.unwrap();
    assert_eq!(done, committed(5));
    let record = FileValue {
        bytes: 300,
        created_ms: EPOCH_MS,
        dead_ms: None,
        refused: vec![2],
    };
    let owned = OwnerValue {
        run: 9,
        earlier: Vec::new(),
    }
    .encode_to_vec();
    let claims = vec![
        (b"po/48000".to_vec(), owned.clone(), Cond::Absent),
        (b"po/48001".to_vec(), owned.clone(), Cond::Absent),
    ];
    let also = vec![
        (b"d/17/0/l".to_vec(), 6),
        (b"d/17/1/l".to_vec(), 2),
        (b"d/18/0/l".to_vec(), 3),
    ];
    let expected = vec![
        put(b"w/9/1".to_vec(), record.encode_to_vec(), Cond::Absent),
        check(b"f/9".to_vec(), Cond::Absent),
        check(b"pt/9".to_vec(), Cond::Absent),
        check(b"t/17".to_vec(), Cond::Exists),
        check(b"t/18".to_vec(), Cond::Exists),
        append(
            b"i".to_vec(),
            FileRecordValue::from_slices(FILE, EPOCH_MS, &file().slices).encode_to_vec(),
            also,
            claims,
        ),
    ];
    assert_eq!(
        fake.submits(),
        vec![expected],
        "one Submit, its ops in this order"
    );
    assert_stored_once(&fake, 5);
    let stored = fake.value(b"i/00000000000000000005").unwrap();
    let (name, slices) = FileRecordValue::decode(stored.as_slice())
        .unwrap()
        .into_slices();
    assert_eq!((name, slices), (FILE, file().slices));
    assert_eq!(fake.value(b"po/48000"), Some(owned));
}

#[tokio::test(start_paused = true)]
async fn a_commit_checks_pt_at_the_version_known_and_aborts_once_a_producer_was_taken() {
    let fake = cluster();
    fake.put(b"pt/9", b"x");
    let known = fake.version(b"pt/9");
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let stale = commits.commit(&file()).await;
    let Err(CommitError::Taken) = stale else {
        panic!("expected Taken while pt/9 was thought absent, got {stale:?}");
    };
    assert_eq!(fake.value(b"w/9/1"), None, "nothing was written");
    let at_known = FileCommit {
        taken: known,
        ..file()
    };
    assert_eq!(commits.commit(&at_known).await.unwrap(), committed(5));
    let ops = &fake.submits()[1];
    assert_eq!(
        ops[2],
        check(b"pt/9".to_vec(), Cond::Version(known.unwrap()))
    );
}

#[tokio::test(start_paused = true)]
async fn a_claim_of_a_producer_owned_already_aborts_the_commit() {
    let fake = cluster();
    fake.put(b"po/48001", b"x");
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let claimed = commits.commit(&file()).await;
    let Err(CommitError::Claimed) = claimed else {
        panic!("expected Claimed, got {claimed:?}");
    };
    assert_eq!(
        fake.value(b"i"),
        Some(encode_counter(4)),
        "nothing was stored"
    );
    assert_eq!(fake.value(b"po/48000"), None);
}

#[tokio::test(start_paused = true)]
async fn a_fenced_run_or_a_deleted_topic_commits_nothing() {
    let fake = cluster();
    fake.put(b"f/9", b"x");
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let fenced = commits.commit(&file()).await;
    let Err(CommitError::Fenced) = fenced else {
        panic!("expected Fenced, got {fenced:?}");
    };

    let fake = cluster();
    fake.delete(b"t/18");
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let gone = commits.commit(&file()).await;
    let Err(CommitError::TopicGone(TopicNum(18))) = gone else {
        panic!("expected TopicGone(18), got {gone:?}");
    };
    assert_eq!(
        fake.value(b"i"),
        Some(encode_counter(4)),
        "nothing was stored"
    );
    assert_eq!(fake.value(b"w/9/1"), None);
}

#[tokio::test(start_paused = true)]
async fn a_file_committed_already_is_never_committed_again() {
    let fake = cluster();
    fake.put(b"w/9/1", b"x");
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let again = commits.commit(&file()).await;
    let Err(CommitError::AlreadyCommitted) = again else {
        panic!("expected AlreadyCommitted, got {again:?}");
    };
    assert_eq!(fake.value(b"i"), Some(encode_counter(4)));
}

#[tokio::test(start_paused = true)]
async fn a_commit_applied_whose_answer_was_lost_and_forgotten_is_already_committed() {
    let fake = cluster();
    fake.script([Step::Forget]);
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let lost = commits.commit(&file()).await;
    let Err(CommitError::AlreadyCommitted) = lost else {
        panic!("expected AlreadyCommitted, got {lost:?}");
    };
    assert_stored_once(&fake, 5);
}

#[tokio::test(start_paused = true)]
async fn a_lost_answer_that_pulicat_remembers_gives_the_offsets() {
    let fake = cluster();
    fake.script([Step::Lose]);
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    assert_eq!(commits.commit(&file()).await.unwrap(), committed(5));
    assert_stored_once(&fake, 5);
}

#[tokio::test(start_paused = true)]
async fn a_commit_never_applied_is_sent_again_until_it_is_stored_once() {
    let fake = cluster();
    fake.script((0..12).map(|_| Step::Fail(Code::Unavailable)));
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    assert_eq!(commits.commit(&file()).await.unwrap(), committed(5));
    assert_stored_once(&fake, 5);
    let submits: BTreeSet<Vec<u8>> = fake.txn_ids().into_iter().collect();
    assert!(
        submits.len() >= 2,
        "expected the commit sent again as a new Submit, got {} transaction ids",
        submits.len()
    );
}

#[tokio::test(start_paused = true)]
async fn a_late_copy_of_the_first_attempt_aborts_and_changes_nothing() {
    let fake = cluster();
    fake.slow_commits(Duration::from_secs(20));
    let commits = Commits::new(fake.kv(RETRY_FOR, counting()));
    let committing = tokio::spawn(async move { commits.commit(&file()).await });
    sleep(Duration::from_secs(1)).await;
    fake.slow_commits(Duration::ZERO);
    let done = committing.await.unwrap().unwrap();
    assert_eq!(done, committed(5), "the second Submit committed the file");
    sleep(Duration::from_secs(30)).await;
    assert_stored_once(&fake, 5);
    assert_eq!(fake.txn_ids().len(), 2, "the first copy and the second");
}

#[tokio::test(start_paused = true)]
async fn a_commit_waits_while_pulicat_does_not_answer() {
    let (fake, kv) = start(RETRY_FOR);
    fake.put(b"t/17", b"x");
    fake.cut_off(true);
    let commits = Commits::new(kv);
    let one = FileCommit {
        slices: vec![slice(at(17, 0), 0, 10, 1)],
        refused: Vec::new(),
        claims: Vec::new(),
        ..file()
    };
    let committing = tokio::spawn(async move { commits.commit(&one).await });
    sleep(Duration::from_secs(60)).await;
    assert!(
        !committing.is_finished(),
        "the commit gave up while pulicat was away"
    );
    fake.cut_off(false);
    let done = committing.await.unwrap().unwrap();
    assert_eq!(done.ingest, IngestSeq(1));
    assert_eq!(fake.value(b"i"), Some(encode_counter(1)));
}
