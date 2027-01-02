//! What leaves the tables once nothing reads it: which lane-windows are sealed, how one that no
//! partition holds is freed, the queue of dead lane files and index objects and the way off it,
//! and the file records that go once they are split.
use crate::common::{Fake, Step};
use crate::compaction::{compaction, lane, lane_file_value, version};
use mds_kafka_broker_core::ids::IngestSeq;
use mds_kafka_broker_core::lanes::Window;
use mds_kafka_broker_storage::compaction::{Compaction, DeadObject, LaneWindow};
use mds_kafka_broker_storage::kv::{Cond, StoreError, check, delete};
use mds_kafka_broker_storage::values::{LaneWindowState, LaneWindowValue};
use prost::Message as _;
use pulicat_proto::v1::Op;

const BF9: &str = "lw/bf9/5907";

/// Ten minutes after a pass at 1,764,979,261,000.
const DUE_MS: u64 = 1_764_979_861_000;

fn sealed(index: &str) -> LaneWindowValue {
    LaneWindowValue {
        state: LaneWindowState::Sealed.into(),
        index: Some(index.to_owned()),
        index_bytes: 54_321,
        ..LaneWindowValue::default()
    }
}

/// A fake with the sealed lane-window of `bf9` in window 5907, and its record as read.
async fn with_sealed() -> (Fake, Compaction, LaneWindow) {
    let fake = Fake::default();
    fake.put(BF9.as_bytes(), &sealed("ix/bf9/5907/830").encode_to_vec());
    let compaction = compaction(&fake);
    let wanted = [(lane("bf9"), Window(5907))];
    let mut read = compaction.lane_windows(&wanted).await.unwrap();
    (fake, compaction, read.remove(0))
}

/// The names of `files` lane files of the lane-window, each of a job of its own from 812 on,
/// and then its index object.
fn objects(files: usize) -> Vec<String> {
    let files = (0..files).map(|n| format!("ln/bf9/5907/{}/0", 812 + n));
    files.chain(["ix/bf9/5907/830".to_owned()]).collect()
}

/// The put that queues `object`, due at `due_ms`.
fn queued(due_ms: u64, object: &str) -> Op {
    crate::compaction::set(&format!("gc/{due_ms:020}/{object}"), Vec::new())
}

fn keys_of(fake: &Fake, prefix: &str) -> Vec<String> {
    let keys = fake.keys(prefix.as_bytes()).into_iter();
    keys.map(|key| String::from_utf8(key).unwrap()).collect()
}

#[tokio::test(start_paused = true)]
async fn the_sealed_lane_windows_are_listed_over_more_than_one_page_and_no_other_is() {
    let fake = Fake::default();
    for window in 0..1_100_u64 {
        let index = format!("ix/bf9/{window}/830");
        let key = format!("lw/bf9/{window}");
        fake.put(key.as_bytes(), &sealed(&index).encode_to_vec());
    }
    let states = [
        LaneWindowState::Open,
        LaneWindowState::Merged,
        LaneWindowState::Sealing,
    ];
    for (window, state) in (2_000..).zip(states) {
        let record = LaneWindowValue {
            state: state.into(),
            files: vec![lane_file_value(812, 40_960)],
            ..LaneWindowValue::default()
        };
        fake.put(
            format!("lw/bs2/{window}").as_bytes(),
            &record.encode_to_vec(),
        );
    }
    let compaction = compaction(&fake);
    let scans = fake.scans();
    let found = compaction.sealed_windows().await.unwrap();
    let found: Vec<LaneWindow> = found.into_iter().map(Result::unwrap).collect();
    assert_eq!(fake.scans() - scans, 2, "pages");
    assert_eq!(found.len(), 1_100);
    let mut windows: Vec<u64> = found.iter().map(|record| record.window.0).collect();
    windows.sort_unstable();
    assert_eq!(windows, (0..1_100).collect::<Vec<u64>>());
    let one = found.iter().find(|record| record.window == Window(7));
    let one = one.unwrap();
    assert_eq!(
        (one.lane, one.state, one.index.as_deref(), one.index_bytes),
        (
            lane("bf9"),
            LaneWindowState::Sealed,
            Some("ix/bf9/7/830"),
            54_321
        )
    );
    assert_eq!(one.version, version(&fake, "lw/bf9/7"));

    // A record that does not decode comes as its error, beside the others.
    fake.put(b"lw/bf9/x", b"\xff");
    let read = compaction.sealed_windows().await.unwrap();
    assert_eq!(read.len(), 1_101);
    let [bad] = &read
        .iter()
        .filter(|record| record.is_err())
        .collect::<Vec<_>>()[..]
    else {
        panic!("expected one record that does not decode, got {read:?}");
    };
    let Err(StoreError::Corrupt { .. }) = bad else {
        panic!("expected Corrupt, got {bad:?}");
    };
}

#[tokio::test(start_paused = true)]
async fn a_free_queues_the_75_files_and_the_index_object_and_deletes_the_record_in_one_submit() {
    let (fake, compaction, held) = with_sealed().await;
    let objects = objects(75);
    let before = fake.submits().len();
    assert!(compaction.free(&held, &objects, DUE_MS).await.unwrap());
    let mut expected: Vec<Op> = objects.iter().map(|name| queued(DUE_MS, name)).collect();
    assert_eq!(expected.len(), 76);
    expected.push(delete(BF9.into(), Cond::Version(held.version)));
    assert_eq!(fake.submits().split_off(before), [expected]);
    assert_eq!(fake.value(BF9.as_bytes()), None);
    let queue = keys_of(&fake, "gc/");
    assert_eq!(queue.len(), 76);
    assert_eq!(queue[0], "gc/00000001764979861000/ix/bf9/5907/830");
    assert_eq!(queue[1], "gc/00000001764979861000/ln/bf9/5907/812/0");
}

#[tokio::test(start_paused = true)]
async fn each_submit_of_a_free_holds_99_objects_and_checks_the_record_and_the_last_deletes_it() {
    for (count, pages) in [(99, vec![99]), (100, vec![99, 1]), (199, vec![99, 99, 1])] {
        let (fake, compaction, held) = with_sealed().await;
        let objects = objects(count - 1);
        let before = fake.submits().len();
        assert!(compaction.free(&held, &objects, DUE_MS).await.unwrap());
        let sent = fake.submits().split_off(before);
        let sizes: Vec<usize> = sent.iter().map(|ops| ops.len() - 1).collect();
        assert_eq!(sizes, pages, "{count} objects");
        let mut names = objects.iter();
        for (n, ops) in sent.iter().enumerate() {
            let (end, puts) = ops.split_last().unwrap();
            let expected: Vec<Op> = names
                .by_ref()
                .take(puts.len())
                .map(|name| queued(DUE_MS, name))
                .collect();
            assert_eq!(puts, expected, "{count} objects, Submit {n}");
            let at_version = Cond::Version(held.version);
            let on_record = if n + 1 == sent.len() {
                delete(BF9.into(), at_version)
            } else {
                check(BF9.into(), at_version)
            };
            assert_eq!(*end, on_record, "{count} objects, Submit {n}");
        }
        assert_eq!(fake.keys(b"gc/").len(), count);
        assert_eq!(fake.value(BF9.as_bytes()), None);
    }
}

#[tokio::test(start_paused = true)]
async fn a_free_that_stopped_between_its_submits_is_sent_again_whole_and_ends_the_same() {
    let (fake, compaction, held) = with_sealed().await;
    let objects = objects(149);
    // The broker stops after the first Submit: the second is never applied.
    fake.lose_writes_of(Some(BF9.as_bytes()));
    let stopped = compaction.free(&held, &objects, DUE_MS).await;
    let Err(StoreError::OutcomeUnknown) = stopped else {
        panic!("expected OutcomeUnknown, got {stopped:?}");
    };
    fake.lose_writes_of(None);
    assert_eq!(fake.keys(b"gc/").len(), 99);
    assert_eq!(fake.version(BF9.as_bytes()), Some(held.version));

    // The next pass finds it free still, and queues all its objects, due later.
    let later = DUE_MS + 300_000;
    assert!(compaction.free(&held, &objects, later).await.unwrap());
    assert_eq!(fake.value(BF9.as_bytes()), None);
    let queue = keys_of(&fake, "gc/");
    assert_eq!(queue.len(), 99 + 150);
    for name in &objects {
        let key = format!("gc/{later:020}/{name}");
        assert!(queue.contains(&key), "{key}");
    }
    // Once the record is gone a free writes nothing.
    let before = fake.keys(b"").len();
    assert!(!compaction.free(&held, &objects, later + 1).await.unwrap());
    assert_eq!(fake.keys(b"").len(), before);
}

#[tokio::test(start_paused = true)]
async fn of_two_planners_that_free_a_lane_window_one_does_and_the_other_writes_nothing() {
    let (fake, first, held) = with_sealed().await;
    let second = compaction(&fake);
    let objects = objects(149);
    assert!(first.free(&held, &objects, DUE_MS).await.unwrap());
    let queue = keys_of(&fake, "gc/");
    assert!(!second.free(&held, &objects, DUE_MS + 7).await.unwrap());
    assert_eq!(keys_of(&fake, "gc/"), queue);
}

#[tokio::test(start_paused = true)]
async fn a_free_whose_answer_was_lost_is_done_once() {
    let (fake, compaction, held) = with_sealed().await;
    let objects = objects(75);
    fake.script([Step::Lose]);
    assert!(compaction.free(&held, &objects, DUE_MS).await.unwrap());
    assert_eq!(fake.keys(b"gc/").len(), 76);
    assert_eq!(fake.value(BF9.as_bytes()), None);

    // When pulicat has forgotten the first attempt, the outcome is unknown, and the record
    // says it: it is gone.
    let (fake, compaction, held) = with_sealed().await;
    fake.script([Step::Forget]);
    let unknown = compaction.free(&held, &objects, DUE_MS).await;
    let Err(StoreError::OutcomeUnknown) = unknown else {
        panic!("expected OutcomeUnknown, got {unknown:?}");
    };
    assert_eq!(fake.keys(b"gc/").len(), 76);
    assert_eq!(fake.value(BF9.as_bytes()), None);
}

fn dead(due_ms: u64, name: &str, upload_id: Option<&str>) -> DeadObject {
    DeadObject {
        due_ms,
        name: name.to_owned(),
        upload_id: upload_id.map(str::to_owned),
    }
}

fn queue(fake: &Fake, object: &DeadObject) {
    let key = format!("gc/{:020}/{}", object.due_ms, object.name);
    let upload = object.upload_id.clone().unwrap_or_default();
    fake.put(key.as_bytes(), upload.as_bytes());
}

#[tokio::test(start_paused = true)]
async fn the_due_objects_come_first_due_first_with_their_upload_ids_100_at_a_time() {
    let fake = Fake::default();
    let now_ms = 5_000;
    let mut due: Vec<DeadObject> = (0..120)
        .map(|n| dead(1_000 + n, &format!("ln/bf9/5907/{}/0", 900 - n), None))
        .collect();
    due[1].upload_id = Some("upload-1".to_owned());
    due.push(dead(now_ms, "ix/bf9/5907/830", None));
    for object in &due {
        queue(&fake, object);
    }
    queue(
        &fake,
        &dead(now_ms + 1, "ln/bf9/5908/999/0", Some("upload-2")),
    );
    // The queue of a run, with a file that is due.
    fake.put(b"gc/42/00000000000000000001/17", b"");
    let compaction = compaction(&fake);
    let scans = fake.scans();
    assert_eq!(compaction.due_objects(now_ms).await.unwrap(), due[..100]);
    assert_eq!(fake.scans() - scans, 1, "pages");
    assert_eq!(compaction.due_objects(999).await.unwrap(), []);
    assert_eq!(compaction.due_objects(1_001).await.unwrap(), due[..2]);

    // The collected ones leave the queue in one Submit, and the next page follows.
    let before = fake.submits().len();
    compaction.collected(&due[..100]).await.unwrap();
    let sent = fake.submits().split_off(before);
    let gone = |object: &DeadObject| {
        let key = format!("gc/{:020}/{}", object.due_ms, object.name);
        delete(key.into(), Cond::Unconditional)
    };
    assert_eq!(sent, [due[..100].iter().map(gone).collect::<Vec<Op>>()]);
    assert_eq!(compaction.due_objects(now_ms).await.unwrap(), due[100..]);
    compaction.collected(&due[100..]).await.unwrap();
    // Collected again, as after an answer that was lost: nothing else goes.
    compaction.collected(&due[100..]).await.unwrap();
    assert_eq!(compaction.due_objects(now_ms).await.unwrap(), []);
    let left = [
        "gc/00000000000000005001/ln/bf9/5908/999/0",
        "gc/42/00000000000000000001/17",
    ];
    assert_eq!(keys_of(&fake, "gc/"), left);
    assert_eq!(
        compaction.due_objects(u64::MAX).await.unwrap(),
        [dead(now_ms + 1, "ln/bf9/5908/999/0", Some("upload-2"))]
    );
}

#[tokio::test(start_paused = true)]
async fn a_key_of_the_queue_that_names_no_lane_file_or_index_object_is_corrupt() {
    let fake = Fake::default();
    fake.put(b"gc/00000000000000000001/wal/42/17", b"");
    let read = compaction(&fake).due_objects(5_000).await;
    let Err(StoreError::Corrupt { .. }) = read else {
        panic!("expected Corrupt, got {read:?}");
    };
}

/// The numbers of the file records left.
fn records(fake: &Fake) -> Vec<u64> {
    let number = |key: &Vec<u8>| std::str::from_utf8(&key[2..]).unwrap().parse().unwrap();
    fake.keys(b"i/").iter().map(number).collect()
}

#[tokio::test(start_paused = true)]
async fn the_file_records_up_to_the_watermark_go_oldest_first_100_a_submit_and_none_past_it() {
    let fake = Fake::default();
    for seq in 8_651..=8_910_u64 {
        fake.put(format!("i/{seq:020}").as_bytes(), b"record");
    }
    fake.put(b"i", b"00000000000000008910");
    let compaction = compaction(&fake);
    let through = IngestSeq(8_900);
    let before = fake.submits().len();
    assert!(compaction.trim(through).await.unwrap());
    let sent = fake.submits().split_off(before);
    let gone = |seq: u64| delete(format!("i/{seq:020}").into(), Cond::Unconditional);
    assert_eq!(sent, [(8_651..=8_750).map(gone).collect::<Vec<Op>>()]);
    assert_eq!(records(&fake), (8_751..=8_910).collect::<Vec<u64>>());
    assert!(compaction.trim(through).await.unwrap());
    assert_eq!(records(&fake), (8_851..=8_910).collect::<Vec<u64>>());
    assert!(!compaction.trim(through).await.unwrap(), "none is left");
    assert_eq!(records(&fake), (8_901..=8_910).collect::<Vec<u64>>());

    // Sent again it changes nothing, and makes no Submit.
    let before = fake.submits().len();
    assert!(!compaction.trim(through).await.unwrap());
    assert!(!compaction.trim(IngestSeq(0)).await.unwrap());
    assert_eq!(fake.submits().len(), before);
    assert_eq!(records(&fake), (8_901..=8_910).collect::<Vec<u64>>());
    assert_eq!(fake.value(b"i").unwrap(), b"00000000000000008910");
}
