//! The checks of `invariants` on hand-made inputs: each broken input is flagged by the named
//! checker, each correct one passes.
use pulicat_core::{
    BatchId, BucketName, Chain, DEDUP_WINDOW, DataEntry, GarbageItem, Key, KeyPrefix, KvState,
    LogPos, LogletConfig, LogletId, Op, Publish, ReplicaId, SnapshotId, SnapshotLocation,
    SnapshotManifest, SnapshotWriter, StoreKey, TableName, Txn, TxnId, Value, WallTime,
};
use pulicat_server_sim::history::Violation;
use pulicat_server_sim::invariants::{
    Call, ChainHistory, Item, UploadTracker, check_answered, check_delete, check_grace,
    check_serving, check_snapshot_contents, check_snapshot_delete, uses_unbounded_channel,
};
use pulicat_server_sim::{Cond, Event, Outcome};
use std::collections::BTreeMap;

fn flagged(result: &Result<(), Violation>, checker: &str) {
    let violation = result.as_ref().expect_err("the input must be flagged");
    assert_eq!(violation.checker, checker, "{violation:?}");
}

fn config(name: &str) -> LogletConfig {
    LogletConfig::Dynamo {
        table: TableName::try_from(name.to_owned()).unwrap(),
    }
}

fn location() -> SnapshotLocation {
    SnapshotLocation {
        bucket: BucketName::try_from("snapshots".to_owned()).unwrap(),
        prefix: KeyPrefix::try_from("p".to_owned()).unwrap(),
    }
}

fn slot(loglet: u64, pos: u64) -> StoreKey {
    StoreKey::for_slot(LogletId::new(loglet), LogPos::new(pos))
}

/// A log of `n` entries, each putting a value of its own under one of two keys.
fn entries(n: u8) -> Vec<(LogPos, DataEntry)> {
    entries_tagged(n, b'v')
}

/// Like `entries`, with values that start with `tag`.
fn entries_tagged(n: u8, tag: u8) -> Vec<(LogPos, DataEntry)> {
    (0..n)
        .map(|i| {
            let key = Key::try_from(vec![b'k', i % 2]).unwrap();
            let op = Op::Put {
                key,
                value: Value::try_from(vec![tag, i]).unwrap(),
                cond: None,
            };
            let txn = Txn::new(TxnId::new([i + 1; 16]), vec![op]).unwrap();
            let batch = BatchId::new(ReplicaId::new(1), u64::from(i));
            (
                LogPos::new(u64::from(i)),
                DataEntry::new(batch, vec![txn]).unwrap(),
            )
        })
        .collect()
}

fn state_of(log: &[(LogPos, DataEntry)], upto: usize) -> KvState {
    let mut kv = KvState::new(DEDUP_WINDOW);
    for (pos, entry) in log.iter().take(upto) {
        kv.apply_entry(*pos, entry).unwrap();
    }
    kv
}

/// The parts of the snapshot object of `kv`, and the manifest that describes them.
fn object(kv: KvState, id: SnapshotId) -> (Vec<Vec<u8>>, SnapshotManifest) {
    let covers = kv.applied();
    let mut writer = SnapshotWriter::new(kv, id, 64);
    let parts: Vec<Vec<u8>> = writer.by_ref().collect();
    let (bytes, count, checksum) = writer.finish();
    let manifest = SnapshotManifest::new(id, covers, location(), bytes, count, checksum);
    (parts, manifest)
}

const SINCE: u64 = 1_000;
const GRACE: u64 = 500;

/// Loglet 1 covers positions 0..2 and is sealed; loglet 2 is the tail.
fn two_loglets() -> Chain {
    Chain::genesis(config("loglet"))
        .extended(config("loglet-b"), LogPos::new(2))
        .unwrap()
}

/// `two_loglets` after a snapshot covering 0..2 was written and published at time `SINCE`:
/// loglet 1 and nothing else is garbage, the snapshot is the published one.
fn after_snapshot(covered: &KvState) -> (Chain, SnapshotManifest) {
    let (attempt, id) = two_loglets()
        .with_attempt(WallTime::new(SINCE), location())
        .unwrap();
    let (_, manifest) = object(covered.clone(), id);
    let Publish::Next(next) = attempt.published(&manifest, WallTime::new(SINCE)) else {
        panic!("the snapshot must publish");
    };
    (next, manifest)
}

fn loglet_one(chain: &Chain) -> GarbageItem {
    chain
        .garbage()
        .iter()
        .map(|g| g.item().clone())
        .find(|i| matches!(i, GarbageItem::Loglet(_)))
        .expect("loglet 1 is garbage")
}

// ----- the chain history -----

#[test]
fn the_history_remembers_every_loglet_and_snapshot() {
    let log = entries(2);
    let (chain, manifest) = after_snapshot(&state_of(&log, 2));
    let history = ChainHistory::new(vec![Chain::genesis(config("loglet")), two_loglets(), chain]);
    let spans = history.segments();
    assert_eq!(
        spans.get(&LogletId::new(1)),
        Some(&(LogPos::new(0), Some(LogPos::new(2))))
    );
    assert_eq!(spans.get(&LogletId::new(2)), Some(&(LogPos::new(2), None)));
    assert_eq!(
        history.manifests().keys().copied().collect::<Vec<_>>(),
        [manifest.id()]
    );
}

// ----- trim touches only what the chain no longer references -----

#[test]
fn deleting_a_loglet_the_chain_dropped_is_allowed() {
    let (chain, _) = after_snapshot(&state_of(&entries(2), 2));
    let deleted = [slot(1, 0), slot(1, 1), slot(1, 2)];
    assert_eq!(check_delete(&chain, &deleted), Ok(()));
}

#[test]
fn deleting_a_slot_of_the_tail_loglet_is_flagged() {
    let (chain, _) = after_snapshot(&state_of(&entries(2), 2));
    flagged(
        &check_delete(&chain, &[slot(1, 0), slot(2, 2)]),
        "trim_referenced",
    );
}

#[test]
fn deleting_a_sealed_loglet_the_chain_still_lists_is_flagged() {
    flagged(
        &check_delete(&two_loglets(), &[slot(1, 0)]),
        "trim_referenced",
    );
}

#[test]
fn deleting_the_published_snapshot_is_flagged() {
    let (chain, manifest) = after_snapshot(&state_of(&entries(2), 2));
    flagged(
        &check_snapshot_delete(&chain, manifest.id()),
        "trim_referenced",
    );
    assert_eq!(check_snapshot_delete(&chain, SnapshotId::new(999)), Ok(()));
}

// ----- trim waits for the grace period -----

#[test]
fn an_item_is_deleted_only_when_marked_and_past_its_grace() {
    let (chain, _) = after_snapshot(&state_of(&entries(2), 2));
    let item = loglet_one(&chain);
    let marked = chain.marked(std::slice::from_ref(&item)).unwrap();
    let ripe = SINCE + GRACE;
    assert_eq!(
        check_grace(&marked, Item::Loglet(LogletId::new(1)), ripe, GRACE),
        Ok(())
    );
    flagged(
        &check_grace(&marked, Item::Loglet(LogletId::new(1)), ripe - 1, GRACE),
        "trim_grace",
    );
    flagged(
        &check_grace(&chain, Item::Loglet(LogletId::new(1)), ripe, GRACE),
        "trim_grace",
    );
}

#[test]
fn an_item_the_chain_already_forgot_may_be_deleted_again() {
    let (chain, _) = after_snapshot(&state_of(&entries(2), 2));
    let item = loglet_one(&chain);
    let marked = chain.marked(std::slice::from_ref(&item)).unwrap();
    let forgotten = marked.forgotten(&[item]).unwrap();
    assert_eq!(
        check_grace(&forgotten, Item::Loglet(LogletId::new(1)), 0, GRACE),
        Ok(())
    );
}

// ----- one snapshot at a time, one part at a time -----

fn id(n: u64) -> SnapshotId {
    SnapshotId::new(n)
}

#[test]
fn an_upload_that_runs_alone_is_allowed() {
    let mut t = UploadTracker::default();
    for call in [Call::Begin, Call::PutPart, Call::PutPart, Call::Complete] {
        assert_eq!(t.enter(call, id(1)), Ok(()));
        t.exit(call, id(1));
    }
    // An abandoned upload, then another.
    assert_eq!(t.enter(Call::Begin, id(2)), Ok(()));
    t.exit(Call::Begin, id(2));
    assert_eq!(t.enter(Call::Begin, id(3)), Ok(()));
    t.exit(Call::Begin, id(3));
    assert_eq!(t.enter(Call::PutPart, id(3)), Ok(()));
}

#[test]
fn a_second_upload_starting_while_one_is_in_a_call_is_flagged() {
    let mut t = UploadTracker::default();
    t.enter(Call::PutPart, id(1)).unwrap();
    flagged(&t.enter(Call::Begin, id(2)), "snapshot_gate");
}

#[test]
fn an_old_upload_carrying_on_after_a_new_one_began_is_flagged() {
    let mut t = UploadTracker::default();
    t.enter(Call::Begin, id(1)).unwrap();
    t.exit(Call::Begin, id(1));
    t.enter(Call::Begin, id(2)).unwrap();
    t.exit(Call::Begin, id(2));
    flagged(&t.enter(Call::PutPart, id(1)), "snapshot_gate");
    flagged(&t.enter(Call::Complete, id(1)), "snapshot_gate");
}

#[test]
fn two_parts_of_one_upload_in_flight_are_flagged() {
    let mut t = UploadTracker::default();
    t.enter(Call::Begin, id(1)).unwrap();
    t.exit(Call::Begin, id(1));
    t.enter(Call::PutPart, id(1)).unwrap();
    flagged(&t.enter(Call::PutPart, id(1)), "put_part_in_flight");
}

// ----- snapshot contents -----

fn published(log: &[(LogPos, DataEntry)], upto: usize, stored: KvState) -> Result<(), Violation> {
    let (chain, manifest) = after_snapshot(&state_of(log, upto));
    let (parts, _) = object(stored, manifest.id());
    let history = ChainHistory::new(vec![two_loglets(), chain]);
    let objects = BTreeMap::from([(manifest.id(), parts)]);
    check_snapshot_contents(&history, &objects, log)
}

#[test]
fn a_snapshot_that_holds_the_state_it_covers_passes() {
    let log = entries(3);
    assert_eq!(published(&log, 2, state_of(&log, 2)), Ok(()));
}

#[test]
fn a_snapshot_with_a_different_state_is_flagged() {
    let log = entries(3);
    // Stored with the state of one more entry than the manifest says it covers.
    flagged(&published(&log, 2, state_of(&log, 3)), "snapshot_contents");
    // Stored with a state that lacks an acknowledged write.
    flagged(&published(&log, 2, state_of(&log, 1)), "snapshot_contents");
}

#[test]
fn a_snapshot_of_a_state_the_log_never_had_is_flagged() {
    // The object and its manifest agree, and cover two entries, but not the two the log holds.
    let log = entries(3);
    let other = entries_tagged(3, b'x');
    let (chain, manifest) = after_snapshot(&state_of(&other, 2));
    let (parts, _) = object(state_of(&other, 2), manifest.id());
    let history = ChainHistory::new(vec![two_loglets(), chain]);
    let objects = BTreeMap::from([(manifest.id(), parts)]);
    flagged(
        &check_snapshot_contents(&history, &objects, &log),
        "snapshot_contents",
    );
}

#[test]
fn a_snapshot_object_with_a_part_missing_is_flagged() {
    let log = entries(3);
    let (chain, manifest) = after_snapshot(&state_of(&log, 3));
    let (mut parts, _) = object(state_of(&log, 3), manifest.id());
    assert!(parts.len() > 1, "the test needs a multi-part object");
    parts.pop();
    let history = ChainHistory::new(vec![two_loglets(), chain]);
    let objects = BTreeMap::from([(manifest.id(), parts)]);
    flagged(
        &check_snapshot_contents(&history, &objects, &log),
        "snapshot_contents",
    );
}

#[test]
fn a_published_snapshot_with_no_object_is_flagged() {
    let log = entries(3);
    let (chain, _) = after_snapshot(&state_of(&log, 2));
    let history = ChainHistory::new(vec![two_loglets(), chain]);
    flagged(
        &check_snapshot_contents(&history, &BTreeMap::new(), &log),
        "snapshot_contents",
    );
}

#[test]
fn a_snapshot_that_covers_more_than_the_log_holds_is_flagged() {
    let log = entries(3);
    let (chain, manifest) = after_snapshot(&state_of(&log, 3));
    let (parts, _) = object(state_of(&log, 3), manifest.id());
    let history = ChainHistory::new(vec![two_loglets(), chain]);
    let objects = BTreeMap::from([(manifest.id(), parts)]);
    flagged(
        &check_snapshot_contents(&history, &objects, &log[..1]),
        "snapshot_contents",
    );
}

// ----- every call is answered after the faults heal; every server serves -----

fn failed_read(start_ms: u64, end_ms: u64) -> Event {
    let outcome = Outcome::Failed("gave up".to_owned());
    Event::get(0, "k", None, (start_ms, end_ms), outcome)
}

#[test]
fn a_read_that_has_no_answer_long_after_the_heal_is_flagged() {
    assert!(check_answered(&[failed_read(100, 200)], 10_000).is_empty());
    let late = failed_read(20_000, 21_000);
    assert_eq!(check_answered(&[late], 10_000).len(), 1);
    // A read that started early and kept trying is lost once the patience ends.
    let long = failed_read(9_000, 80_000);
    let found = check_answered(&[long], 10_000);
    assert_eq!(found.first().map(|v| v.checker), Some("answered"));
}

#[test]
fn admin_calls_do_not_count_as_unanswered_reads() {
    let mut admin = failed_read(20_000, 21_000);
    admin.op = "trim";
    admin.keys.clear();
    assert!(check_answered(&[admin], 10_000).is_empty());
}

#[test]
fn a_server_that_is_not_serving_after_the_heal_is_flagged() {
    assert_eq!(
        check_serving(&BTreeMap::from([(0, true), (1, true)])),
        Ok(())
    );
    flagged(
        &check_serving(&BTreeMap::from([(0, true), (1, false)])),
        "available",
    );
}

// ----- resource gates -----

#[test]
fn an_unbounded_channel_is_recognised() {
    assert!(uses_unbounded_channel(
        "let (tx, rx) = mpsc::unbounded_channel();"
    ));
    assert!(uses_unbounded_channel(
        "use tokio::sync::mpsc::UnboundedSender;"
    ));
    assert!(!uses_unbounded_channel("let (tx, rx) = mpsc::channel(8);"));
    assert!(!uses_unbounded_channel(
        "// unbounded channels are not used here"
    ));
}

#[test]
fn the_server_holds_no_unbounded_channel() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../server/src");
    let mut scanned = 0;
    for entry in std::fs::read_dir(&dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "rs") {
            let source = std::fs::read_to_string(&path).unwrap();
            assert!(!uses_unbounded_channel(&source), "{}", path.display());
            scanned += 1;
        }
    }
    assert!(scanned >= 8, "only {scanned} source files found");
    let _ = Cond::None;
}
