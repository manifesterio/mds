//! The checkers on hand-written histories: each broken one is flagged, each correct one passes.
use pulicat_core::{
    BatchId, Condition, CounterKey, DataEntry, Key, LogPos, Op, PutIf, ReplicaId, Txn, TxnId,
    Value, Version,
};
use pulicat_server_sim::history::{AbortInfo, AbortKind, PageItem, ScanAsk, ScanFrom, Sent};
use pulicat_server_sim::lin::check_linearizable;
use pulicat_server_sim::reference::check_reference;
use pulicat_server_sim::{Cond, Event, Outcome, Write};

fn id(n: u8) -> [u8; 16] {
    [n; 16]
}

fn write(value: &str, cond: Cond) -> Write {
    Write {
        value: value.as_bytes().to_vec(),
        cond,
    }
}

/// A put by `client` of `value` under `key`, sent as transaction `txn`.
fn put(
    client: usize,
    value: &str,
    cond: Cond,
    txn: u8,
    span: (u64, u64),
    outcome: Outcome,
) -> Event {
    Event::put(
        client,
        "k",
        write(value, cond),
        vec![id(txn)],
        span,
        outcome,
    )
}

fn committed(pos: u64) -> Outcome {
    Outcome::Committed { pos, idx: 0 }
}

fn key_exists() -> Outcome {
    Outcome::Aborted(AbortInfo {
        failed_op: 0,
        kind: AbortKind::KeyExists,
    })
}

/// A linearizable read that found `value`, written at `(version, 0)`, and reflects `at`.
fn read(client: usize, span: (u64, u64), at: u64, found: Option<(&str, u64)>) -> Event {
    let outcome = Outcome::Value {
        at,
        version: found.map(|(_, pos)| (pos, 0)),
        value: found.map(|(v, _)| v.as_bytes().to_vec()),
    };
    Event::get(client, "k", None, span, outcome)
}

fn at_least(client: usize, floor: u64, span: (u64, u64), at: u64, v: Option<(&str, u64)>) -> Event {
    let mut event = read(client, span, at, v);
    event.op = "get_at_least";
    event.floor = Some(floor);
    event
}

fn flagged(result: &Result<(), pulicat_server_sim::Violation>, checker: &str) {
    let violation = result.as_ref().expect_err("the history must be flagged");
    assert_eq!(violation.checker, checker, "{violation:?}");
}

// ----- linearizability -----

#[test]
fn a_correct_concurrent_history_is_linearizable() {
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        put(1, "b", Cond::None, 2, (5, 15), committed(1)),
        read(2, (6, 8), 0, None),
        read(2, (12, 14), 1, Some(("a", 0))),
        read(2, (16, 20), 2, Some(("b", 1))),
        put(3, "c", Cond::NotExists, 3, (30, 40), key_exists()),
        put(3, "d", Cond::Exists, 4, (50, 60), committed(2)),
    ];
    assert_eq!(check_linearizable(&history), Ok(()));
}

#[test]
fn a_stale_linearizable_read_is_flagged() {
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        read(1, (20, 30), 0, None),
    ];
    flagged(&check_linearizable(&history), "linearizability");
}

#[test]
fn a_read_of_the_future_is_flagged() {
    let history = [
        read(1, (0, 10), 1, Some(("a", 0))),
        put(0, "a", Cond::None, 1, (20, 30), committed(0)),
    ];
    flagged(&check_linearizable(&history), "linearizability");
}

#[test]
fn a_lost_commit_is_flagged() {
    // The first put was acknowledged, so a later not-exists put cannot also commit.
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        put(1, "b", Cond::NotExists, 2, (20, 30), committed(1)),
    ];
    flagged(&check_linearizable(&history), "linearizability");
}

#[test]
fn a_duplicated_commit_is_flagged() {
    // `a` is written once, yet it is read again after `b` replaced it.
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        put(1, "b", Cond::None, 2, (20, 30), committed(1)),
        read(2, (40, 50), 2, Some(("a", 0))),
    ];
    flagged(&check_linearizable(&history), "linearizability");
}

#[test]
fn an_unknown_submit_may_land_anywhere_after_it_started_or_not_at_all() {
    let unknown = put(0, "a", Cond::None, 1, (0, 10), Outcome::Unknown);
    let seen = [unknown.clone(), read(1, (100, 110), 1, Some(("a", 0)))];
    assert_eq!(check_linearizable(&seen), Ok(()));
    let unseen = [unknown.clone(), read(1, (100, 110), 0, None)];
    assert_eq!(check_linearizable(&unseen), Ok(()));
    // Once seen it stays: nothing else writes `k`.
    let vanished = [
        unknown,
        read(1, (100, 110), 1, Some(("a", 0))),
        read(1, (120, 130), 1, None),
    ];
    flagged(&check_linearizable(&vanished), "linearizability");
}

#[test]
fn a_version_condition_holds_only_while_that_write_is_current() {
    let on_a = || Cond::Version {
        pos: 0,
        idx: 0,
        written: b"a".to_vec(),
    };
    let first = put(0, "a", Cond::None, 1, (0, 10), committed(0));
    let replace = put(0, "b", on_a(), 2, (20, 30), committed(1));
    assert_eq!(
        check_linearizable(&[first.clone(), replace.clone()]),
        Ok(())
    );
    let stale = put(1, "c", on_a(), 3, (40, 50), committed(2));
    flagged(
        &check_linearizable(&[first.clone(), replace.clone(), stale]),
        "linearizability",
    );
    let refused = put(
        1,
        "c",
        on_a(),
        3,
        (40, 50),
        Outcome::Aborted(AbortInfo {
            failed_op: 0,
            kind: AbortKind::VersionMismatch(Some((1, 0))),
        }),
    );
    assert_eq!(check_linearizable(&[first, replace, refused]), Ok(()));
}

// ----- the reference check -----

fn txn(n: u8, value: &str, cond: Option<Condition>) -> Txn {
    let op = Op::Put {
        key: Key::try_from(b"k".to_vec()).unwrap(),
        value: Value::try_from(value.as_bytes().to_vec()).unwrap(),
        cond,
    };
    Txn::new(TxnId::new(id(n)), vec![op]).unwrap()
}

fn log(entries: Vec<Vec<Txn>>) -> Vec<(LogPos, DataEntry)> {
    entries
        .into_iter()
        .enumerate()
        .map(|(pos, txns)| {
            let batch = BatchId::new(ReplicaId::new(1), pos as u64);
            (
                LogPos::new(pos as u64),
                DataEntry::new(batch, txns).unwrap(),
            )
        })
        .collect()
}

fn reference(
    history: &[Event],
    log: &[(LogPos, DataEntry)],
) -> Result<(), pulicat_server_sim::Violation> {
    check_reference(history, log).map(|_| ())
}

#[test]
fn a_history_that_matches_the_log_passes_the_reference_check() {
    let log = log(vec![
        vec![txn(1, "a", None)],
        vec![txn(2, "b", Some(Condition::NotExists))],
    ]);
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        put(1, "b", Cond::NotExists, 2, (20, 30), key_exists()),
        read(2, (40, 50), 2, Some(("a", 0))),
        at_least(2, 0, (40, 50), 1, Some(("a", 0))),
    ];
    assert_eq!(reference(&history, &log), Ok(()));
}

#[test]
fn a_commit_missing_from_the_log_is_flagged() {
    let history = [put(0, "a", Cond::None, 1, (0, 10), committed(0))];
    flagged(&reference(&history, &[]), "reference");
}

#[test]
fn a_commit_applied_twice_is_flagged() {
    // The same value went into the log under two transaction ids.
    let log = log(vec![vec![txn(1, "a", None)], vec![txn(2, "a", None)]]);
    let mut event = put(0, "a", Cond::None, 1, (0, 10), committed(1));
    event.txn_ids.push(id(2));
    flagged(&reference(&[event], &log), "reference");
}

#[test]
fn a_stale_linearizable_read_is_flagged_by_the_reference_check() {
    let log = log(vec![vec![txn(1, "a", None)]]);
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        read(1, (20, 30), 0, None),
    ];
    flagged(&reference(&history, &log), "reference");
}

#[test]
fn a_read_of_the_future_is_flagged_by_the_reference_check() {
    // The write started at 50 but a read that ended at 10 already reflects it.
    let log = log(vec![vec![txn(1, "a", None)]]);
    let history = [
        read(1, (0, 10), 1, Some(("a", 0))),
        put(0, "a", Cond::None, 1, (50, 60), committed(0)),
    ];
    flagged(&reference(&history, &log), "reference");
}

#[test]
fn an_at_least_read_below_its_floor_is_flagged() {
    let log = log(vec![vec![txn(1, "a", None)]]);
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        at_least(1, 1, (20, 30), 1, Some(("a", 0))),
    ];
    flagged(&reference(&history, &log), "reference");
}

#[test]
fn a_read_that_differs_from_the_log_at_its_position_is_flagged() {
    let log = log(vec![vec![txn(1, "a", None)]]);
    let history = [
        put(0, "a", Cond::None, 1, (0, 10), committed(0)),
        read(1, (20, 30), 1, Some(("z", 0))),
    ];
    flagged(&reference(&history, &log), "reference");
}

#[test]
fn a_transaction_no_client_sent_is_flagged() {
    let log = log(vec![vec![txn(9, "ghost", None)]]);
    flagged(&reference(&[], &log), "reference");
}

#[test]
fn a_reply_with_the_wrong_position_is_flagged() {
    let log = log(vec![vec![txn(1, "a", None)]]);
    let history = [put(0, "a", Cond::None, 1, (0, 10), committed(5))];
    flagged(&reference(&history, &log), "reference");
    let _ = Version::new(LogPos::new(0), 0);
}

// ----- appends and scans in the reference check -----

fn append_txn(n: u8, key: &str, value: &str, by: u64) -> Txn {
    let op = Op::Append {
        key: pulicat_core::CounterKey::try_from(key.as_bytes().to_vec()).unwrap(),
        value: Value::try_from(value.as_bytes().to_vec()).unwrap(),
        n: std::num::NonZeroU64::new(by).unwrap(),
        also: vec![],
        put_if: vec![],
    };
    Txn::new(TxnId::new(id(n)), vec![op]).unwrap()
}

/// An append of 1 to `q` that also adds `also` and writes `put_if`, as transaction `n`.
fn append_with(n: u8, also: &[(&str, u64)], put_if: Vec<PutIf>) -> Txn {
    let counter = |key: &str| CounterKey::try_from(key.as_bytes().to_vec()).unwrap();
    let op = Op::Append {
        key: counter("q"),
        value: Value::try_from(b"a".to_vec()).unwrap(),
        n: std::num::NonZeroU64::new(1).unwrap(),
        also: also
            .iter()
            .map(|(key, by)| (counter(key), std::num::NonZeroU64::new(*by).unwrap()))
            .collect(),
        put_if,
    };
    Txn::new(TxnId::new(id(n)), vec![op]).unwrap()
}

/// An append of `by` to `key`, sent as transaction `txn`, and what the client was told.
fn append(client: usize, key: &str, txn: u8, span: (u64, u64), outcome: Outcome) -> Event {
    let mut event = put(client, "x", Cond::None, txn, span, outcome);
    event.op = "txn";
    event.keys.clear();
    event.write = None;
    event.sent = vec![Sent::Append {
        key: key.to_owned(),
        n: 1,
        also: Vec::new(),
        put_if: Vec::new(),
    }];
    event
}

fn counted(pos: u64, counters: &[u64]) -> Event {
    let mut event = append(0, "q", 1, (0, 10), committed(pos));
    event.counters = counters.to_vec();
    event
}

#[test]
fn append_counters_that_match_the_log_pass_the_reference_check() {
    let log = log(vec![vec![append_txn(1, "q", "a", 3)]]);
    assert_eq!(reference(&[counted(0, &[3])], &log), Ok(()));
}

#[test]
fn an_append_counter_that_differs_from_the_log_is_flagged() {
    let log = log(vec![vec![append_txn(1, "q", "a", 3)]]);
    flagged(&reference(&[counted(0, &[4])], &log), "reference");
    flagged(&reference(&[counted(0, &[])], &log), "reference");
}

#[test]
fn an_append_abort_must_be_the_one_the_log_gave() {
    // `k` holds `abc`, which is not a counter, so the second transaction aborts.
    let first = log(vec![
        vec![txn(1, "abc", None)],
        vec![append_txn(2, "k", "a", 1)],
    ]);
    let aborted = |kind| {
        let outcome = Outcome::Aborted(AbortInfo { failed_op: 0, kind });
        append(1, "k", 2, (20, 30), outcome)
    };
    let sent = put(0, "abc", Cond::None, 1, (0, 10), committed(0));
    let right = [sent.clone(), aborted(AbortKind::NotACounter)];
    assert_eq!(reference(&right, &first), Ok(()));
    let wrong = [sent, aborted(AbortKind::CounterOverflow)];
    flagged(&reference(&wrong, &first), "reference");
}

#[test]
fn the_counters_of_an_append_with_also_items_are_all_checked() {
    let log = log(vec![vec![append_with(1, &[("x", 2), ("y", 5)], vec![])]]);
    assert_eq!(reference(&[counted(0, &[1, 2, 5])], &log), Ok(()));
    for wrong in [&[1, 3, 5][..], &[1, 2, 6], &[1, 2], &[1, 5, 2]] {
        flagged(&reference(&[counted(0, wrong)], &log), "reference");
    }
}

#[test]
fn an_abort_by_an_also_counter_or_a_put_if_must_be_the_one_the_log_gave() {
    let key = |s: &str| Key::try_from(s.as_bytes().to_vec()).unwrap();
    let held = put(0, "k", Cond::None, 1, (0, 10), committed(0));
    let aborted = |kind| {
        let outcome = Outcome::Aborted(AbortInfo { failed_op: 0, kind });
        append(1, "q", 2, (20, 30), outcome)
    };
    // `k` holds `abc`, which is not a counter, so adding to it as an `also` counter aborts.
    let also = log(vec![
        vec![txn(1, "abc", None)],
        vec![append_with(2, &[("k", 1)], vec![])],
    ]);
    let right = [held.clone(), aborted(AbortKind::NotACounter)];
    assert_eq!(reference(&right, &also), Ok(()));
    let wrong = [held.clone(), aborted(AbortKind::KeyExists)];
    flagged(&reference(&wrong, &also), "reference");
    // `k` exists, so a `put_if` that needs it absent aborts.
    let guard = PutIf {
        key: key("k"),
        cond: Condition::NotExists,
        value: Value::try_from(b"p".to_vec()).unwrap(),
    };
    let put_if = log(vec![
        vec![txn(1, "v", None)],
        vec![append_with(2, &[], vec![guard])],
    ]);
    let right = [held.clone(), aborted(AbortKind::KeyExists)];
    assert_eq!(reference(&right, &put_if), Ok(()));
    let wrong = [held, aborted(AbortKind::KeyMissing)];
    flagged(&reference(&wrong, &put_if), "reference");
}

fn page(
    client: usize,
    op: &'static str,
    span: (u64, u64),
    at: u64,
    items: &[(&str, u64)],
    cursor: Option<&str>,
) -> Event {
    let items: Vec<PageItem> = items
        .iter()
        .map(|(key, pos)| (key.as_bytes().to_vec(), (*pos, 0), b"a".to_vec()))
        .collect();
    let outcome = Outcome::Page {
        at,
        items,
        cursor: cursor.map(|c| c.as_bytes().to_vec()),
    };
    let mut event = Event::get(client, "", None, span, outcome);
    event.keys.clear();
    event.op = op;
    event.scan = Some(ScanAsk {
        prefix: b"q/".to_vec(),
        start: None,
        limit: 2,
    });
    event
}

fn two_entries() -> Vec<(LogPos, DataEntry)> {
    log(vec![
        vec![append_txn(1, "q", "a", 1)],
        vec![append_txn(2, "q", "a", 1)],
        vec![append_txn(3, "q", "a", 1)],
    ])
}

const E1: &str = "q/00000000000000000001";
const E2: &str = "q/00000000000000000002";

fn sent_all() -> Vec<Event> {
    (0..3_u8)
        .map(|n| {
            let span = (u64::from(n), u64::from(n) + 1);
            let mut event = append(0, "q", n + 1, span, committed(u64::from(n)));
            event.counters = vec![u64::from(n) + 1];
            event
        })
        .collect()
}

#[test]
fn a_scan_page_that_matches_the_log_passes() {
    let mut history = sent_all();
    history.push(page(
        1,
        "scan_linearizable",
        (50, 60),
        3,
        &[(E1, 0), (E2, 1)],
        Some(E2),
    ));
    assert_eq!(reference(&history, &two_entries()), Ok(()));
    let mut early = sent_all();
    early.push(page(1, "scan_stale", (50, 60), 1, &[(E1, 0)], None));
    assert_eq!(reference(&early, &two_entries()), Ok(()));
}

#[test]
fn a_scan_page_missing_an_item_is_flagged() {
    let mut history = sent_all();
    history.push(page(
        1,
        "scan_linearizable",
        (50, 60),
        3,
        &[(E1, 0)],
        Some(E1),
    ));
    flagged(&reference(&history, &two_entries()), "reference");
}

#[test]
fn a_scan_page_with_the_wrong_cursor_is_flagged() {
    let mut history = sent_all();
    history.push(page(
        1,
        "scan_linearizable",
        (50, 60),
        3,
        &[(E1, 0), (E2, 1)],
        None,
    ));
    flagged(&reference(&history, &two_entries()), "reference");
}

#[test]
fn a_stale_linearizable_scan_is_flagged() {
    let mut history = sent_all();
    history.push(page(1, "scan_linearizable", (50, 60), 1, &[(E1, 0)], None));
    flagged(&reference(&history, &two_entries()), "reference");
}

#[test]
fn an_at_least_scan_below_its_floor_is_flagged() {
    let mut history = sent_all();
    let mut scan = page(1, "scan_at_least", (50, 60), 1, &[(E1, 0)], None);
    scan.floor = Some(2);
    history.push(scan);
    flagged(&reference(&history, &two_entries()), "reference");
}

#[test]
fn a_scan_that_continues_after_a_cursor_is_checked_from_there() {
    let mut history = sent_all();
    let mut next = page(
        1,
        "scan_linearizable",
        (50, 60),
        3,
        &[("q/00000000000000000003", 2)],
        None,
    );
    next.scan = Some(ScanAsk {
        prefix: b"q/".to_vec(),
        start: Some(ScanFrom::After(E2.as_bytes().to_vec())),
        limit: 2,
    });
    history.push(next);
    assert_eq!(reference(&history, &two_entries()), Ok(()));
}
