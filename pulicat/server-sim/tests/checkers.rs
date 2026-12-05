//! The checkers on hand-written histories: each broken one is flagged, each correct one passes.
use pulicat_core::{
    BatchId, Condition, DataEntry, Key, LogPos, Op, ReplicaId, Txn, TxnId, Value, Version,
};
use pulicat_server_sim::history::{AbortInfo, AbortKind};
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
