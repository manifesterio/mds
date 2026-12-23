//! How a group's writes end: committed, refused, too large, not answered in time, or fenced.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{
    Action, Answer, Event, Outcome, Request, State, Timer, WriteId,
};
use mds_kafka_protocol::ErrorCode;

const THREE: [&str; 3] = ["c1", "c2", "c3"];
const ALL_ASSIGNED: [(&str, &str); 3] = [("c1", "a1"), ("c2", "a2"), ("c3", "a3")];

fn write_timer_of(number: u64) -> Timer {
    Timer::Write(WriteId(number))
}

/// A group of three in generation 8 whose leader has synced: write 1 is out, `c2` and `c3` wait.
fn writing() -> Machine {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    m.send(3, sync("c3", 8, &[]));
    m.send(1, sync("c1", 8, &ALL_ASSIGNED));
    m
}

fn all_rebalance_in_progress() -> Vec<Action> {
    let answered = |n: u64| {
        [
            start_session(&format!("c{n}")),
            answer(n, sync_error(ErrorCode::RebalanceInProgress)),
        ]
    };
    (1..=3).flat_map(answered).collect()
}

#[test]
fn a_generation_too_large_to_store_is_answered_unknown_server_error_and_a_rebalance_starts() {
    let mut m = writing();
    assert_eq!(
        m.written(1, Outcome::TooLarge),
        [
            stop_write_timer(1),
            start_session("c1"),
            answer(1, sync_error(ErrorCode::UnknownServerError)),
            start_session("c2"),
            answer(2, sync_error(ErrorCode::UnknownServerError)),
            start_session("c3"),
            answer(3, sync_error(ErrorCode::UnknownServerError)),
            start(Timer::Join, REBALANCE),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_generation_write_that_does_not_answer_in_time_answers_the_waiting_syncs_and_keeps_waiting() {
    let mut m = writing();
    assert_eq!(m.fire(write_timer_of(1)), all_rebalance_in_progress());
    assert_eq!(m.state(), State::CompletingRebalance);
    assert_eq!(m.written(1, Outcome::Committed), []);
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn a_late_failure_of_a_generation_write_starts_a_rebalance_without_answering_again() {
    let mut m = writing();
    m.fire(write_timer_of(1));
    assert_eq!(
        m.written(1, Outcome::Unavailable),
        [start(Timer::Join, REBALANCE)]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_late_success_of_a_generation_write_changes_nothing_when_the_group_has_moved_on() {
    let mut m = writing();
    m.fire(write_timer_of(1));
    m.send(9, leave(&["c3"]));
    assert_eq!(m.state(), State::PreparingRebalance);
    assert_eq!(m.written(1, Outcome::Committed), []);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_write_of_a_generation_that_was_replaced_by_a_rebalance_does_nothing_when_it_lands() {
    let mut m = writing();
    m.send(9, leave(&["c3"]));
    assert_eq!(m.state(), State::PreparingRebalance);
    assert_eq!(m.written(1, Outcome::Committed), [stop_write_timer(1)]);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_fenced_generation_write_answers_every_waiting_sync_and_stops_every_timer() {
    let mut m = writing();
    assert_eq!(
        m.written(1, Outcome::Fenced),
        [
            answer(1, sync_error(ErrorCode::NotCoordinator)),
            answer(2, sync_error(ErrorCode::NotCoordinator)),
            answer(3, sync_error(ErrorCode::NotCoordinator)),
            stop(session("c1")),
            stop(session("c2")),
            stop(session("c3")),
            stop(write_timer_of(1)),
            Action::Forget,
        ]
    );
}

#[test]
fn an_empty_group_write_that_fails_is_carried_on_and_the_group_stays_empty() {
    for outcome in [Outcome::Committed, Outcome::Unavailable, Outcome::TooLarge] {
        let mut m = Machine::stable(&["c1"]);
        m.fire(session("c1"));
        assert_eq!(m.written(1, outcome), [stop_write_timer(1)]);
        assert_eq!(m.state(), State::Empty);
    }
}

#[test]
fn an_empty_group_whose_write_failed_is_written_again_after_a_retention_pass_and_then_rests() {
    let mut m = Machine::stable(&["c1"]);
    let emptied = m.fire(session("c1"));
    let Some(Action::Write(_, empty)) = emptied.iter().find(|a| matches!(a, Action::Write(..)))
    else {
        panic!("the Empty group is written: {emptied:?}");
    };
    m.written(1, Outcome::Unavailable);
    assert!(!m.group.at_rest(), "the table still holds generation 7");
    m.now += 60_000;
    assert_eq!(
        m.event(Event::RetentionPass),
        [write(2, empty.clone()), write_timer(2)]
    );
    m.written(2, Outcome::Committed);
    assert!(m.group.at_rest());
    assert_eq!(m.event(Event::RetentionPass), []);
}

#[test]
fn a_group_whose_first_write_failed_is_forgotten() {
    let mut m = Machine::new();
    m.send(1, simple_commit(vec![(partition(7, 2), offset(5))]));
    assert_eq!(
        m.written(1, Outcome::Unavailable),
        [
            stop_write_timer(1),
            answer(1, committed(&[ErrorCode::CoordinatorNotAvailable])),
            Action::Forget,
        ]
    );
}

#[test]
fn a_fenced_empty_group_write_forgets_the_group() {
    let mut m = Machine::stable(&["c1"]);
    m.fire(session("c1"));
    assert_eq!(
        m.written(1, Outcome::Fenced),
        [stop(write_timer_of(1)), Action::Forget]
    );
}

#[test]
fn a_write_timer_that_fires_for_a_write_that_already_ended_does_nothing() {
    let mut m = Machine::empty();
    m.send(1, simple_commit(vec![(partition(17, 3), offset(1))]));
    m.written(1, Outcome::Committed);
    assert_eq!(m.fire(write_timer_of(1)), []);
}

#[test]
fn the_writes_of_a_group_are_numbered_from_one_in_the_order_they_are_asked() {
    let mut m = Machine::empty();
    let first = m.send(1, simple_commit(vec![(partition(17, 3), offset(1))]));
    let second = m.send(2, simple_commit(vec![(partition(17, 4), offset(2))]));
    assert!(matches!(&first[0], Action::Write(WriteId(1), _)));
    assert!(matches!(&second[0], Action::Write(WriteId(2), _)));
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(1, committed(&[ErrorCode::None]))
        ]
    );
    assert_eq!(
        m.written(2, Outcome::Committed),
        [
            stop_write_timer(2),
            answer(2, committed(&[ErrorCode::None]))
        ]
    );
}

#[test]
fn a_delete_that_does_not_answer_in_time_is_timed_out_and_the_group_goes_when_it_lands() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.fire(write_timer_of(1)),
        [answer(1, Answer::Delete(ErrorCode::RequestTimedOut))]
    );
    assert_eq!(m.written(1, Outcome::Committed), [Action::Forget]);
}

#[test]
fn an_offset_delete_that_does_not_answer_in_time_is_timed_out() {
    let mut m = Machine::empty();
    m.send(
        1,
        Request::DeleteOffsets(vec![("orders".to_owned(), partition(17, 3))]),
    );
    assert_eq!(
        m.fire(write_timer_of(1)),
        [answer(
            1,
            Answer::DeleteOffsets(Err(ErrorCode::RequestTimedOut))
        )]
    );
}

#[test]
fn a_delete_whose_write_is_fenced_is_answered_not_coordinator() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.event(Event::Written(WriteId(1), Outcome::Fenced)),
        [
            answer(1, Answer::Delete(ErrorCode::NotCoordinator)),
            stop(write_timer_of(1)),
            Action::Forget,
        ]
    );
}

#[test]
fn a_group_that_stops_being_owned_answers_the_requests_that_wait_for_a_write() {
    let mut m = Machine::empty();
    m.send(1, simple_commit(vec![(partition(17, 3), offset(1))]));
    assert_eq!(
        m.event(Event::Unowned),
        [
            answer(1, committed(&[ErrorCode::NotCoordinator])),
            stop(write_timer_of(1)),
            Action::Forget,
        ]
    );
}
