//! Heartbeat and `LeaveGroup`: the checks in the order the owner runs them.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{
    Action, Answer, Caller, Config, Leaving, Request, State, Timer,
};
use mds_kafka_protocol::ErrorCode;

const THREE: [&str; 3] = ["c1", "c2", "c3"];

fn heartbeat_answer(error: ErrorCode) -> Answer {
    Answer::Heartbeat(error)
}

fn leave_answer(errors: &[ErrorCode]) -> Answer {
    Answer::Leave(errors.to_vec())
}

fn static_pair() -> Machine {
    Machine::stable_with(Config::default(), vec![("c1", Some("i1")), ("c2", None)])
}

#[test]
fn a_heartbeat_to_a_group_that_does_not_exist_is_unknown_and_the_group_is_forgotten() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, Request::Heartbeat(caller("c1", 1))),
        [
            answer(1, heartbeat_answer(ErrorCode::UnknownMemberId)),
            Action::Forget
        ]
    );
}

#[test]
fn a_heartbeat_to_a_group_that_is_being_deleted_is_not_available() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, Request::Heartbeat(caller("c1", 7))),
        [answer(
            2,
            heartbeat_answer(ErrorCode::CoordinatorNotAvailable)
        )]
    );
}

#[test]
fn a_heartbeat_from_a_replaced_instance_is_fenced_and_from_a_stranger_is_unknown() {
    let mut m = static_pair();
    let as_instance = |member: &str, instance_id: &str| {
        Request::Heartbeat(Caller {
            instance_id: Some(instance(instance_id)),
            ..caller(member, 7)
        })
    };
    assert_eq!(
        m.send(1, as_instance("c9", "i1")),
        [answer(1, heartbeat_answer(ErrorCode::FencedInstanceId))]
    );
    assert_eq!(
        m.send(2, as_instance("c1", "i2")),
        [answer(2, heartbeat_answer(ErrorCode::UnknownMemberId))]
    );
    assert_eq!(
        m.send(3, Request::Heartbeat(caller("c9", 7))),
        [answer(3, heartbeat_answer(ErrorCode::UnknownMemberId))]
    );
}

#[test]
fn a_heartbeat_from_a_member_of_an_empty_group_is_unknown() {
    let mut m = Machine::empty();
    assert_eq!(
        m.send(1, Request::Heartbeat(caller("c1", 7))),
        [answer(1, heartbeat_answer(ErrorCode::UnknownMemberId))]
    );
}

#[test]
fn a_heartbeat_of_another_generation_is_illegal_and_does_not_restart_the_session() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, Request::Heartbeat(caller("c1", 6))),
        [answer(1, heartbeat_answer(ErrorCode::IllegalGeneration))]
    );
}

#[test]
fn a_heartbeat_in_a_stable_or_completing_group_is_answered_none_and_restarts_the_session() {
    for mut m in [Machine::stable(&THREE), Machine::completing(&THREE)] {
        let generation = m.group.describe().state == State::Stable;
        let generation = if generation { 7 } else { 8 };
        assert_eq!(
            m.send(2, Request::Heartbeat(caller("c2", generation))),
            [
                start_session("c2"),
                answer(2, heartbeat_answer(ErrorCode::None))
            ]
        );
    }
}

#[test]
fn a_leave_from_a_group_that_does_not_exist_is_unknown_for_each_member_and_forgotten() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, leave(&["c1", "c2"])),
        [
            answer(
                1,
                leave_answer(&[ErrorCode::UnknownMemberId, ErrorCode::UnknownMemberId])
            ),
            Action::Forget
        ]
    );
}

#[test]
fn a_leave_from_a_group_that_is_being_deleted_is_not_available() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, leave(&["c1"])),
        [answer(
            2,
            leave_answer(&[ErrorCode::CoordinatorNotAvailable])
        )]
    );
}

#[test]
fn a_leave_names_each_member_and_each_is_answered_on_its_own() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(9, leave(&["c1", "c9", "c3"])),
        [
            stop(session("c1")),
            start(Timer::Join, REBALANCE),
            stop(session("c3")),
            answer(
                9,
                leave_answer(&[ErrorCode::None, ErrorCode::UnknownMemberId, ErrorCode::None])
            ),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn an_administrator_removes_a_static_member_by_its_instance_id() {
    let mut m = static_pair();
    let request = Request::Leave(vec![Leaving {
        member_id: None,
        instance_id: Some(instance("i1")),
    }]);
    assert_eq!(
        m.send(9, request),
        [
            stop(session("c1")),
            start(Timer::Join, REBALANCE),
            answer(9, leave_answer(&[ErrorCode::None])),
        ]
    );
}

#[test]
fn a_leave_by_an_instance_id_that_is_not_mapped_is_unknown() {
    let mut m = static_pair();
    let request = Request::Leave(vec![
        Leaving {
            member_id: None,
            instance_id: Some(instance("i2")),
        },
        Leaving {
            member_id: None,
            instance_id: None,
        },
    ]);
    assert_eq!(
        m.send(9, request),
        [answer(
            9,
            leave_answer(&[ErrorCode::UnknownMemberId, ErrorCode::UnknownMemberId])
        )]
    );
}

#[test]
fn a_leave_from_a_pending_member_forgets_it_without_a_rebalance() {
    let mut m = Machine::stable(&THREE);
    m.send(4, Request::Join(fresh("c4")));
    assert_eq!(
        m.send(4, leave(&["c4"])),
        [
            stop(pending("c4")),
            answer(4, leave_answer(&[ErrorCode::None]))
        ]
    );
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn a_leave_names_a_replaced_instance_as_fenced_and_a_stranger_as_unknown() {
    let mut m = static_pair();
    let request = Request::Leave(vec![
        Leaving {
            member_id: Some(id("c9")),
            instance_id: Some(instance("i1")),
        },
        Leaving {
            member_id: Some(id("c1")),
            instance_id: Some(instance("i2")),
        },
        Leaving {
            member_id: Some(id("c9")),
            instance_id: None,
        },
    ]);
    assert_eq!(
        m.send(9, request),
        [answer(
            9,
            leave_answer(&[
                ErrorCode::FencedInstanceId,
                ErrorCode::UnknownMemberId,
                ErrorCode::UnknownMemberId
            ])
        )]
    );
}

#[test]
fn a_leave_from_an_empty_group_is_unknown_for_the_member() {
    let mut m = Machine::empty();
    assert_eq!(
        m.send(1, leave(&["c1"])),
        [answer(1, leave_answer(&[ErrorCode::UnknownMemberId]))]
    );
}
