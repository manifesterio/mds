//! `SyncGroup`: the checks in the order the owner runs them, the leader's assignments and the write
//! that makes a generation stable.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{
    Action, Caller, Config, Outcome, Request, State, Sync, Timer, Write,
};
use mds_kafka_protocol::ErrorCode;

const THREE: [&str; 3] = ["c1", "c2", "c3"];

fn generation_8_write(assignments: [&str; 3]) -> Action {
    write(
        1,
        Write::Generation {
            record: stable_record(8, "c1", 10_000),
            members: vec![
                written_member("c1", assignments[0]),
                written_member("c2", assignments[1]),
                written_member("c3", assignments[2]),
            ],
        },
    )
}

const ALL_ASSIGNED: [(&str, &str); 3] = [("c1", "a1"), ("c2", "a2"), ("c3", "a3")];

#[test]
fn a_sync_to_a_group_that_does_not_exist_is_unknown_and_the_group_is_forgotten() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, sync("c1", 1, &[])),
        [
            answer(1, sync_error(ErrorCode::UnknownMemberId)),
            Action::Forget
        ]
    );
}

#[test]
fn a_sync_to_a_group_that_is_being_deleted_is_not_available() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, sync("c1", 7, &[])),
        [answer(2, sync_error(ErrorCode::CoordinatorNotAvailable))]
    );
}

#[test]
fn a_sync_from_a_replaced_instance_is_fenced_and_from_an_unknown_one_is_unknown() {
    let mut m = Machine::stable_with(Config::default(), vec![("c1", Some("i1")), ("c2", None)]);
    let sync_as = |member: &str, instance_id: Option<&str>| {
        Request::Sync(Sync {
            caller: Caller {
                instance_id: instance_id.map(instance),
                ..caller(member, 7)
            },
            protocol_type: None,
            protocol: None,
            assignments: Vec::new(),
        })
    };
    assert_eq!(
        m.send(1, sync_as("c9", Some("i1"))),
        [answer(1, sync_error(ErrorCode::FencedInstanceId))]
    );
    assert_eq!(
        m.send(2, sync_as("c1", Some("i2"))),
        [answer(2, sync_error(ErrorCode::UnknownMemberId))]
    );
    assert_eq!(
        m.send(3, sync_as("c9", None)),
        [answer(3, sync_error(ErrorCode::UnknownMemberId))]
    );
}

#[test]
fn a_sync_of_another_generation_is_illegal() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, sync("c1", 6, &[])),
        [answer(1, sync_error(ErrorCode::IllegalGeneration))]
    );
}

#[test]
fn a_sync_that_names_another_protocol_type_or_protocol_is_inconsistent() {
    for (protocol_type, protocol) in [(Some("connect"), None), (None, Some("roundrobin"))] {
        let mut m = Machine::stable(&THREE);
        let request = Request::Sync(Sync {
            caller: caller("c1", 7),
            protocol_type: protocol_type.map(str::to_owned),
            protocol: protocol.map(str::to_owned),
            assignments: Vec::new(),
        });
        assert_eq!(
            m.send(1, request),
            [answer(1, sync_error(ErrorCode::InconsistentGroupProtocol))]
        );
    }
}

#[test]
fn a_sync_that_names_the_protocol_type_and_protocol_of_the_group_is_answered() {
    let mut m = Machine::stable(&THREE);
    let request = Request::Sync(Sync {
        caller: caller("c2", 7),
        protocol_type: Some("consumer".to_owned()),
        protocol: Some("range".to_owned()),
        assignments: Vec::new(),
    });
    assert_eq!(
        m.send(2, request),
        [start_session("c2"), answer(2, synced("assign-c2"))]
    );
}

#[test]
fn a_sync_to_a_preparing_group_says_to_rejoin() {
    let mut m = Machine::stable(&THREE);
    m.send(1, Request::Join(join("c1")));
    assert_eq!(
        m.send(2, sync("c2", 7, &[])),
        [answer(2, sync_error(ErrorCode::RebalanceInProgress))]
    );
}

#[test]
fn a_follower_that_syncs_a_completing_group_is_parked_and_its_assignments_are_ignored() {
    let mut m = Machine::completing(&THREE);
    assert_eq!(m.send(2, sync("c2", 8, &[("c3", "stolen")])), []);
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn the_leader_that_syncs_a_completing_group_asks_for_the_generation_to_be_written() {
    let mut m = Machine::completing(&THREE);
    assert_eq!(
        m.send(1, sync("c1", 8, &ALL_ASSIGNED)),
        [generation_8_write(["a1", "a2", "a3"]), write_timer(1)]
    );
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn a_member_without_an_assignment_gets_an_empty_one_and_assignments_to_strangers_are_dropped() {
    let mut m = Machine::completing(&THREE);
    assert_eq!(
        m.send(1, sync("c1", 8, &[("c1", "a1"), ("c3", "a3"), ("c9", "x")])),
        [generation_8_write(["a1", "", "a3"]), write_timer(1)]
    );
}

#[test]
fn the_wait_for_syncs_ends_when_the_last_member_has_synced() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    m.send(3, sync("c3", 8, &[]));
    assert_eq!(
        m.send(1, sync("c1", 8, &ALL_ASSIGNED)),
        [
            stop(Timer::Sync),
            generation_8_write(["a1", "a2", "a3"]),
            write_timer(1)
        ]
    );
}

#[test]
fn a_sync_after_the_leader_has_asked_for_the_write_waits_for_it() {
    let mut m = Machine::completing(&THREE);
    m.send(1, sync("c1", 8, &ALL_ASSIGNED));
    assert_eq!(m.send(2, sync("c2", 8, &[])), []);
}

#[test]
fn a_generation_is_stable_when_its_write_lands_and_every_waiting_sync_gets_its_assignment() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    m.send(3, sync("c3", 8, &[]));
    m.send(1, sync("c1", 8, &ALL_ASSIGNED));
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            start_session("c1"),
            answer(1, synced("a1")),
            start_session("c2"),
            answer(2, synced("a2")),
            start_session("c3"),
            answer(3, synced("a3")),
        ]
    );
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn the_wait_for_syncs_goes_on_after_the_write_for_members_that_have_not_synced() {
    let mut m = Machine::completing(&THREE);
    m.send(1, sync("c1", 8, &ALL_ASSIGNED));
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            start_session("c1"),
            answer(1, synced("a1"))
        ]
    );
    assert_eq!(
        m.send(2, sync("c2", 8, &[])),
        [start_session("c2"), answer(2, synced("a2"))]
    );
    assert_eq!(
        m.send(3, sync("c3", 8, &[])),
        [
            stop(Timer::Sync),
            start_session("c3"),
            answer(3, synced("a3"))
        ]
    );
}

#[test]
fn a_member_that_never_syncs_is_removed_when_the_sync_timer_fires_and_a_rebalance_starts() {
    let mut m = Machine::completing(&THREE);
    m.send(1, sync("c1", 8, &ALL_ASSIGNED));
    m.written(1, Outcome::Committed);
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.fire(Timer::Sync),
        [stop(session("c3")), start(Timer::Join, REBALANCE)]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
    assert_eq!(m.group.describe().members.len(), 2);
}

#[test]
fn the_sync_timer_removes_the_members_that_never_synced_from_a_completing_group() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.fire(Timer::Sync),
        [
            stop(session("c1")),
            stop(session("c3")),
            answer(2, sync_error(ErrorCode::RebalanceInProgress)),
            start(Timer::Join, REBALANCE),
        ]
    );
}

#[test]
fn a_write_that_fails_sends_the_error_to_every_waiting_sync_and_starts_a_rebalance() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    m.send(3, sync("c3", 8, &[]));
    m.send(1, sync("c1", 8, &ALL_ASSIGNED));
    assert_eq!(
        m.written(1, Outcome::Unavailable),
        [
            stop_write_timer(1),
            answer(1, sync_error(ErrorCode::CoordinatorNotAvailable)),
            answer(2, sync_error(ErrorCode::CoordinatorNotAvailable)),
            answer(3, sync_error(ErrorCode::CoordinatorNotAvailable)),
            start(Timer::Join, REBALANCE),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_stable_group_answers_a_sync_with_the_stored_assignment() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, sync("c1", 7, &[("c1", "other")])),
        [start_session("c1"), answer(1, synced("assign-c1"))]
    );
}
