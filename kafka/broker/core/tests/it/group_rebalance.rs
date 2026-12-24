//! How a group moves between its states: the join phase and its timers, a rebalance that starts
//! from every state, and the generation that ends it.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{
    Action, Answer, Config, GroupRecord, Join, Leaving, Request, State, Timer, Write,
};
use mds_kafka_protocol::ErrorCode;

const THREE: [&str; 3] = ["c1", "c2", "c3"];

/// What the last of three rejoins of a Stable group of generation 7 starts: generation 8 led by
/// `c1`, with every member answered.
fn generation_8_of_three(running_join_timer: bool) -> Vec<Action> {
    let mut actions = Vec::new();
    if running_join_timer {
        actions.push(stop(Timer::Join));
    }
    actions.extend([
        start(Timer::Sync, REBALANCE),
        start_session("c1"),
        answer(1, joined(8, "c1", "c1", &THREE)),
        start_session("c2"),
        answer(2, joined(8, "c1", "c2", &[])),
        start_session("c3"),
        answer(3, joined(8, "c1", "c3", &[])),
    ]);
    actions
}

/// A Stable group of three that has started a rebalance: `c1` has rejoined.
fn preparing() -> Machine {
    let mut m = Machine::stable(&THREE);
    m.send(1, Request::Join(join("c1")));
    m
}

fn empty_record(generation: i32, state_ms: u64) -> GroupRecord {
    GroupRecord {
        stable: false,
        generation,
        protocol_type: "consumer".to_owned(),
        protocol: String::new(),
        leader: String::new(),
        state_ms,
    }
}

#[test]
fn a_new_member_of_an_empty_group_starts_the_initial_wait() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, Request::Join(fresh_v3("c1"))),
        [
            start(new_member("c1"), 300_000),
            start(Timer::InitialJoin, 3_000)
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_known_member_that_joins_a_preparing_group_is_parked_and_the_wait_goes_on() {
    let mut m = preparing();
    assert_eq!(m.send(2, Request::Join(join("c2"))), []);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_pending_member_that_joins_a_preparing_group_becomes_a_new_member() {
    let mut m = preparing();
    m.send(4, Request::Join(fresh("c4")));
    assert_eq!(
        m.send(4, Request::Join(join("c4"))),
        [stop(pending("c4")), start(new_member("c4"), 300_000)]
    );
}

#[test]
fn a_new_member_that_joins_a_preparing_group_does_not_start_another_rebalance() {
    let mut m = preparing();
    assert_eq!(
        m.send(4, Request::Join(fresh_v3("c4"))),
        [start(new_member("c4"), 300_000)]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_member_that_leaves_a_preparing_group_is_removed_without_a_second_rebalance() {
    let mut m = preparing();
    assert_eq!(
        m.send(9, leave(&["c3"])),
        [
            stop(session("c3")),
            answer(9, Answer::Leave(vec![ErrorCode::None]))
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_parked_member_that_leaves_has_its_join_answered_unknown() {
    let mut m = preparing();
    assert_eq!(
        m.send(11, leave(&["c1"])),
        [
            stop(session("c1")),
            answer(1, refused(ErrorCode::UnknownMemberId, "c1")),
            answer(11, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
}

#[test]
fn a_member_whose_session_ends_in_a_preparing_group_is_removed_and_the_wait_may_end() {
    let mut m = preparing();
    m.send(2, Request::Join(join("c2")));
    let actions = m.fire(session("c3"));
    assert_eq!(
        actions,
        [
            stop(Timer::Join),
            start(Timer::Sync, REBALANCE),
            start_session("c1"),
            answer(1, joined(8, "c1", "c1", &["c1", "c2"])),
            start_session("c2"),
            answer(2, joined(8, "c1", "c2", &[])),
        ]
    );
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn a_heartbeat_in_a_preparing_group_says_to_rejoin_and_restarts_the_session() {
    let mut m = preparing();
    assert_eq!(
        m.send(2, Request::Heartbeat(caller("c2", 7))),
        [
            start_session("c2"),
            answer(2, Answer::Heartbeat(ErrorCode::RebalanceInProgress))
        ]
    );
}

#[test]
fn the_join_phase_ends_early_when_every_member_has_rejoined() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [start(Timer::Join, REBALANCE)]
    );
    assert_eq!(m.send(2, Request::Join(join("c2"))), []);
    assert_eq!(
        m.send(3, Request::Join(join("c3"))),
        generation_8_of_three(true)
    );
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn a_pending_member_stops_the_join_phase_from_ending_early_until_it_is_forgotten() {
    let mut m = Machine::stable(&["c1", "c2"]);
    m.send(3, Request::Join(fresh("c3")));
    m.send(1, Request::Join(join("c1")));
    assert_eq!(m.send(2, Request::Join(join("c2"))), []);
    assert_eq!(m.state(), State::PreparingRebalance);
    assert_eq!(
        m.fire(pending("c3")),
        [
            stop(Timer::Join),
            start(Timer::Sync, REBALANCE),
            start_session("c1"),
            answer(1, joined(8, "c1", "c1", &["c1", "c2"])),
            start_session("c2"),
            answer(2, joined(8, "c1", "c2", &[])),
        ]
    );
}

#[test]
fn a_pending_member_that_leaves_ends_the_wait_when_the_rest_have_rejoined() {
    let mut m = Machine::stable(&["c1"]);
    m.send(3, Request::Join(fresh("c3")));
    m.send(1, Request::Join(join("c1")));
    let actions = m.send(
        3,
        Request::Leave(vec![Leaving {
            member_id: Some(id("c3")),
            instance_id: None,
        }]),
    );
    assert_eq!(
        actions,
        [
            stop(pending("c3")),
            stop(Timer::Join),
            start(Timer::Sync, REBALANCE),
            start_session("c1"),
            answer(1, joined(8, "c1", "c1", &["c1"])),
            answer(3, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
}

#[test]
fn the_join_timer_removes_the_dynamic_members_that_did_not_rejoin() {
    let mut m = preparing();
    assert_eq!(
        m.fire(Timer::Join),
        [
            stop(session("c2")),
            stop(session("c3")),
            start(Timer::Sync, REBALANCE),
            start_session("c1"),
            answer(1, joined(8, "c1", "c1", &["c1"])),
        ]
    );
}

#[test]
fn when_the_leader_does_not_rejoin_the_lowest_member_that_did_becomes_leader() {
    let mut m = Machine::stable(&THREE);
    m.send(4, Request::Join(fresh_v3("c4")));
    m.send(3, Request::Join(join("c3")));
    m.send(2, Request::Join(join("c2")));
    assert_eq!(
        m.fire(Timer::Join),
        [
            stop(session("c1")),
            start(Timer::Sync, REBALANCE),
            start_session("c2"),
            answer(2, joined(8, "c2", "c2", &["c2", "c3", "c4"])),
            start_session("c3"),
            answer(3, joined(8, "c2", "c3", &[])),
            stop(new_member("c4")),
            start_session("c4"),
            answer(4, joined(8, "c2", "c4", &[])),
        ]
    );
}

#[test]
fn the_leader_is_kept_across_generations_while_it_rejoins() {
    let mut m = Machine::stable(&THREE);
    m.send(4, Request::Join(fresh_v3("c4")));
    m.send(3, Request::Join(join("c3")));
    m.send(2, Request::Join(join("c2")));
    let actions = m.send(1, Request::Join(join("c1")));
    assert_eq!(
        actions[3],
        answer(1, joined(8, "c1", "c1", &["c1", "c2", "c3", "c4"]))
    );
}

#[test]
fn the_leader_of_a_new_group_is_its_first_member() {
    let mut m = Machine::new();
    m.send(2, Request::Join(fresh_v3("b")));
    m.send(1, Request::Join(fresh_v3("a")));
    m.fire(Timer::InitialJoin);
    let actions = m.fire(Timer::InitialJoin);
    assert_eq!(actions[6], answer(2, joined(1, "b", "b", &["a", "b"])));
}

#[test]
fn a_join_phase_that_ends_with_no_member_writes_the_empty_group() {
    let mut m = Machine::stable(&["c1"]);
    assert_eq!(
        m.send(1, leave(&["c1"])),
        [
            stop(session("c1")),
            write(
                1,
                Write::Empty {
                    record: empty_record(8, 1_000_000)
                }
            ),
            write_timer(1),
            answer(1, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
    assert_eq!(m.state(), State::Empty);
}

#[test]
fn the_last_member_whose_session_ends_leaves_an_empty_group_that_is_written() {
    let mut m = Machine::stable(&["c1"]);
    assert_eq!(
        m.fire(session("c1")),
        [
            write(
                1,
                Write::Empty {
                    record: empty_record(8, 1_000_000)
                }
            ),
            write_timer(1),
        ]
    );
    assert_eq!(m.state(), State::Empty);
    assert_eq!(m.group.describe().members, []);
}

#[test]
fn a_join_timer_with_only_static_members_left_that_did_not_rejoin_waits_again() {
    let mut m = Machine::stable_with(
        Config::default(),
        vec![("c1", Some("i1")), ("c2", Some("i2"))],
    );
    m.send(3, Request::Join(fresh_v3("c3")));
    m.send(3, leave(&["c3"]));
    assert_eq!(m.fire(Timer::Join), [start(Timer::Join, REBALANCE)]);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_static_member_that_did_not_rejoin_stays_in_the_new_generation() {
    let mut m = Machine::stable_with(Config::default(), vec![("c1", None), ("c2", Some("i2"))]);
    m.send(1, Request::Join(join("c1")));
    let actions = m.fire(Timer::Join);
    let Action::Answer(_, Answer::Join(Ok(joined))) = &actions[2] else {
        panic!("expected the leader's answer, got {actions:?}");
    };
    let listed: Vec<_> = joined.members.iter().map(|m| &m.id.0).collect();
    assert_eq!(listed, ["c1", "c2"]);
    assert_eq!(m.group.describe().members.len(), 2);
}

#[test]
fn the_initial_wait_is_extended_once_for_each_wait_in_which_a_member_joined() {
    let mut m = Machine::new();
    m.send(1, Request::Join(fresh_v3("c1")));
    m.send(2, Request::Join(fresh_v3("c2")));
    assert_eq!(
        m.fire(Timer::InitialJoin),
        [start(Timer::InitialJoin, 3_000)]
    );
    m.send(3, Request::Join(fresh_v3("c3")));
    assert_eq!(
        m.fire(Timer::InitialJoin),
        [start(Timer::InitialJoin, 3_000)]
    );
    let actions = m.fire(Timer::InitialJoin);
    assert_eq!(actions[0], start(Timer::Sync, REBALANCE));
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn the_first_member_alone_does_not_extend_the_initial_wait() {
    let mut m = Machine::new();
    m.send(1, Request::Join(fresh_v3("c1")));
    assert_eq!(
        m.fire(Timer::InitialJoin),
        [
            start(Timer::Sync, REBALANCE),
            stop(new_member("c1")),
            start_session("c1"),
            answer(1, joined(1, "c1", "c1", &["c1"])),
        ]
    );
}

#[test]
fn the_extensions_of_the_initial_wait_stop_at_the_rebalance_timeout() {
    let mut m = Machine::new();
    let short = |member: &str| {
        Request::Join(Join {
            rebalance_ms: 4_000,
            ..fresh_v3(member)
        })
    };
    m.send(1, short("c1"));
    m.send(2, short("c2"));
    assert_eq!(
        m.fire(Timer::InitialJoin),
        [start(Timer::InitialJoin, 1_000)]
    );
    m.send(3, short("c3"));
    let actions = m.fire(Timer::InitialJoin);
    assert_eq!(actions[0], start(Timer::Sync, 4_000));
}

#[test]
fn a_later_generation_of_an_empty_group_waits_for_one_initial_wait_only() {
    let mut m = Machine::empty();
    m.send(1, Request::Join(fresh_v3("c1")));
    m.send(2, Request::Join(fresh_v3("c2")));
    let actions = m.fire(Timer::InitialJoin);
    assert_eq!(actions[0], start(Timer::Sync, REBALANCE));
    assert_eq!(actions[3], answer(1, joined(8, "c1", "c1", &["c1", "c2"])));
}

#[test]
fn the_initial_wait_does_not_end_early_when_every_member_has_joined() {
    let mut m = Machine::new();
    m.send(1, Request::Join(fresh_v3("c1")));
    m.send(2, Request::Join(fresh_v3("c2")));
    assert_eq!(m.state(), State::PreparingRebalance);
    assert_eq!(m.group.describe().members.len(), 2);
}

#[test]
fn a_new_member_that_is_never_answered_is_removed_when_its_timer_fires() {
    let mut m = Machine::stable(&["c1", "c2"]);
    m.send(4, Request::Join(fresh_v3("c4")));
    assert_eq!(
        m.fire(new_member("c4")),
        [answer(4, refused(ErrorCode::UnknownMemberId, "c4"))]
    );
    assert_eq!(m.group.describe().members.len(), 2);
}

#[test]
fn the_new_member_timer_of_a_member_that_was_answered_does_nothing() {
    let mut m = Machine::new();
    m.send(1, Request::Join(fresh_v3("c1")));
    m.fire(Timer::InitialJoin);
    assert_eq!(m.fire(new_member("c1")), []);
    assert_eq!(m.group.describe().members.len(), 1);
}

#[test]
fn the_session_timer_of_a_member_with_a_parked_join_does_nothing() {
    let mut m = preparing();
    assert_eq!(m.fire(session("c1")), []);
    assert_eq!(m.group.describe().members.len(), 3);
}

#[test]
fn a_group_with_one_pending_member_is_forgotten_when_its_timer_fires() {
    let mut m = Machine::new();
    m.send(1, Request::Join(fresh("c1")));
    assert_eq!(m.fire(pending("c1")), [Action::Forget]);
}

#[test]
fn a_timer_that_fires_in_a_state_that_has_no_use_for_it_does_nothing() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(m.fire(Timer::Join), []);
    assert_eq!(m.fire(Timer::InitialJoin), []);
    assert_eq!(m.fire(session("c9")), []);
}

#[test]
fn a_member_that_leaves_a_stable_group_starts_a_rebalance() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(3, leave(&["c3"])),
        [
            stop(session("c3")),
            start(Timer::Join, REBALANCE),
            answer(3, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_member_whose_session_ends_in_a_stable_group_starts_a_rebalance() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(m.fire(session("c3")), [start(Timer::Join, REBALANCE)]);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_member_that_leaves_a_completing_group_ends_the_wait_for_syncs() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.send(3, leave(&["c3"])),
        [
            stop(session("c3")),
            stop(Timer::Sync),
            start_session("c2"),
            answer(2, sync_error(ErrorCode::RebalanceInProgress)),
            start(Timer::Join, REBALANCE),
            answer(3, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
}

#[test]
fn a_member_whose_session_ends_in_a_completing_group_ends_the_wait_for_syncs() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.fire(session("c3")),
        [
            stop(Timer::Sync),
            start_session("c2"),
            answer(2, sync_error(ErrorCode::RebalanceInProgress)),
            start(Timer::Join, REBALANCE),
        ]
    );
}

#[test]
fn an_owner_that_is_replaced_answers_every_waiting_request_not_coordinator() {
    let mut m = Machine::completing(&THREE);
    m.send(2, sync("c2", 8, &[]));
    m.send(3, sync("c3", 8, &[]));
    assert_eq!(
        m.event(mds_kafka_broker_core::group::Event::Unowned),
        [
            answer(2, sync_error(ErrorCode::NotCoordinator)),
            answer(3, sync_error(ErrorCode::NotCoordinator)),
            stop(Timer::Sync),
            stop(session("c1")),
            stop(session("c2")),
            stop(session("c3")),
            Action::Forget,
        ]
    );
}

#[test]
fn an_owner_that_is_replaced_answers_parked_joins_not_coordinator() {
    let mut m = preparing();
    m.send(4, Request::Join(fresh_v3("c4")));
    m.send(5, Request::Join(fresh("c5")));
    assert_eq!(
        m.event(mds_kafka_broker_core::group::Event::Unowned),
        [
            answer(1, refused(ErrorCode::NotCoordinator, "c1")),
            answer(4, refused(ErrorCode::NotCoordinator, "c4")),
            stop(Timer::Join),
            stop(session("c1")),
            stop(session("c2")),
            stop(session("c3")),
            stop(new_member("c4")),
            stop(pending("c5")),
            Action::Forget,
        ]
    );
}

#[test]
fn a_group_that_is_not_stable_cannot_be_deleted() {
    for mut m in [
        Machine::stable(&THREE),
        preparing(),
        Machine::completing(&THREE),
    ] {
        assert_eq!(
            m.send(9, Request::Delete),
            [answer(9, Answer::Delete(ErrorCode::NonEmptyGroup))]
        );
    }
}
