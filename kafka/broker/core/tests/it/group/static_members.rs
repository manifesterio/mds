//! Static members: a restarted process takes the place of the member with its instance id.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{
    Action, Answer, Caller, Config, Event, Join, Joined, JoinedMember, MemberRecord, Outcome,
    Request, State, Timer, Write, WriteId,
};
use mds_kafka_broker_core::ids::MemberId;
use mds_kafka_protocol::ErrorCode;
use std::collections::BTreeSet;

fn statics(count: usize) -> Vec<(&'static str, Option<&'static str>)> {
    [("c1", Some("i1")), ("c2", Some("i2")), ("c3", Some("i3"))][..count].to_vec()
}

fn three_static() -> Machine {
    Machine::stable_with(Config::default(), statics(3))
}

/// A group of three static members in generation 8 waiting for syncs.
fn completing_static() -> Machine {
    let mut m = three_static();
    m.now = 10_000;
    for (n, member) in ["c1", "c2", "c3"].iter().enumerate() {
        m.send(n as u64 + 1, Request::Join(join(member)));
    }
    m.now = 12_000;
    m
}

/// The restarted process of the static member `instance_id`, joining under `new_id` at `version`.
fn restart(new_id: &str, instance_id: &str, version: i16) -> Request {
    Request::Join(Join {
        version,
        instance_id: Some(instance(instance_id)),
        ..fresh(new_id)
    })
}

/// A member of the replaced group as the write holds it: the old record under a new id.
fn replaced_record(new_id: &str, old: &str, instance_id: &str) -> MemberRecord {
    MemberRecord {
        id: id(new_id),
        ..member_record(old, Some(instance_id))
    }
}

#[test]
fn a_static_member_that_restarts_in_a_stable_group_is_written_in_place_and_answered_after() {
    let mut m = three_static();
    assert_eq!(
        m.send(20, restart("c2b", "i2", 9)),
        [
            stop(session("c2")),
            start_session("c2b"),
            write(
                1,
                Write::Replaced {
                    record: stable_record(7, "c1", 500),
                    old: vec![id("c2")],
                    new: replaced_record("c2b", "c2", "i2"),
                }
            ),
            write_timer(1),
        ]
    );
    assert_eq!(m.state(), State::Stable);
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            start_session("c2b"),
            answer(20, joined(7, "c1", "c2b", &[])),
        ]
    );
}

#[test]
fn the_old_id_of_a_replaced_static_member_is_fenced_everywhere_and_its_session_does_nothing() {
    let mut m = three_static();
    m.send(20, restart("c2b", "i2", 9));
    m.written(1, Outcome::Committed);
    let old = Caller {
        instance_id: Some(instance("i2")),
        ..caller("c2", 7)
    };
    assert_eq!(
        m.send(21, Request::Heartbeat(old)),
        [answer(21, Answer::Heartbeat(ErrorCode::FencedInstanceId))]
    );
    assert_eq!(m.fire(session("c2")), []);
    assert_eq!(
        m.send(22, sync("c2b", 7, &[])),
        [start_session("c2b"), answer(22, synced("assign-c2"))]
    );
}

#[test]
fn a_restarted_static_leader_is_told_the_members_and_to_skip_the_assignment_at_version_9() {
    let mut m = three_static();
    m.send(20, restart("c1b", "i1", 9));
    let actions = m.written(1, Outcome::Committed);
    let member = |name: &str, instance_id: &str| JoinedMember {
        id: id(name),
        instance_id: Some(instance(instance_id)),
        metadata: meta(&["orders"]),
    };
    assert_eq!(
        actions,
        [
            stop_write_timer(1),
            start_session("c1b"),
            answer(
                20,
                Answer::Join(Ok(Joined {
                    generation: 7,
                    protocol_type: "consumer".to_owned(),
                    protocol: "range".to_owned(),
                    leader: id("c1b"),
                    member_id: id("c1b"),
                    members: vec![member("c1b", "i1"), member("c2", "i2"), member("c3", "i3")],
                    skip_assignment: true,
                }))
            ),
        ]
    );
}

#[test]
fn a_restarted_static_leader_before_version_9_is_answered_as_a_follower_of_the_old_leader() {
    let mut m = three_static();
    m.send(20, restart("c1b", "i1", 5));
    let actions = m.written(1, Outcome::Committed);
    assert_eq!(
        actions,
        [
            stop_write_timer(1),
            start_session("c1b"),
            answer(20, joined(7, "c1", "c1b", &[])),
        ]
    );
}

#[test]
fn the_write_of_a_replaced_leader_names_the_new_id_as_leader() {
    let mut m = three_static();
    let actions = m.send(20, restart("c1b", "i1", 9));
    assert_eq!(
        actions[2],
        write(
            1,
            Write::Replaced {
                record: stable_record(7, "c1b", 500),
                old: vec![id("c1")],
                new: replaced_record("c1b", "c1", "i1"),
            }
        )
    );
}

#[test]
fn a_restart_that_would_change_the_protocol_starts_a_rebalance_and_writes_nothing() {
    let mut m = Machine::stable_with(Config::default(), statics(1));
    let request = Request::Join(Join {
        instance_id: Some(instance("i1")),
        protocols: vec![
            protocol("roundrobin", &["orders"]),
            protocol("range", &["orders"]),
        ],
        ..fresh("c1b")
    });
    let actions = m.send(20, request);
    let Some(mds_kafka_broker_core::group::Action::Answer(_, Answer::Join(Ok(joined)))) =
        actions.last()
    else {
        panic!("expected a JoinGroup answer last, got {actions:?}");
    };
    assert_eq!(
        (joined.generation, joined.protocol.as_str()),
        (8, "roundrobin")
    );
    assert!(
        !actions
            .iter()
            .any(|a| matches!(a, mds_kafka_broker_core::group::Action::Write(..)))
    );
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn a_static_member_that_restarts_in_a_preparing_group_is_updated_in_place_and_parked() {
    let mut m = three_static();
    m.send(1, Request::Join(join("c1")));
    assert_eq!(
        m.send(20, restart("c2b", "i2", 9)),
        [stop(session("c2")), start_session("c2b")]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn the_parked_join_of_a_replaced_static_member_is_fenced() {
    let mut m = three_static();
    m.send(1, Request::Join(join("c1")));
    m.send(2, Request::Join(join("c2")));
    assert_eq!(
        m.send(20, restart("c2b", "i2", 9)),
        [
            stop(session("c2")),
            answer(2, refused(ErrorCode::FencedInstanceId, "c2")),
            start_session("c2b"),
        ]
    );
}

#[test]
fn a_static_member_that_restarts_in_a_completing_group_ends_the_wait_for_syncs() {
    let mut m = completing_static();
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.send(20, restart("c3b", "i3", 9)),
        [
            stop(session("c3")),
            start_session("c3b"),
            stop(Timer::Sync),
            start_session("c2"),
            answer(2, sync_error(ErrorCode::RebalanceInProgress)),
            start(Timer::Join, REBALANCE),
        ]
    );
}

#[test]
fn the_parked_sync_of_a_replaced_static_member_is_fenced() {
    let mut m = completing_static();
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.send(20, restart("c2b", "i2", 9)),
        [
            stop(session("c2")),
            answer(2, sync_error(ErrorCode::FencedInstanceId)),
            start_session("c2b"),
            stop(Timer::Sync),
            start(Timer::Join, REBALANCE),
        ]
    );
}

#[test]
fn a_write_for_a_restarted_member_that_fails_puts_the_old_member_back() {
    let mut m = three_static();
    m.send(20, restart("c2b", "i2", 9));
    assert_eq!(
        m.written(1, Outcome::Unavailable),
        [
            stop_write_timer(1),
            stop(session("c2b")),
            start_session("c2"),
            answer(20, refused(ErrorCode::CoordinatorNotAvailable, "")),
        ]
    );
    assert_eq!(
        m.send(21, Request::Heartbeat(caller("c2", 7))),
        [
            start_session("c2"),
            answer(21, Answer::Heartbeat(ErrorCode::None))
        ]
    );
}

/// `c2` restarts as `c2b`, then as `c2c` before the write of the first restart has ended; the two
/// writes end as `first` and `second`. Returns the member ids of `i2` that the table holds after
/// the writes that committed, and those the group holds.
fn restarted_twice(first: Outcome, second: Outcome) -> (BTreeSet<MemberId>, BTreeSet<MemberId>) {
    let mut m = three_static();
    let mut writes = Vec::new();
    for (asker, new_id) in [(20, "c2b"), (21, "c2c")] {
        for action in m.send(asker, restart(new_id, "i2", 9)) {
            if let Action::Write(_, Write::Replaced { old, new, .. }) = action {
                writes.push((old, new.id));
            }
        }
    }
    assert_eq!(writes.len(), 2, "each restart is written");
    let mut table = BTreeSet::from([id("c2")]);
    for (number, ((old, new), outcome)) in (1..).zip(writes.into_iter().zip([first, second])) {
        m.written(number, outcome);
        if outcome == Outcome::Committed {
            for old in &old {
                table.remove(old);
            }
            table.insert(new);
        }
    }
    let i2 = Some(instance("i2"));
    let members = m.group.describe().members.into_iter();
    let held = members.filter(|member| member.instance_id == i2);
    (table, held.map(|member| member.id).collect())
}

#[test]
fn a_member_restarted_twice_whose_writes_both_land_is_held_and_stored_under_its_last_id() {
    let (table, held) = restarted_twice(Outcome::Committed, Outcome::Committed);
    assert_eq!((table, held), ([id("c2c")].into(), [id("c2c")].into()));
}

#[test]
fn a_member_restarted_twice_whose_first_write_fails_and_second_lands_is_stored_under_its_last_id() {
    let (table, held) = restarted_twice(Outcome::TooLarge, Outcome::Committed);
    assert_eq!((table, held), ([id("c2c")].into(), [id("c2c")].into()));
}

#[test]
fn a_member_restarted_twice_whose_second_write_fails_goes_back_to_the_id_the_first_stored() {
    let (table, held) = restarted_twice(Outcome::Committed, Outcome::Unavailable);
    assert_eq!((table, held), ([id("c2b")].into(), [id("c2b")].into()));
}

#[test]
fn a_member_restarted_twice_whose_writes_both_fail_goes_back_to_its_stored_id() {
    let (table, held) = restarted_twice(Outcome::TooLarge, Outcome::Unavailable);
    assert_eq!((table, held), ([id("c2")].into(), [id("c2")].into()));
}

#[test]
fn a_write_for_a_restarted_member_that_times_out_answers_rebalance_in_progress_and_keeps_the_member()
 {
    let mut m = three_static();
    m.send(20, restart("c2b", "i2", 9));
    assert_eq!(
        m.fire(Timer::Write(mds_kafka_broker_core::group::WriteId(1))),
        [
            start_session("c2b"),
            answer(20, refused(ErrorCode::RebalanceInProgress, "")),
        ]
    );
    assert_eq!(m.written(1, Outcome::Committed), []);
    assert_eq!(
        m.send(21, Request::Heartbeat(caller("c2b", 7))),
        [
            start_session("c2b"),
            answer(21, Answer::Heartbeat(ErrorCode::None))
        ]
    );
}

/// `c2` restarts as `c2b` in a group whose writes may take longer than a session: the session of
/// `c2b` ends while its join waits for the write, then `end` ends the wait. Panics unless `c2b`,
/// silent from then on, is removed and the group rebalances.
#[track_caller]
fn assert_removed_when_silent_after(end: Event) {
    let config = Config {
        write_timeout_ms: 2 * SESSION,
        ..Config::default()
    };
    let mut m = Machine::stable_with(config, statics(3));
    m.send(20, restart("c2b", "i2", 9));
    let mut actions = m.fire(session("c2b"));
    actions.extend(m.event(end));
    // Only a timer that was started can fire.
    if actions.contains(&start_session("c2b")) {
        m.fire(session("c2b"));
    }
    let members = m.group.describe().members.into_iter();
    let held: Vec<MemberId> = members.map(|member| member.id).collect();
    assert_eq!(
        (m.state(), held),
        (State::PreparingRebalance, vec![id("c1"), id("c3")]),
        "c2b was silent for a session after its join was answered, and the group still holds it"
    );
}

#[test]
fn a_silent_member_is_removed_when_its_session_ended_before_its_write_landed() {
    assert_removed_when_silent_after(Event::Written(WriteId(1), Outcome::Committed));
}

#[test]
fn a_silent_member_is_removed_when_its_session_ended_before_its_write_timed_out() {
    assert_removed_when_silent_after(Event::Fired(Timer::Write(WriteId(1))));
}

#[test]
fn a_static_member_whose_session_ended_is_a_new_member_when_it_comes_back() {
    let mut m = three_static();
    assert_eq!(m.fire(session("c2")), [start(Timer::Join, REBALANCE)]);
    assert_eq!(
        m.send(20, restart("c2b", "i2", 9)),
        [start(new_member("c2b"), 300_000)]
    );
}
