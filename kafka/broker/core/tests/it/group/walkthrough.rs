//! The walk-throughs of a group's life, as scripts: the same requests and timers in the same
//! order, with the answers and writes each step gives.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{
    Action, Answer, Config, GroupRecord, Join, Outcome, Request, State, Timer, Write, WriteId,
};
use mds_kafka_protocol::ErrorCode;

const THREE: [&str; 3] = ["c1", "c2", "c3"];
const FOUR: [&str; 4] = ["c1", "c2", "c3", "c4"];

fn heartbeat(member: &str, generation: i32) -> Request {
    Request::Heartbeat(caller(member, generation))
}

fn rebalance_in_progress() -> Answer {
    Answer::Heartbeat(ErrorCode::RebalanceInProgress)
}

fn generation_write(generation: i32, leader: &str, state_ms: u64, assigned: &[&str]) -> Action {
    write(
        1,
        Write::Generation {
            record: stable_record(generation, leader, state_ms),
            members: assigned
                .iter()
                .map(|name| written_member(name, &format!("a-{name}")))
                .collect(),
        },
    )
}

fn assignments(members: &[&str]) -> Vec<(String, String)> {
    members
        .iter()
        .map(|m| ((*m).to_owned(), format!("a-{m}")))
        .collect()
}

fn leader_sync(leader: &str, generation: i32, members: &[&str]) -> Request {
    let pairs = assignments(members);
    let borrowed: Vec<(&str, &str)> = pairs
        .iter()
        .map(|(m, a)| (m.as_str(), a.as_str()))
        .collect();
    sync(leader, generation, &borrowed)
}

/// Every member's answer to the write of a generation, in member order, each with its session.
fn stable_answers(members: &[&str]) -> Vec<Action> {
    let mut actions = vec![stop_write_timer(1)];
    for (n, member) in members.iter().enumerate() {
        actions.push(start_session(member));
        actions.push(answer(n as u64 + 1, synced(&format!("a-{member}"))));
    }
    actions
}

/// The members of `members` that are not the leader sync before it, then the leader.
fn sync_all(m: &mut Machine, generation: i32, members: &[&str]) -> Vec<Action> {
    for (n, member) in members.iter().enumerate().skip(1) {
        assert_eq!(m.send(n as u64 + 1, sync(member, generation, &[])), []);
    }
    m.send(1, leader_sync(members[0], generation, members))
}

#[test]
fn walk_a_the_first_join_of_three_consumers() {
    let mut m = Machine::new();
    for (now, member, asker) in [(0, "c1", 1), (20, "c2", 2)] {
        m.now = now;
        assert_eq!(
            m.send(asker, Request::Join(fresh(member))),
            [
                start(pending(member), SESSION),
                answer(asker, refused(ErrorCode::MemberIdRequired, member)),
            ]
        );
    }
    m.now = 50;
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [
            stop(pending("c1")),
            start(new_member("c1"), 300_000),
            start(Timer::InitialJoin, 3_000),
        ]
    );
    m.now = 70;
    assert_eq!(
        m.send(2, Request::Join(join("c2"))),
        [stop(pending("c2")), start(new_member("c2"), 300_000)]
    );
    m.now = 1_200;
    assert_eq!(
        m.send(3, Request::Join(fresh("c3"))),
        [
            start(pending("c3"), SESSION),
            answer(3, refused(ErrorCode::MemberIdRequired, "c3")),
        ]
    );
    m.now = 1_250;
    assert_eq!(
        m.send(3, Request::Join(join("c3"))),
        [stop(pending("c3")), start(new_member("c3"), 300_000)]
    );
    m.now = 3_050;
    assert_eq!(
        m.fire(Timer::InitialJoin),
        [start(Timer::InitialJoin, 3_000)]
    );
    m.now = 6_050;
    assert_eq!(
        m.fire(Timer::InitialJoin),
        [
            start(Timer::Sync, REBALANCE),
            stop(new_member("c1")),
            start_session("c1"),
            answer(1, joined(1, "c1", "c1", &THREE)),
            stop(new_member("c2")),
            start_session("c2"),
            answer(2, joined(1, "c1", "c2", &[])),
            stop(new_member("c3")),
            start_session("c3"),
            answer(3, joined(1, "c1", "c3", &[])),
        ]
    );
    m.now = 6_100;
    assert_eq!(m.send(2, sync("c2", 1, &[])), []);
    m.now = 6_110;
    assert_eq!(m.send(3, sync("c3", 1, &[])), []);
    m.now = 6_300;
    assert_eq!(
        m.send(1, leader_sync("c1", 1, &THREE)),
        [
            stop(Timer::Sync),
            generation_write(1, "c1", 6_050, &THREE),
            write_timer(1),
        ]
    );
    m.now = 6_360;
    assert_eq!(m.written(1, Outcome::Committed), stable_answers(&THREE));
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn walk_b_a_fourth_consumer_joins_a_stable_group() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(4, Request::Join(fresh("c4"))),
        [
            start(pending("c4"), SESSION),
            answer(4, refused(ErrorCode::MemberIdRequired, "c4")),
        ]
    );
    assert_eq!(
        m.send(4, Request::Join(join("c4"))),
        [
            stop(pending("c4")),
            start(new_member("c4"), 300_000),
            start(Timer::Join, REBALANCE),
        ]
    );
    for (asker, member) in [(2, "c2"), (3, "c3")] {
        assert_eq!(
            m.send(asker, heartbeat(member, 7)),
            [
                start_session(member),
                answer(asker, rebalance_in_progress())
            ]
        );
        assert_eq!(m.send(asker, Request::Join(join(member))), []);
    }
    m.send(1, heartbeat("c1", 7));
    m.now = 2_200;
    let ended = m.send(1, Request::Join(join("c1")));
    assert_eq!(ended[0], stop(Timer::Join));
    assert_eq!(ended[3], answer(1, joined(8, "c1", "c1", &FOUR)));
    assert_eq!(ended[10], answer(4, joined(8, "c1", "c4", &[])));
    assert_eq!(m.state(), State::CompletingRebalance);
    m.now = 2_400;
    assert_eq!(
        sync_all(&mut m, 8, &FOUR),
        [
            stop(Timer::Sync),
            generation_write(8, "c1", 2_200, &FOUR),
            write_timer(1),
        ]
    );
    assert_eq!(m.written(1, Outcome::Committed), stable_answers(&FOUR));
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn walk_c_a_member_crashes_and_its_session_expires() {
    let mut m = Machine::stable(&THREE);
    m.now = 44_000;
    assert_eq!(m.fire(session("c3")), [start(Timer::Join, REBALANCE)]);
    m.now = 44_500;
    assert_eq!(
        m.send(1, heartbeat("c1", 7)),
        [start_session("c1"), answer(1, rebalance_in_progress())]
    );
    assert_eq!(m.send(1, Request::Join(join("c1"))), []);
    m.now = 45_200;
    m.send(2, heartbeat("c2", 7));
    assert_eq!(
        m.send(2, Request::Join(join("c2"))),
        [
            stop(Timer::Join),
            start(Timer::Sync, REBALANCE),
            start_session("c1"),
            answer(1, joined(8, "c1", "c1", &["c1", "c2"])),
            start_session("c2"),
            answer(2, joined(8, "c1", "c2", &[])),
        ]
    );
    m.now = 45_300;
    assert_eq!(
        sync_all(&mut m, 8, &["c1", "c2"]),
        [
            stop(Timer::Sync),
            generation_write(8, "c1", 45_200, &["c1", "c2"]),
            write_timer(1),
        ]
    );
    assert_eq!(
        m.written(1, Outcome::Committed),
        stable_answers(&["c1", "c2"])
    );
}

#[test]
fn walk_d_the_leader_leaves() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, leave(&["c1"])),
        [
            stop(session("c1")),
            start(Timer::Join, REBALANCE),
            answer(1, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
    m.send(2, heartbeat("c2", 7));
    assert_eq!(m.send(2, Request::Join(join("c2"))), []);
    m.send(3, heartbeat("c3", 7));
    m.now = 2_000;
    assert_eq!(
        m.send(3, Request::Join(join("c3"))),
        [
            stop(Timer::Join),
            start(Timer::Sync, REBALANCE),
            start_session("c2"),
            answer(2, joined(8, "c2", "c2", &["c2", "c3"])),
            start_session("c3"),
            answer(3, joined(8, "c2", "c3", &[])),
        ]
    );
    assert_eq!(m.send(3, sync("c3", 8, &[])), []);
    let actions = m.send(2, leader_sync("c2", 8, &["c2", "c3"]));
    assert_eq!(
        actions,
        [
            stop(Timer::Sync),
            generation_write(8, "c2", 2_000, &["c2", "c3"]),
            write_timer(1),
        ]
    );
}

#[test]
fn walk_d_when_every_member_leaves_the_empty_group_is_written() {
    let mut m = Machine::stable(&THREE);
    m.send(1, leave(&["c1"]));
    m.send(2, leave(&["c2"]));
    let actions = m.send(3, leave(&["c3"]));
    assert_eq!(
        actions,
        [
            stop(session("c3")),
            stop(Timer::Join),
            write(
                1,
                Write::Empty {
                    record: GroupRecord {
                        stable: false,
                        generation: 8,
                        protocol_type: "consumer".to_owned(),
                        protocol: String::new(),
                        leader: String::new(),
                        state_ms: 1_000_000,
                    }
                }
            ),
            write_timer(1),
            answer(3, Answer::Leave(vec![ErrorCode::None])),
        ]
    );
    assert_eq!(m.state(), State::Empty);
}

#[test]
fn walk_e_a_static_member_restarts_within_its_session_timeout() {
    let statics = vec![("c1", Some("i1")), ("c2", Some("i2")), ("c3", Some("i3"))];
    let mut m = Machine::stable_with(Config::default(), statics);
    m.now = 10_000;
    let restart = Request::Join(Join {
        instance_id: Some(instance("i2")),
        ..fresh("c2b")
    });
    let actions = m.send(20, restart);
    assert_eq!(actions[0], stop(session("c2")));
    assert_eq!(actions[1], start_session("c2b"));
    assert!(matches!(
        &actions[2],
        Action::Write(_, Write::Replaced { .. })
    ));
    m.now = 10_040;
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            start_session("c2b"),
            answer(20, joined(7, "c1", "c2b", &[])),
        ]
    );
    m.now = 10_060;
    assert_eq!(
        m.send(21, sync("c2b", 7, &[])),
        [start_session("c2b"), answer(21, synced("assign-c2"))]
    );
    m.now = 12_000;
    let zombie = Request::Heartbeat(mds_kafka_broker_core::group::Caller {
        instance_id: Some(instance("i2")),
        ..caller("c2", 7)
    });
    assert_eq!(
        m.send(22, zombie),
        [answer(22, Answer::Heartbeat(ErrorCode::FencedInstanceId))]
    );
    m.now = 44_000;
    assert_eq!(m.fire(session("c2")), []);
    assert_eq!(m.state(), State::Stable);
}

fn coop(member: &str, topics: &[&str]) -> Join {
    Join {
        protocols: vec![protocol("cooperative-sticky", topics)],
        ..join(member)
    }
}

#[test]
fn walk_f_cooperative_sticky_takes_two_rounds() {
    let record = GroupRecord {
        protocol: "cooperative-sticky".to_owned(),
        ..stable_record(7, "c1", 500)
    };
    let members = THREE.iter().map(|name| member_record(name, None)).collect();
    let mut m = Machine::loaded(Config::default(), record, members).0;
    let new_consumer = Request::Join(Join {
        protocols: vec![protocol("cooperative-sticky", &["orders"])],
        ..fresh_v3("c4")
    });
    m.send(4, new_consumer);
    m.send(2, Request::Join(coop("c2", &["orders"])));
    m.send(3, Request::Join(coop("c3", &["orders"])));
    m.send(1, Request::Join(coop("c1", &["orders"])));
    assert_eq!(m.state(), State::CompletingRebalance);
    m.now = 2_400;
    let actions = sync_all(&mut m, 8, &FOUR);
    let Action::Write(_, Write::Generation { record, .. }) = &actions[1] else {
        panic!("expected the write of generation 8, got {actions:?}");
    };
    assert_eq!(
        (record.generation, record.protocol.as_str()),
        (8, "cooperative-sticky")
    );
    m.written(1, Outcome::Committed);
    assert_eq!(m.state(), State::Stable);

    // Each member now owns partitions, so the subscription it sends has changed.
    let owned = ["orders", "owned"];
    m.send(1, Request::Join(coop("c1", &owned)));
    assert_eq!(m.state(), State::PreparingRebalance);
    m.send(2, Request::Join(coop("c2", &owned)));
    m.send(3, Request::Join(coop("c3", &owned)));
    assert_eq!(
        m.send(4, heartbeat("c4", 8)),
        [start_session("c4"), answer(4, rebalance_in_progress())]
    );
    m.send(4, Request::Join(coop("c4", &owned)));
    assert_eq!(m.state(), State::CompletingRebalance);
    m.now = 2_750;
    let actions = sync_all(&mut m, 9, &FOUR);
    let Action::Write(WriteId(2), Write::Generation { record, .. }) = &actions[1] else {
        panic!("expected the second write, of generation 9, got {actions:?}");
    };
    assert_eq!(record.generation, 9);
}

#[test]
fn walk_g_the_owner_fails_over_while_the_group_is_stable() {
    let mut new_owner = Machine::stable(&THREE);
    for (asker, member) in [(1, "c1"), (3, "c3")] {
        assert_eq!(
            new_owner.send(asker, heartbeat(member, 7)),
            [
                start_session(member),
                answer(asker, Answer::Heartbeat(ErrorCode::None))
            ]
        );
    }
    assert_eq!(new_owner.state(), State::Stable);

    let mut old_owner = Machine::stable(&THREE);
    old_owner.send(2, commit("c2", 7, vec![(partition(17, 3), offset(1))]));
    let actions = old_owner.written(1, Outcome::Fenced);
    assert_eq!(
        actions[0],
        answer(2, committed(&[ErrorCode::NotCoordinator]))
    );
    assert_eq!(actions.last(), Some(&Action::Forget));
}

#[test]
fn walk_h_the_owner_fails_over_mid_rebalance() {
    let mut m = Machine::stable(&THREE);
    let two_protocols = Request::Join(Join {
        protocols: vec![
            protocol("range", &["orders"]),
            protocol("cooperative-sticky", &["orders"]),
        ],
        ..join("c2")
    });
    assert_eq!(m.send(2, two_protocols), [start(Timer::Join, REBALANCE)]);
    assert_eq!(
        m.send(4, Request::Join(join("c4"))),
        [answer(4, refused(ErrorCode::UnknownMemberId, "c4"))]
    );
    assert_eq!(
        m.send(4, Request::Join(fresh("c4"))),
        [
            start(pending("c4"), SESSION),
            answer(4, refused(ErrorCode::MemberIdRequired, "c4")),
        ]
    );
    assert_eq!(
        m.send(4, Request::Join(join("c4"))),
        [stop(pending("c4")), start(new_member("c4"), 300_000)]
    );
    m.send(1, heartbeat("c1", 7));
    m.send(1, Request::Join(join("c1")));
    m.send(3, heartbeat("c3", 7));
    let ended = m.send(3, Request::Join(join("c3")));
    assert_eq!(ended[0], stop(Timer::Join));
    assert_eq!(ended[3], answer(1, joined(8, "c1", "c1", &FOUR)));
    m.now = 11_300;
    let write_actions = sync_all(&mut m, 8, &FOUR);
    assert_eq!(
        write_actions[1],
        generation_write(8, "c1", 1_000_000, &FOUR)
    );
}

#[test]
fn walk_i_an_offset_commit_during_a_rebalance() {
    let mut m = Machine::stable(&THREE);
    m.send(4, Request::Join(fresh_v3("c4")));
    let commit_of = |partition_number, offset_value| {
        commit(
            "c2",
            7,
            vec![(partition(17, partition_number), offset(offset_value))],
        )
    };
    assert_eq!(
        m.send(2, commit_of(3, 1250)),
        [
            start_session("c2"),
            write(1, Write::Offsets(vec![(partition(17, 3), offset(1250))])),
            write_timer(1),
        ]
    );
    assert_eq!(
        m.send(2, commit_of(9, 800))[1],
        write(2, Write::Offsets(vec![(partition(17, 9), offset(800))]))
    );
    m.send(2, Request::Join(join("c2")));
    m.send(3, Request::Join(join("c3")));
    let ended = m.send(1, Request::Join(join("c1")));
    assert_eq!(ended[0], stop(Timer::Join));
    assert_eq!(m.state(), State::CompletingRebalance);
    assert_eq!(
        m.send(3, commit("c3", 7, vec![(partition(17, 1), offset(1))])),
        [answer(3, committed(&[ErrorCode::IllegalGeneration]))]
    );
    assert_eq!(
        m.send(3, commit("c3", 8, vec![(partition(17, 1), offset(1))])),
        [answer(3, committed(&[ErrorCode::RebalanceInProgress]))]
    );
    m.send(2, sync("c2", 8, &[]));
    m.send(3, sync("c3", 8, &[]));
    m.send(4, sync("c4", 8, &[]));
    let generation = m.send(1, leader_sync("c1", 8, &FOUR));
    assert!(
        matches!(
            &generation[1],
            Action::Write(WriteId(3), Write::Generation { .. })
        ),
        "{generation:?}"
    );
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(2, committed(&[ErrorCode::None]))
        ]
    );
    assert_eq!(
        m.written(2, Outcome::Committed),
        [
            stop_write_timer(2),
            answer(2, committed(&[ErrorCode::None]))
        ]
    );
    assert_eq!(m.state(), State::CompletingRebalance);
    let landed = m.written(3, Outcome::Committed);
    assert_eq!(landed.len(), 9);
    assert_eq!(m.state(), State::Stable);
    assert_eq!(
        m.send(3, commit("c3", 7, vec![(partition(17, 1), offset(1))])),
        [answer(3, committed(&[ErrorCode::IllegalGeneration]))]
    );
    assert_eq!(
        m.send(9, commit("c9", 8, vec![(partition(17, 1), offset(1))])),
        [answer(9, committed(&[ErrorCode::UnknownMemberId]))]
    );
    let from_c4 = m.send(4, commit("c4", 8, vec![(partition(17, 1), offset(1))]));
    assert_eq!(from_c4[0], start_session("c4"));
    assert!(matches!(&from_c4[1], Action::Write(..)));
}

#[test]
fn walk_j_a_simple_consumer_commits_with_generation_minus_one() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, simple_commit(vec![(partition(17, 3), offset(1250))])),
        [
            write(1, Write::Offsets(vec![(partition(17, 3), offset(1250))])),
            write_timer(1),
        ]
    );
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(1, committed(&[ErrorCode::None]))
        ]
    );
    assert_eq!(m.state(), State::Empty);
    assert_eq!(
        m.send(2, simple_commit(vec![(partition(17, 3), offset(1400))])),
        [
            write(2, Write::Offsets(vec![(partition(17, 3), offset(1400))])),
            write_timer(2),
        ]
    );
    m.written(2, Outcome::Committed);
    let with_generation = Request::Commit(mds_kafka_broker_core::group::Commit {
        generation: 5,
        member_id: None,
        instance_id: None,
        offsets: vec![(partition(17, 3), offset(1))],
    });
    assert_eq!(
        m.send(3, with_generation),
        [answer(3, committed(&[ErrorCode::UnknownMemberId]))]
    );
    assert_eq!(m.group.describe().protocol_type, "");
}
