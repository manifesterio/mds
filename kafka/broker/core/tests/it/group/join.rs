//! `JoinGroup`: the checks in the order the owner runs them, and what each kind of join does.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use mds_kafka_broker_core::group::{Action, Config, Join, Request, State, Timer};
use mds_kafka_protocol::ErrorCode;

fn max_two() -> Config {
    Config {
        max_size: 2,
        ..Config::default()
    }
}

#[test]
fn a_join_without_a_member_id_to_a_group_that_does_not_exist_names_the_new_member() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, Request::Join(fresh("c1"))),
        [
            start(pending("c1"), SESSION),
            answer(1, refused(ErrorCode::MemberIdRequired, "c1")),
        ]
    );
    assert_eq!(m.state(), State::Empty);
}

#[test]
fn a_join_with_a_member_id_to_a_group_that_does_not_exist_is_unknown_and_the_group_is_forgotten() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [
            answer(1, refused(ErrorCode::UnknownMemberId, "c1")),
            Action::Forget
        ]
    );
}

#[test]
fn a_session_timeout_outside_the_limits_is_refused() {
    for session_ms in [5_999, 1_800_001] {
        let mut m = Machine::stable(&["c1"]);
        let request = Request::Join(Join {
            session_ms,
            ..join("c1")
        });
        assert_eq!(
            m.send(1, request),
            [answer(1, refused(ErrorCode::InvalidSessionTimeout, "c1"))]
        );
    }
}

#[test]
fn a_session_timeout_at_the_limits_is_accepted() {
    for session_ms in [6_000, 1_800_000] {
        let mut m = Machine::stable(&["c1", "c2"]);
        let request = Request::Join(Join {
            session_ms,
            ..join("c1")
        });
        assert_eq!(m.send(1, request), [start(Timer::Join, REBALANCE)]);
    }
}

#[test]
fn a_refused_join_to_a_group_that_does_not_exist_forgets_the_group() {
    let mut m = Machine::new();
    let request = Request::Join(Join {
        session_ms: 100,
        ..fresh("c1")
    });
    assert_eq!(
        m.send(1, request),
        [
            answer(1, refused(ErrorCode::InvalidSessionTimeout, "")),
            Action::Forget
        ]
    );
}

#[test]
fn a_new_consumer_is_told_its_member_id_first_even_in_a_stable_group() {
    let mut m = Machine::stable(&["c1", "c2"]);
    assert_eq!(
        m.send(4, Request::Join(fresh("c4"))),
        [
            start(pending("c4"), SESSION),
            answer(4, refused(ErrorCode::MemberIdRequired, "c4")),
        ]
    );
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn a_join_without_a_member_id_from_an_old_client_makes_a_new_member_at_once() {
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
fn a_static_member_without_a_member_id_is_not_told_its_id_first() {
    let mut m = Machine::new();
    let request = Request::Join(Join {
        instance_id: Some(instance("i1")),
        ..fresh("c1")
    });
    assert_eq!(
        m.send(1, request),
        [
            start(new_member("c1"), 300_000),
            start(Timer::InitialJoin, 3_000)
        ]
    );
}

#[test]
fn a_pending_member_that_rejoins_with_its_id_becomes_a_new_member() {
    let mut m = Machine::new();
    m.send(1, Request::Join(fresh("c1")));
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [
            stop(pending("c1")),
            start(new_member("c1"), 300_000),
            start(Timer::InitialJoin, 3_000),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn the_first_member_to_join_an_empty_group_sets_its_protocol_type() {
    let mut m = Machine::empty();
    let request = Request::Join(Join {
        protocol_type: "connect".to_owned(),
        ..fresh_v3("c1")
    });
    m.send(1, request);
    assert_eq!(m.group.describe().protocol_type, "connect");
}

#[test]
fn an_empty_group_takes_any_join_however_small_the_group_may_be() {
    let mut m = Machine::with_config(Config {
        max_size: 0,
        ..Config::default()
    });
    assert_eq!(
        m.send(1, Request::Join(fresh_v3("c1"))),
        [
            start(new_member("c1"), 300_000),
            start(Timer::InitialJoin, 3_000)
        ]
    );
}

#[test]
fn a_group_that_is_preparing_a_rebalance_refuses_a_member_beyond_the_size_it_has_parked() {
    let mut m = Machine::with_config(max_two());
    m.send(1, Request::Join(fresh_v3("c1")));
    m.send(2, Request::Join(fresh_v3("c2")));
    assert_eq!(
        m.send(3, Request::Join(fresh_v3("c3"))),
        [answer(3, refused(ErrorCode::GroupMaxSizeReached, ""))]
    );
}

#[test]
fn a_stable_group_at_its_size_refuses_a_new_member_and_takes_a_known_one() {
    let mut m = Machine::stable_with(max_two(), vec![("c1", None), ("c2", None)]);
    assert_eq!(
        m.send(3, Request::Join(fresh_v3("c3"))),
        [answer(3, refused(ErrorCode::GroupMaxSizeReached, ""))]
    );
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [start(Timer::Join, REBALANCE)]
    );
}

#[test]
fn a_member_that_is_known_but_not_parked_is_removed_when_the_group_has_parked_its_size() {
    let mut m = Machine::stable_with(max_two(), vec![("c1", None), ("c2", None), ("c3", None)]);
    assert_eq!(
        m.group.describe().state,
        State::PreparingRebalance,
        "a group loaded above its size starts a rebalance at once"
    );
    m.send(1, Request::Join(join("c1")));
    m.send(2, Request::Join(join("c2")));
    assert_eq!(
        m.send(3, Request::Join(join("c3"))),
        [
            stop(session("c3")),
            answer(3, refused(ErrorCode::GroupMaxSizeReached, ""))
        ]
    );
    assert_eq!(m.group.describe().members.len(), 2);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_join_to_a_group_that_is_being_deleted_is_not_available() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, Request::Join(fresh("c1"))),
        [answer(2, refused(ErrorCode::CoordinatorNotAvailable, ""))]
    );
}

#[test]
fn an_empty_group_refuses_a_join_with_no_protocol_type_or_no_protocols() {
    for join in [
        Join {
            protocol_type: String::new(),
            ..fresh_v3("c1")
        },
        Join {
            protocols: Vec::new(),
            ..fresh_v3("c1")
        },
    ] {
        let mut m = Machine::new();
        assert_eq!(
            m.send(1, Request::Join(join)),
            [
                answer(1, refused(ErrorCode::InconsistentGroupProtocol, "")),
                Action::Forget
            ]
        );
    }
}

#[test]
fn a_group_with_members_refuses_another_protocol_type_and_protocols_no_member_supports() {
    for join in [
        Join {
            protocol_type: "connect".to_owned(),
            ..join("c1")
        },
        Join {
            protocols: vec![protocol("roundrobin", &["orders"])],
            ..join("c1")
        },
        Join {
            protocols: Vec::new(),
            ..join("c1")
        },
    ] {
        let mut m = Machine::stable(&["c1", "c2"]);
        assert_eq!(
            m.send(1, Request::Join(join)),
            [answer(
                1,
                refused(ErrorCode::InconsistentGroupProtocol, "c1")
            )]
        );
    }
}

#[test]
fn a_member_id_that_belongs_to_another_instance_id_is_fenced() {
    let mut m = Machine::stable_with(Config::default(), vec![("c1", Some("i1")), ("c2", None)]);
    let request = Request::Join(Join {
        instance_id: Some(instance("i1")),
        ..join("c9")
    });
    assert_eq!(
        m.send(9, request),
        [answer(9, refused(ErrorCode::FencedInstanceId, "c9"))]
    );
}

#[test]
fn a_member_id_that_is_not_in_the_group_is_unknown() {
    let mut m = Machine::stable_with(Config::default(), vec![("c1", Some("i1")), ("c2", None)]);
    let unmapped_instance = Request::Join(Join {
        instance_id: Some(instance("i2")),
        ..join("c1")
    });
    assert_eq!(
        m.send(1, unmapped_instance),
        [answer(1, refused(ErrorCode::UnknownMemberId, "c1"))]
    );
    assert_eq!(
        m.send(9, Request::Join(join("c9"))),
        [answer(9, refused(ErrorCode::UnknownMemberId, "c9"))]
    );
}

#[test]
fn a_member_of_a_preparing_group_that_rejoins_with_new_protocols_is_parked() {
    let mut m = Machine::stable(&["c1", "c2", "c3"]);
    m.send(1, Request::Join(join("c1")));
    let request = Request::Join(Join {
        protocols: vec![
            protocol("range", &["orders", "payments"]),
            protocol("roundrobin", &["orders"]),
        ],
        ..join("c2")
    });
    assert_eq!(m.send(2, request), []);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_follower_of_a_stable_group_that_rejoins_unchanged_is_answered_at_once() {
    let mut m = Machine::stable(&["c1", "c2", "c3"]);
    assert_eq!(
        m.send(2, Request::Join(join("c2"))),
        [answer(2, joined(7, "c1", "c2", &[]))]
    );
    assert_eq!(m.state(), State::Stable);
}

#[test]
fn a_follower_of_a_stable_group_that_changes_its_metadata_starts_a_rebalance() {
    let mut m = Machine::stable(&["c1", "c2", "c3"]);
    let request = Request::Join(Join {
        protocols: vec![protocol("range", &["orders", "payments"])],
        ..join("c2")
    });
    assert_eq!(m.send(2, request), [start(Timer::Join, REBALANCE)]);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn the_leader_of_a_stable_group_that_rejoins_starts_a_rebalance() {
    let mut m = Machine::stable(&["c1", "c2", "c3"]);
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [start(Timer::Join, REBALANCE)]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_new_member_of_a_stable_group_starts_a_rebalance() {
    let mut m = Machine::stable(&["c1", "c2", "c3"]);
    assert_eq!(
        m.send(4, Request::Join(fresh_v3("c4"))),
        [
            start(new_member("c4"), 300_000),
            start(Timer::Join, REBALANCE)
        ]
    );
}

#[test]
fn a_member_that_rejoins_a_completing_group_unchanged_is_answered_at_once() {
    let mut m = Machine::completing(&["c1", "c2", "c3"]);
    assert_eq!(
        m.send(1, Request::Join(join("c1"))),
        [answer(1, joined(8, "c1", "c1", &["c1", "c2", "c3"]))]
    );
    assert_eq!(
        m.send(2, Request::Join(join("c2"))),
        [answer(2, joined(8, "c1", "c2", &[]))]
    );
    assert_eq!(m.state(), State::CompletingRebalance);
}

#[test]
fn a_member_that_changes_its_metadata_in_a_completing_group_ends_the_wait_for_syncs() {
    let mut m = Machine::completing(&["c1", "c2", "c3"]);
    m.send(3, sync("c3", 8, &[]));
    let request = Request::Join(Join {
        protocols: vec![protocol("range", &["orders", "payments"])],
        ..join("c2")
    });
    assert_eq!(
        m.send(2, request),
        [
            stop(Timer::Sync),
            start_session("c3"),
            answer(3, sync_error(ErrorCode::RebalanceInProgress)),
            start(Timer::Join, REBALANCE),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_new_member_in_a_completing_group_ends_the_wait_for_syncs() {
    let mut m = Machine::completing(&["c1", "c2"]);
    m.send(2, sync("c2", 8, &[]));
    assert_eq!(
        m.send(4, Request::Join(fresh_v3("c4"))),
        [
            start(new_member("c4"), 300_000),
            stop(Timer::Sync),
            start_session("c2"),
            answer(2, sync_error(ErrorCode::RebalanceInProgress)),
            start(Timer::Join, REBALANCE),
        ]
    );
}

#[test]
fn a_join_that_a_member_repeats_while_parked_answers_the_first() {
    let mut m = Machine::stable(&["c1", "c2"]);
    m.send(1, Request::Join(join("c1")));
    assert_eq!(
        m.send(11, Request::Join(join("c1"))),
        [answer(1, refused(ErrorCode::RebalanceInProgress, "c1"))]
    );
}
