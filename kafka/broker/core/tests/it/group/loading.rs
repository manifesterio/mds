//! A group loaded from what was stored, a group that does not exist, and what `DescribeGroups` and
//! the retention pass are shown of a group.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use bytes::Bytes;
use mds_kafka_broker_core::group::retention::Standing;
use mds_kafka_broker_core::group::{
    Action, Config, Described, GroupRecord, MemberRecord, Outcome, Request, State, Timer,
};
use mds_kafka_broker_core::ids::{InstanceId, MemberId};
use std::collections::BTreeSet;

const THREE: [&str; 3] = ["c1", "c2", "c3"];

fn topics(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

#[test]
fn a_stable_record_loads_a_stable_group_and_starts_every_session_afresh() {
    let record = stable_record(7, "c1", 500);
    let members = THREE.iter().map(|m| member_record(m, None)).collect();
    let (m, actions) = Machine::loaded(Config::default(), record, members);
    assert_eq!(
        actions,
        [
            start_session("c1"),
            start_session("c2"),
            start_session("c3")
        ]
    );
    assert_eq!(m.state(), State::Stable);
    assert_eq!(m.group.subscribed(), Some(&topics(&["orders"])));
}

#[test]
fn an_empty_record_loads_an_empty_group_that_is_never_forgotten() {
    let mut m = Machine::empty();
    assert_eq!(m.state(), State::Empty);
    assert_eq!(m.fire(Timer::Join), []);
    assert_eq!(m.fire(pending("c1")), []);
    assert_eq!(m.group.describe().protocol_type, "consumer");
}

#[test]
fn a_loaded_group_whose_members_exceed_the_size_starts_a_rebalance_at_once() {
    let config = Config {
        max_size: 2,
        ..Config::default()
    };
    let record = stable_record(7, "c1", 500);
    let members = THREE.iter().map(|m| member_record(m, None)).collect();
    let (m, actions) = Machine::loaded(config, record, members);
    assert_eq!(
        actions,
        [
            start_session("c1"),
            start_session("c2"),
            start_session("c3"),
            start(Timer::Join, REBALANCE),
        ]
    );
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_loaded_member_keeps_only_the_protocol_of_the_group_so_a_follower_offering_more_rebalances() {
    let mut m = Machine::stable(&THREE);
    let two_protocols = Request::Join(mds_kafka_broker_core::group::Join {
        protocols: vec![
            protocol("range", &["orders"]),
            protocol("roundrobin", &["orders"]),
        ],
        ..join("c2")
    });
    assert_eq!(m.send(2, two_protocols), [start(Timer::Join, REBALANCE)]);
    assert_eq!(m.state(), State::PreparingRebalance);
}

#[test]
fn a_loaded_member_that_rejoins_with_the_same_protocol_and_subscription_changes_nothing() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(2, Request::Join(join("c2"))),
        [answer(2, joined(7, "c1", "c2", &[]))]
    );
}

#[test]
fn a_loaded_sessions_fire_as_they_do_in_a_group_that_was_never_unloaded() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(m.fire(session("c3")), [start(Timer::Join, REBALANCE)]);
    assert_eq!(m.group.describe().members.len(), 2);
}

#[test]
fn a_group_that_does_not_exist_is_dead_with_no_members_and_nothing_is_subscribed() {
    let m = Machine::new();
    assert_eq!(
        m.group.describe(),
        Described {
            state: State::Dead,
            protocol_type: String::new(),
            protocol: String::new(),
            members: Vec::new(),
        }
    );
    assert!(m.group.subscribed().is_none());
}

#[test]
fn a_stable_group_is_described_with_its_subscriptions_and_assignments() {
    let m = Machine::stable_with(Config::default(), vec![("c1", Some("i1")), ("c2", None)]);
    let described = m.group.describe();
    assert_eq!(described.state, State::Stable);
    assert_eq!(described.protocol_type, "consumer");
    assert_eq!(described.protocol, "range");
    assert_eq!(
        described.members,
        [member_record("c1", Some("i1")), member_record("c2", None)]
    );
}

#[test]
fn a_group_that_is_not_stable_is_described_without_protocol_subscriptions_or_assignments() {
    let mut m = Machine::stable(&THREE);
    m.send(1, Request::Join(join("c1")));
    let described = m.group.describe();
    assert_eq!(described.state, State::PreparingRebalance);
    assert_eq!(described.protocol, "");
    let expected: Vec<MemberRecord> = THREE
        .iter()
        .map(|name| MemberRecord {
            subscription: Bytes::new(),
            assignment: Bytes::new(),
            ..member_record(name, None)
        })
        .collect();
    assert_eq!(described.members, expected);
    let completing = Machine::completing(&THREE).group.describe();
    assert_eq!(completing.state, State::CompletingRebalance);
    assert_eq!(completing.members, expected);
}

#[test]
fn the_subscriptions_are_worked_out_when_a_generation_is_made() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(m.group.subscribed(), Some(&topics(&["orders"])));
    let wider = Request::Join(mds_kafka_broker_core::group::Join {
        protocols: vec![protocol("range", &["orders", "payments"])],
        ..join("c2")
    });
    m.send(2, wider);
    m.send(1, Request::Join(join("c1")));
    m.send(3, Request::Join(join("c3")));
    assert_eq!(m.state(), State::CompletingRebalance);
    assert_eq!(m.group.subscribed(), Some(&topics(&["orders", "payments"])));
}

#[test]
fn subscriptions_are_unknown_when_the_protocol_type_is_not_consumer_or_a_subscription_is_unreadable()
 {
    let connect = GroupRecord {
        protocol_type: "connect".to_owned(),
        ..stable_record(7, "c1", 500)
    };
    let (m, _) = Machine::loaded(Config::default(), connect, vec![member_record("c1", None)]);
    assert!(m.group.subscribed().is_none());
    let unreadable = MemberRecord {
        subscription: Bytes::from_static(b"x"),
        ..member_record("c1", None)
    };
    let (m, _) = Machine::loaded(
        Config::default(),
        stable_record(7, "c1", 500),
        vec![unreadable],
    );
    assert!(m.group.subscribed().is_none());
}

#[test]
fn a_group_made_by_a_commit_is_kept_and_one_that_was_never_written_to_is_forgotten() {
    let mut m = Machine::new();
    m.send(1, simple_commit(vec![(partition(17, 3), offset(1))]));
    m.written(1, Outcome::Committed);
    assert_eq!(m.fire(pending("c1")), []);
    let mut forgotten = Machine::new();
    assert_eq!(
        forgotten
            .send(1, Request::Heartbeat(caller("c1", 1)))
            .last(),
        Some(&Action::Forget)
    );
}

#[test]
fn a_member_of_a_loaded_group_has_the_ids_the_record_gave() {
    let m = Machine::stable_with(Config::default(), vec![("c1", Some("i1"))]);
    let described = m.group.describe();
    assert_eq!(described.members[0].id, MemberId("c1".to_owned()));
    assert_eq!(
        described.members[0].instance_id,
        Some(InstanceId("i1".to_owned()))
    );
}

#[test]
fn what_a_retention_pass_reads_is_the_state_the_clock_the_subscriptions_and_the_commits_in_flight()
{
    let m = Machine::empty();
    let standing = Standing {
        state: State::Empty,
        protocol_type: "consumer".to_owned(),
        state_ms: 500,
        subscribed: None,
        committing: BTreeSet::new(),
    };
    assert_eq!(m.group.standing(), standing);
    let mut m = Machine::stable(&THREE);
    m.send(1, commit("c1", 7, vec![(partition(7, 2), offset(5))]));
    let commit_in_flight = BTreeSet::from([partition(7, 2)]);
    let standing = m.group.standing();
    assert_eq!(standing.state, State::Stable);
    assert_eq!(standing.state_ms, 500);
    assert_eq!(standing.subscribed, Some(topics(&["orders"])));
    assert_eq!(standing.committing, commit_in_flight);
}

#[test]
fn a_group_is_at_rest_when_it_is_empty_with_nothing_pending_and_no_write_on_its_way() {
    let mut m = Machine::empty();
    assert!(m.group.at_rest());
    m.send(1, simple_commit(vec![(partition(7, 2), offset(5))]));
    assert!(!m.group.at_rest(), "a commit is on its way");
    m.written(1, Outcome::Committed);
    assert!(m.group.at_rest());
    m.send(2, Request::Join(fresh("c9")));
    assert!(
        !m.group.at_rest(),
        "a member was given an id and has not come back"
    );
    m.fire(pending("c9"));
    assert!(m.group.at_rest());
    assert!(!Machine::stable(&THREE).group.at_rest());
    let mut m = Machine::empty();
    m.send(3, Request::Delete);
    assert!(!m.group.at_rest(), "the group is being deleted");
}
