//! `OffsetCommit`, `OffsetDelete` and `DeleteGroups`: the checks in the order the owner runs them, and
//! what each does with its write.
#![allow(
    clippy::wildcard_imports,
    reason = "the harness is a list of short builders"
)]
use crate::common::machine::*;
use bytes::Bytes;
use mds_kafka_broker_core::group::{
    Action, Answer, Commit, CommittedOffset, Config, GroupRecord, Outcome, Request, State, Timer,
    Write, WriteId,
};
use mds_kafka_protocol::ErrorCode;

const THREE: [&str; 3] = ["c1", "c2", "c3"];

fn one_offset() -> Vec<(mds_kafka_broker_core::ids::TopicPartition, CommittedOffset)> {
    vec![(partition(17, 3), offset(1250))]
}

fn with_metadata(length: usize) -> CommittedOffset {
    CommittedOffset {
        metadata: "x".repeat(length),
        ..offset(1)
    }
}

fn offsets_write(number: u64) -> Vec<Action> {
    vec![
        write(number, Write::Offsets(one_offset())),
        write_timer(number),
    ]
}

fn delete_offsets_answer(codes: &[ErrorCode]) -> Answer {
    Answer::DeleteOffsets(Ok(codes.to_vec()))
}

fn named(topic: &str, number: u64, p: u32) -> (String, mds_kafka_broker_core::ids::TopicPartition) {
    (topic.to_owned(), partition(number, p))
}

fn commit_with(generation: i32, member: Option<&str>, instance_id: Option<&str>) -> Request {
    Request::Commit(Commit {
        generation,
        member_id: member.map(id),
        instance_id: instance_id.map(instance),
        offsets: one_offset(),
    })
}

#[test]
fn a_simple_consumer_commit_to_a_group_that_does_not_exist_is_written_and_the_group_kept() {
    let mut m = Machine::new();
    assert_eq!(m.send(1, simple_commit(one_offset())), offsets_write(1));
    assert_eq!(m.state(), State::Empty);
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(1, committed(&[ErrorCode::None]))
        ]
    );
}

#[test]
fn a_commit_with_a_generation_to_a_group_that_does_not_exist_is_illegal() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, commit_with(5, None, None)),
        [
            answer(1, committed(&[ErrorCode::IllegalGeneration])),
            Action::Forget
        ]
    );
}

#[test]
fn a_commit_to_a_group_that_is_being_deleted_is_not_available() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, simple_commit(one_offset())),
        [answer(2, committed(&[ErrorCode::CoordinatorNotAvailable]))]
    );
}

#[test]
fn a_simple_consumer_commits_to_an_empty_group() {
    let mut m = Machine::empty();
    assert_eq!(m.send(1, simple_commit(one_offset())), offsets_write(1));
}

#[test]
fn a_commit_with_a_generation_to_an_empty_group_is_unknown_member() {
    let mut m = Machine::empty();
    assert_eq!(
        m.send(1, commit_with(5, None, None)),
        [answer(1, committed(&[ErrorCode::UnknownMemberId]))]
    );
}

#[test]
fn a_commit_with_no_generation_and_no_member_to_a_group_with_members_is_unknown_member() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, simple_commit(one_offset())),
        [answer(1, committed(&[ErrorCode::UnknownMemberId]))]
    );
}

#[test]
fn a_commit_that_names_a_member_but_no_generation_is_illegal_generation() {
    let mut m = Machine::stable(&THREE);
    assert_eq!(
        m.send(1, commit_with(-1, Some("c1"), None)),
        [answer(1, committed(&[ErrorCode::IllegalGeneration]))]
    );
}

#[test]
fn a_commit_from_a_replaced_instance_a_stranger_or_the_wrong_generation_is_refused() {
    let mut m = Machine::stable_with(Config::default(), vec![("c1", Some("i1")), ("c2", None)]);
    let cases = [
        (
            commit_with(7, Some("c9"), Some("i1")),
            ErrorCode::FencedInstanceId,
        ),
        (
            commit_with(7, Some("c1"), Some("i2")),
            ErrorCode::UnknownMemberId,
        ),
        (commit_with(7, Some("c9"), None), ErrorCode::UnknownMemberId),
        (
            commit_with(6, Some("c2"), None),
            ErrorCode::IllegalGeneration,
        ),
    ];
    for (request, error) in cases {
        assert_eq!(m.send(1, request), [answer(1, committed(&[error]))]);
    }
}

#[test]
fn a_member_of_a_stable_group_commits_and_its_session_restarts() {
    let mut m = Machine::stable(&THREE);
    let mut expected = vec![start_session("c2")];
    expected.extend(offsets_write(1));
    assert_eq!(m.send(2, commit_with(7, Some("c2"), None)), expected);
}

#[test]
fn a_member_of_a_preparing_group_still_commits_for_the_old_generation() {
    let mut m = Machine::stable(&THREE);
    m.send(1, Request::Join(join("c1")));
    let mut expected = vec![start_session("c2")];
    expected.extend(offsets_write(1));
    assert_eq!(m.send(2, commit_with(7, Some("c2"), None)), expected);
}

#[test]
fn a_commit_to_a_completing_group_says_to_rejoin_or_that_the_generation_moved_on() {
    let mut m = Machine::completing(&THREE);
    assert_eq!(
        m.send(3, commit_with(8, Some("c3"), None)),
        [answer(3, committed(&[ErrorCode::RebalanceInProgress]))]
    );
    assert_eq!(
        m.send(3, commit_with(7, Some("c3"), None)),
        [answer(3, committed(&[ErrorCode::IllegalGeneration]))]
    );
}

#[test]
fn an_offset_whose_metadata_is_too_long_is_refused_and_the_others_are_written() {
    let mut m = Machine::empty();
    let offsets = vec![
        (partition(17, 1), with_metadata(4_096)),
        (partition(17, 2), with_metadata(4_097)),
        (partition(17, 3), offset(5)),
    ];
    assert_eq!(
        m.send(1, simple_commit(offsets)),
        [
            write(
                1,
                Write::Offsets(vec![
                    (partition(17, 1), with_metadata(4_096)),
                    (partition(17, 3), offset(5)),
                ])
            ),
            write_timer(1),
        ]
    );
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(
                1,
                committed(&[
                    ErrorCode::None,
                    ErrorCode::OffsetMetadataTooLarge,
                    ErrorCode::None
                ])
            ),
        ]
    );
}

#[test]
fn metadata_is_counted_in_characters_not_bytes() {
    let mut m = Machine::empty();
    let metadata = "é".repeat(4_096);
    let offsets = vec![(
        partition(17, 1),
        CommittedOffset {
            metadata: metadata.clone(),
            ..offset(1)
        },
    )];
    let actions = m.send(1, simple_commit(offsets));
    assert!(matches!(&actions[0], Action::Write(..)), "{actions:?}");
}

#[test]
fn a_commit_with_no_valid_offset_writes_nothing_and_a_new_group_is_forgotten() {
    let mut m = Machine::new();
    let offsets = vec![(partition(17, 2), with_metadata(4_097))];
    assert_eq!(
        m.send(1, simple_commit(offsets)),
        [
            answer(1, committed(&[ErrorCode::OffsetMetadataTooLarge])),
            Action::Forget
        ]
    );
}

#[test]
fn the_partitions_with_a_commit_in_flight_are_listed_until_it_ends() {
    let mut m = Machine::empty();
    m.send(1, simple_commit(one_offset()));
    m.send(
        2,
        simple_commit(vec![
            (partition(17, 3), offset(1)),
            (partition(17, 4), offset(2)),
        ]),
    );
    let listed: Vec<_> = m.group.committing().collect();
    assert_eq!(listed, [partition(17, 3), partition(17, 4)]);
    m.written(1, Outcome::Committed);
    let listed: Vec<_> = m.group.committing().collect();
    assert_eq!(listed, [partition(17, 3), partition(17, 4)]);
    m.written(2, Outcome::Committed);
    assert_eq!(m.group.committing().count(), 0);
}

#[test]
fn a_commit_whose_write_cannot_be_made_is_answered_with_the_error_for_each_offset() {
    for (outcome, error) in [
        (Outcome::Unavailable, ErrorCode::CoordinatorNotAvailable),
        (Outcome::TooLarge, ErrorCode::InvalidCommitOffsetSize),
    ] {
        let mut m = Machine::empty();
        m.send(1, simple_commit(one_offset()));
        assert_eq!(
            m.written(1, outcome),
            [stop_write_timer(1), answer(1, committed(&[error]))]
        );
        assert_eq!(m.group.committing().count(), 0);
    }
}

#[test]
fn a_commit_whose_write_does_not_answer_in_time_is_timed_out_and_the_outcome_is_applied_silently() {
    let mut m = Machine::empty();
    m.send(1, simple_commit(one_offset()));
    assert_eq!(
        m.fire(Timer::Write(WriteId(1))),
        [answer(1, committed(&[ErrorCode::RequestTimedOut]))]
    );
    assert_eq!(m.group.committing().count(), 1);
    assert_eq!(m.written(1, Outcome::Committed), []);
    assert_eq!(m.group.committing().count(), 0);
}

#[test]
fn a_commit_whose_write_is_fenced_is_answered_not_coordinator_and_the_group_goes() {
    let mut m = Machine::stable(&THREE);
    m.send(2, commit_with(7, Some("c2"), None));
    assert_eq!(
        m.written(1, Outcome::Fenced),
        [
            answer(2, committed(&[ErrorCode::NotCoordinator])),
            stop(session("c1")),
            stop(session("c2")),
            stop(session("c3")),
            stop(Timer::Write(WriteId(1))),
            Action::Forget,
        ]
    );
}

#[test]
fn an_offset_delete_to_a_group_that_does_not_exist_or_is_dead_is_group_id_not_found() {
    let mut m = Machine::new();
    let request = Request::DeleteOffsets(vec![named("orders", 17, 3)]);
    assert_eq!(
        m.send(1, request.clone()),
        [
            answer(1, Answer::DeleteOffsets(Err(ErrorCode::GroupIdNotFound))),
            Action::Forget
        ]
    );
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, request),
        [answer(
            2,
            Answer::DeleteOffsets(Err(ErrorCode::GroupIdNotFound))
        )]
    );
}

#[test]
fn an_offset_delete_to_an_empty_group_deletes_every_named_offset() {
    let mut m = Machine::empty();
    let request = Request::DeleteOffsets(vec![named("orders", 17, 3), named("orders", 17, 4)]);
    assert_eq!(
        m.send(1, request),
        [
            write(
                1,
                Write::DeleteOffsets(vec![partition(17, 3), partition(17, 4)])
            ),
            write_timer(1),
        ]
    );
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(
                1,
                delete_offsets_answer(&[ErrorCode::None, ErrorCode::None])
            )
        ]
    );
}

#[test]
fn an_offset_delete_to_a_group_with_members_keeps_the_topics_they_subscribe_to() {
    let mut m = Machine::stable(&THREE);
    let request = Request::DeleteOffsets(vec![named("orders", 17, 3), named("payments", 18, 0)]);
    assert_eq!(
        m.send(1, request),
        [
            write(1, Write::DeleteOffsets(vec![partition(18, 0)])),
            write_timer(1)
        ]
    );
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(
                1,
                delete_offsets_answer(&[ErrorCode::GroupSubscribedToTopic, ErrorCode::None])
            ),
        ]
    );
}

#[test]
fn an_offset_delete_with_nothing_to_delete_writes_nothing() {
    let mut m = Machine::stable(&THREE);
    let request = Request::DeleteOffsets(vec![named("orders", 17, 3)]);
    assert_eq!(
        m.send(1, request),
        [answer(
            1,
            delete_offsets_answer(&[ErrorCode::GroupSubscribedToTopic])
        )]
    );
}

#[test]
fn an_offset_delete_to_a_group_whose_subscriptions_are_unknown_keeps_every_topic() {
    let record = GroupRecord {
        stable: true,
        generation: 7,
        protocol_type: "consumer".to_owned(),
        protocol: "range".to_owned(),
        leader: "c1".to_owned(),
        state_ms: 500,
    };
    let unreadable = mds_kafka_broker_core::group::MemberRecord {
        subscription: Bytes::from_static(b"x"),
        ..member_record("c1", None)
    };
    let mut m = Machine::loaded(Config::default(), record, vec![unreadable]).0;
    assert!(m.group.subscribed().is_none());
    let request = Request::DeleteOffsets(vec![named("payments", 18, 0)]);
    assert_eq!(
        m.send(1, request),
        [answer(
            1,
            delete_offsets_answer(&[ErrorCode::GroupSubscribedToTopic])
        )]
    );
}

#[test]
fn an_offset_delete_to_a_group_of_another_protocol_type_with_members_is_non_empty() {
    let record = GroupRecord {
        stable: true,
        generation: 7,
        protocol_type: "connect".to_owned(),
        protocol: "range".to_owned(),
        leader: "c1".to_owned(),
        state_ms: 500,
    };
    let mut m = Machine::loaded(Config::default(), record, vec![member_record("c1", None)]).0;
    let request = Request::DeleteOffsets(vec![named("payments", 18, 0)]);
    assert_eq!(
        m.send(1, request),
        [answer(
            1,
            Answer::DeleteOffsets(Err(ErrorCode::NonEmptyGroup))
        )]
    );
}

#[test]
fn an_offset_delete_whose_write_fails_answers_the_whole_request() {
    let mut m = Machine::empty();
    m.send(1, Request::DeleteOffsets(vec![named("orders", 17, 3)]));
    assert_eq!(
        m.written(1, Outcome::Unavailable),
        [
            stop_write_timer(1),
            answer(
                1,
                Answer::DeleteOffsets(Err(ErrorCode::CoordinatorNotAvailable))
            )
        ]
    );
}

#[test]
fn deleting_an_empty_group_writes_the_delete_and_the_group_is_dead_until_it_lands() {
    let mut m = Machine::empty();
    assert_eq!(
        m.send(1, Request::Delete),
        [write(1, Write::DeleteGroup), write_timer(1)]
    );
    assert_eq!(m.state(), State::Dead);
    assert_eq!(
        m.written(1, Outcome::Committed),
        [
            stop_write_timer(1),
            answer(1, Answer::Delete(ErrorCode::None)),
            Action::Forget
        ]
    );
}

#[test]
fn deleting_a_group_that_does_not_exist_or_is_dead_is_group_id_not_found() {
    let mut m = Machine::new();
    assert_eq!(
        m.send(1, Request::Delete),
        [
            answer(1, Answer::Delete(ErrorCode::GroupIdNotFound)),
            Action::Forget
        ]
    );
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.send(2, Request::Delete),
        [answer(2, Answer::Delete(ErrorCode::GroupIdNotFound))]
    );
}

#[test]
fn a_delete_whose_write_cannot_be_made_leaves_the_group_empty() {
    let mut m = Machine::empty();
    m.send(1, Request::Delete);
    assert_eq!(
        m.written(1, Outcome::Unavailable),
        [
            stop_write_timer(1),
            answer(1, Answer::Delete(ErrorCode::CoordinatorNotAvailable))
        ]
    );
    assert_eq!(m.state(), State::Empty);
}
