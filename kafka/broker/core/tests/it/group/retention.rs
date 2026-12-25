//! Which of a group's offsets a retention pass deletes.
use mds_kafka_broker_core::group::retention::{Kept, expired};
use mds_kafka_broker_core::group::{CommittedOffset, State};
use mds_kafka_broker_core::ids::{TopicNum, TopicPartition};
use std::collections::BTreeSet;

const DAY: u64 = 86_400_000;
const RETENTION: u64 = 7 * DAY;

/// Topic 9 was deleted.
fn exists(topic: TopicNum) -> bool {
    topic != TopicNum(9)
}

fn at(topic: u64) -> TopicPartition {
    TopicPartition {
        topic: TopicNum(topic),
        partition: 0,
    }
}

fn committed(commit_ms: u64, expire_ms: Option<u64>) -> CommittedOffset {
    CommittedOffset {
        offset: 1,
        leader_epoch: None,
        metadata: String::new(),
        commit_ms,
        expire_ms,
    }
}

struct Row {
    name: &'static str,
    state: State,
    protocol_type: &'static str,
    state_ms: u64,
    subscribed: Option<&'static [u64]>,
    offsets: Vec<(TopicPartition, CommittedOffset)>,
    now: u64,
    deleted: Vec<TopicPartition>,
}

fn empty(
    name: &'static str,
    offsets: Vec<(TopicPartition, CommittedOffset)>,
    now: u64,
    deleted: Vec<TopicPartition>,
) -> Row {
    Row {
        name,
        state: State::Empty,
        protocol_type: "consumer",
        state_ms: 0,
        subscribed: None,
        offsets,
        now,
        deleted,
    }
}

fn simple(
    name: &'static str,
    offsets: Vec<(TopicPartition, CommittedOffset)>,
    now: u64,
    deleted: Vec<TopicPartition>,
) -> Row {
    Row {
        protocol_type: "",
        ..empty(name, offsets, now, deleted)
    }
}

fn stable(
    name: &'static str,
    subscribed: Option<&'static [u64]>,
    offsets: Vec<(TopicPartition, CommittedOffset)>,
    now: u64,
    deleted: Vec<TopicPartition>,
) -> Row {
    Row {
        state: State::Stable,
        subscribed,
        ..empty(name, offsets, now, deleted)
    }
}

/// A group in a state that keeps its offsets, with two offsets, one with an expiry long gone.
fn keeping(name: &'static str, state: State, protocol_type: &'static str) -> Row {
    Row {
        state,
        protocol_type,
        subscribed: Some(&[1]),
        ..empty(
            name,
            vec![(at(1), committed(0, None)), (at(2), committed(0, Some(1)))],
            RETENTION * 2,
            vec![],
        )
    }
}

fn empty_group_rows() -> Vec<Row> {
    vec![
        empty(
            "an empty group that once had members loses every offset together after the retention, however late one was committed",
            vec![
                (at(1), committed(0, None)),
                (at(2), committed(3 * DAY, None)),
            ],
            RETENTION,
            vec![at(1), at(2)],
        ),
        empty(
            "an empty group that once had members keeps its offsets until the retention has passed",
            vec![(at(1), committed(0, None)), (at(2), committed(0, None))],
            RETENTION - 1,
            vec![],
        ),
        empty(
            "an offset that names its own expiry goes at that time",
            vec![
                (at(1), committed(0, Some(DAY))),
                (at(2), committed(0, None)),
            ],
            2 * DAY,
            vec![at(1)],
        ),
        empty(
            "an offset is kept until the clock reaches its expiry",
            vec![(at(1), committed(0, Some(DAY)))],
            DAY - 1,
            vec![],
        ),
        empty(
            "an offset goes at the moment the clock reaches its expiry",
            vec![(at(1), committed(0, Some(DAY)))],
            DAY,
            vec![at(1)],
        ),
        simple(
            "a group that never had members loses each offset by its own commit time",
            vec![
                (at(1), committed(0, None)),
                (at(2), committed(3 * DAY, None)),
            ],
            RETENTION,
            vec![at(1)],
        ),
        simple(
            "a group that never had members loses an offset by its expiry when it has one",
            vec![
                (at(1), committed(0, Some(DAY))),
                (at(2), committed(DAY, None)),
            ],
            2 * DAY,
            vec![at(1)],
        ),
    ]
}

fn consumer_group_rows() -> Vec<Row> {
    vec![
        stable(
            "a stable consumer group loses the offsets of a topic no member subscribes to, by commit time",
            Some(&[1]),
            vec![
                (at(1), committed(0, None)),
                (at(2), committed(0, None)),
                (at(3), committed(3 * DAY, None)),
            ],
            RETENTION,
            vec![at(2)],
        ),
        stable(
            "a stable consumer group loses an unsubscribed offset by its expiry when it has one",
            Some(&[1]),
            vec![
                (at(2), committed(0, Some(DAY))),
                (at(1), committed(0, Some(DAY))),
            ],
            2 * DAY,
            vec![at(2)],
        ),
        stable(
            "a stable group whose subscriptions are unknown loses nothing",
            None,
            vec![(at(1), committed(0, None))],
            RETENTION * 2,
            vec![],
        ),
        keeping(
            "a group that is preparing a rebalance loses nothing",
            State::PreparingRebalance,
            "consumer",
        ),
        keeping(
            "a group that is completing a rebalance loses nothing",
            State::CompletingRebalance,
            "consumer",
        ),
        keeping(
            "a stable group of another protocol type loses nothing",
            State::Stable,
            "connect",
        ),
        keeping("a dead group loses nothing", State::Dead, "consumer"),
    ]
}

fn deleted_topic_rows() -> Vec<Row> {
    vec![
        stable(
            "an offset of a deleted topic goes whatever the clock says",
            Some(&[1, 9]),
            vec![
                (at(9), committed(RETENTION * 2, None)),
                (at(1), committed(0, None)),
            ],
            RETENTION * 2,
            vec![at(9)],
        ),
        Row {
            state: State::PreparingRebalance,
            ..empty(
                "an offset of a deleted topic goes in every state",
                vec![(at(9), committed(0, None)), (at(1), committed(0, None))],
                1,
                vec![at(9)],
            )
        },
        empty(
            "an offset of a deleted topic goes from an empty group before its retention",
            vec![(at(9), committed(0, None)), (at(1), committed(0, None))],
            1,
            vec![at(9)],
        ),
    ]
}

#[test]
fn retention_deletes_what_the_rules_of_each_group_allow() {
    let rows = empty_group_rows()
        .into_iter()
        .chain(consumer_group_rows())
        .chain(deleted_topic_rows());
    for row in rows {
        let subscribed: Option<BTreeSet<TopicNum>> = row
            .subscribed
            .map(|topics| topics.iter().copied().map(TopicNum).collect());
        let group = Kept {
            state: row.state,
            protocol_type: row.protocol_type,
            state_ms: row.state_ms,
            subscribed: subscribed.as_ref(),
        };
        let deleted = expired(&group, &row.offsets, exists, row.now, RETENTION);
        assert_eq!(deleted, row.deleted, "{}", row.name);
    }
}
