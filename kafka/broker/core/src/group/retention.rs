//! Which of a group's offsets a retention pass deletes.
use super::{CommittedOffset, Group, Phase, State, Stored};
use crate::ids::{TopicNum, TopicPartition};
use mds_kafka_protocol::consumer::CONSUMER;
use std::collections::BTreeSet;

/// What a retention pass reads of a group that its owner holds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Standing {
    pub state: State,
    pub protocol_type: String,
    /// When the group's state began.
    pub state_ms: u64,
    /// The names of the topics the members subscribe to, when known.
    pub subscribed: Option<BTreeSet<String>>,
    /// The partitions with a commit that has not ended.
    pub committing: BTreeSet<TopicPartition>,
}

impl Group {
    /// What a retention pass reads of the group now.
    pub fn standing(&self) -> Standing {
        Standing {
            state: self.state(),
            protocol_type: self.protocol_type.clone(),
            state_ms: self.state_ms,
            subscribed: self.subscribed.clone(),
            committing: self.committing.keys().copied().collect(),
        }
    }

    /// Whether the owner can drop the group from memory and lose nothing: it is Empty, no member
    /// is pending, no write is asked for that has not ended, and `groups` holds its record.
    pub fn at_rest(&self) -> bool {
        matches!(self.phase, Phase::Empty)
            && self.pending.is_empty()
            && self.writes.is_empty()
            && self.stored != Stored::Behind
    }

    /// After a retention pass: an Empty group whose record could not be written asks for the
    /// write again, so that it can rest.
    pub(super) fn rewrite_empty(&mut self) {
        if matches!(self.phase, Phase::Empty) && self.stored == Stored::Behind {
            self.write_empty();
        }
    }
}

/// What a retention pass knows of a group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Kept<'a> {
    pub state: State,
    /// Empty for a group that never had members: a simple consumer's.
    pub protocol_type: &'a str,
    /// When the group's state began; for an Empty group, the start of its offsets' retention.
    pub state_ms: u64,
    /// The numbers of the topics the members subscribe to, when known.
    pub subscribed: Option<&'a BTreeSet<TopicNum>>,
}

/// The offsets a pass at `now_ms` deletes, out of the group's `offsets`.
///
/// An offset of a topic that no longer exists (`exists` says so) goes in any state. For the
/// others the group's state decides; where it lets offsets go, one that names its own `expire_ms`
/// goes once `now_ms` reaches that, instead of by the clock of its rule:
/// - Empty with a protocol type: every offset goes together once `retention_ms` has passed since
///   the group turned Empty, however late it was committed.
/// - A group with no protocol type, which never had members: each offset goes `retention_ms`
///   after its own commit.
/// - Stable with the `consumer` protocol type and known subscriptions: each offset of a topic that
///   no member subscribes to goes `retention_ms` after its commit.
/// - Anything else, a group mid-rebalance, or a Stable group of another protocol or with
///   subscriptions that cannot be read: nothing goes.
pub fn expired(
    group: &Kept<'_>,
    offsets: &[(TopicPartition, CommittedOffset)],
    exists: impl Fn(TopicNum) -> bool,
    now_ms: u64,
    retention_ms: u64,
) -> Vec<TopicPartition> {
    let due = |offset: &CommittedOffset, clock_ms: u64| {
        let expiry = offset
            .expire_ms
            .unwrap_or_else(|| clock_ms.saturating_add(retention_ms));
        now_ms >= expiry
    };
    let goes = |partition: &TopicPartition, offset: &CommittedOffset| {
        if !exists(partition.topic) {
            return true;
        }
        match group.state {
            State::Empty if group.protocol_type.is_empty() => due(offset, offset.commit_ms),
            State::Empty => due(offset, group.state_ms),
            State::Stable if group.protocol_type == CONSUMER => {
                let unsubscribed = group
                    .subscribed
                    .is_some_and(|topics| !topics.contains(&partition.topic));
                unsubscribed && due(offset, offset.commit_ms)
            }
            _ => false,
        }
    };
    let deleted = offsets
        .iter()
        .filter(|(partition, offset)| goes(partition, offset));
    deleted.map(|(partition, _)| *partition).collect()
}
