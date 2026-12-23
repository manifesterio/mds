//! Which of a group's offsets a retention pass deletes.
use super::{CommittedOffset, State};
use crate::ids::{TopicNum, TopicPartition};
use std::collections::BTreeSet;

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
    todo!()
}
