//! The identifiers of brokers, runs and topics, and the validated topic name.
use std::fmt;

/// A broker's node id: the same across restarts of the broker.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct NodeId(pub i32);

/// One process lifetime of a broker. A restart is a new run of the same node.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RunId(pub u64);

/// The number a topic is stored under. A number is given out once and never reused, so a
/// recreated topic never meets the data of the topic it replaced.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicNum(pub u64);

/// The 16-byte id clients see for a topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicId(pub [u8; 16]);

impl fmt::Display for TopicId {
    /// 32 lowercase hexadecimal characters.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// A failure domain, such as an availability zone.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Zone(pub String);

impl fmt::Display for Zone {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl From<&str> for Zone {
    fn from(name: &str) -> Self {
        Self(name.to_owned())
    }
}

/// The topics a client may never create or auto-create.
pub const INTERNAL_TOPICS: &[&str] = &[
    "__consumer_offsets",
    "__transaction_state",
    "__cluster_metadata",
];

/// A topic name that Kafka accepts: 1 to 249 characters of `[a-zA-Z0-9._-]`, and not `.` or `..`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicName(String);

/// Why a string is not a topic name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum InvalidTopicName {
    Empty,
    /// More than 249 characters; the length found.
    TooLong(usize),
    /// A character outside `[a-zA-Z0-9._-]`.
    BadCharacter(char),
    /// The name is `.` or `..`.
    Dots,
}

impl fmt::Display for InvalidTopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Empty => f.write_str("the topic name is empty"),
            Self::TooLong(len) => write!(f, "the topic name has {len} characters, at most 249"),
            Self::BadCharacter(c) => write!(f, "the topic name has the character {c:?}"),
            Self::Dots => f.write_str("the topic name is `.` or `..`"),
        }
    }
}

impl std::error::Error for InvalidTopicName {}

impl TopicName {
    /// Checks `name` against the rules above.
    ///
    /// # Errors
    /// The first rule the name breaks.
    pub fn parse(name: &str) -> Result<Self, InvalidTopicName> {
        let allowed = |c: &char| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-');
        let len = name.chars().count();
        match name.chars().find(|c| !allowed(c)) {
            _ if name.is_empty() => Err(InvalidTopicName::Empty),
            _ if name == "." || name == ".." => Err(InvalidTopicName::Dots),
            _ if len > 249 => Err(InvalidTopicName::TooLong(len)),
            Some(c) => Err(InvalidTopicName::BadCharacter(c)),
            None => Ok(Self(name.to_owned())),
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Whether the name is one of [`INTERNAL_TOPICS`].
    pub fn is_internal(&self) -> bool {
        INTERNAL_TOPICS.contains(&self.as_str())
    }
}

impl fmt::Display for TopicName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A producer id, given out once in the cluster.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ProducerId(pub i64);

/// One partition of a topic.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicPartition {
    pub topic: TopicNum,
    pub partition: u32,
}

/// A file a broker wrote: its run and its number in that run, from 1. Never used twice.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileName {
    pub run: RunId,
    pub seq: u64,
}

/// The place of a file in the order files were committed, from 1. 0 is before every file.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct IngestSeq(pub u64);

/// A group's number: given at its first write, never given again.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupNum(pub u64);

/// A member's id, made by the group's owner: `{client id}-{uuid}`, or `{instance id}-{uuid}`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemberId(pub String);

/// A static member's `group.instance.id`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InstanceId(pub String);
