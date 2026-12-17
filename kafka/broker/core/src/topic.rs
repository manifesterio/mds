//! A topic as the catalog stores it.
use crate::configs::ConfigOverrides;
use crate::ids::{TopicId, TopicName, TopicNum};

/// One topic. Only the config overrides are kept; the defaults are filled in when described.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Topic {
    pub num: TopicNum,
    pub name: TopicName,
    pub id: TopicId,
    pub partitions: u32,
    pub replication_factor: i16,
    pub configs: ConfigOverrides,
    pub created_ms: u64,
}
