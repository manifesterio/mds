//! A produced batch: the checks that need no stored state, and what is kept of it.
use crate::configs::{ConfigOverrides, config_def};
use crate::ids::ProducerId;
use bytes::Bytes;

/// The topic configs a produce obeys.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProduceConfigs {
    pub max_message_bytes: usize,
    pub timestamps: Timestamps,
}

/// Whose timestamps a topic keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Timestamps {
    /// The broker's: the batch header is stamped, its records are not read.
    LogAppend,
    /// The producer's. Records are read only when a bound is set.
    Create {
        before_max_ms: Option<u64>,
        after_max_ms: Option<u64>,
    },
}

/// The producer fields of an idempotent batch. The last sequence wraps to 0 after `i32::MAX`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sequenced {
    pub producer: ProducerId,
    pub epoch: i16,
    pub first_seq: i32,
    pub last_seq: i32,
}

/// A batch that may be stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CheckedBatch {
    /// As the producer sent it, except for the timestamps of a `LogAppend` topic.
    pub bytes: Bytes,
    pub records: u32,
    pub max_timestamp_ms: i64,
    /// `None` for a producer that is not idempotent.
    pub sequenced: Option<Sequenced>,
    /// The time the broker stamped, for the answer.
    pub log_append_ms: Option<i64>,
}

impl ProduceConfigs {
    /// The configs of a topic with these overrides, over Kafka 3.9.1's defaults. As in Kafka, a
    /// timestamp bound left at its default takes the older `message.timestamp.difference.max.ms`,
    /// and a bound of `i64::MAX` is no bound.
    pub fn of(overrides: &ConfigOverrides) -> Self {
        let value = |name| {
            let set = overrides
                .get(name)
                .or_else(|| config_def(name).map(|def| def.default));
            set.unwrap_or_default().trim()
        };
        let number = |name| value(name).parse::<i64>().unwrap_or(i64::MAX);
        let difference = number("message.timestamp.difference.max.ms");
        let bound = |name| match number(name) {
            i64::MAX => u64::try_from(difference)
                .ok()
                .filter(|_| difference != i64::MAX),
            ms => u64::try_from(ms).ok(),
        };
        let timestamps = match value("message.timestamp.type") {
            "LogAppendTime" => Timestamps::LogAppend,
            _ => Timestamps::Create {
                before_max_ms: bound("message.timestamp.before.max.ms"),
                after_max_ms: bound("message.timestamp.after.max.ms"),
            },
        };
        let max_message_bytes = number("max.message.bytes");
        Self {
            max_message_bytes: usize::try_from(max_message_bytes).unwrap_or(usize::MAX),
            timestamps,
        }
    }
}
