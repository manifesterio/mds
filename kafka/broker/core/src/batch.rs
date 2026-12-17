//! A produced batch: the checks that need no stored state, and what is kept of it.
use crate::configs::{ConfigOverrides, config_def};
use crate::ids::ProducerId;
use bytes::Bytes;
use mds_kafka_protocol::record::deflated::{BATCH_OVERHEAD, Frame};
use mds_kafka_protocol::{Compression, ErrorCode};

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

impl CheckedBatch {
    /// Checks the records of one partition of a produce request of `version`, as Kafka 3.9.1 does
    /// before it reads any record: exactly one batch, of magic 2, not zstd below version 7; then
    /// its size against `max.message.bytes` and its CRC; then that its count agrees with its
    /// offsets, that it is not a control batch, and that a producer's epoch and sequence are not
    /// negative.
    ///
    /// # Errors
    /// The code the partition is answered with.
    pub fn check(
        records: Option<Frame>,
        version: i16,
        configs: &ProduceConfigs,
    ) -> Result<Self, ErrorCode> {
        let mut batches = records.map(|frame| frame.batches).unwrap_or_default();
        let Some(batch) = batches.first() else {
            return Err(ErrorCode::InvalidRecord);
        };
        if batch.magic != 2 {
            return Err(ErrorCode::InvalidRecord);
        }
        match Compression::try_from(batch.attributes) {
            Ok(Compression::Zstd) if version < 7 => {
                return Err(ErrorCode::UnsupportedCompressionType);
            }
            Ok(_) => {}
            Err(_) => return Err(ErrorCode::UnknownServerError),
        }
        if batches.len() > 1 {
            return Err(ErrorCode::InvalidRecord);
        }
        let batch = batches.swap_remove(0);
        if BATCH_OVERHEAD + batch.record_data.len() > configs.max_message_bytes {
            return Err(ErrorCode::MessageTooLarge);
        }
        if batch.computed_crc() != batch.crc {
            return Err(ErrorCode::CorruptMessage);
        }
        let from_offsets = i64::from(batch.last_offset_delta) + 1;
        let producer = batch.producer_id >= 0;
        if from_offsets <= 0
            || i64::from(batch.record_count) != from_offsets
            || batch.is_control()
            || (producer && (batch.producer_epoch < 0 || batch.base_sequence < 0))
        {
            return Err(ErrorCode::InvalidRecord);
        }
        let sequenced = producer.then(|| Sequenced {
            producer: ProducerId(batch.producer_id),
            epoch: batch.producer_epoch,
            first_seq: batch.base_sequence,
            last_seq: last_sequence(batch.base_sequence, batch.last_offset_delta),
        });
        Ok(Self {
            records: batch.record_count,
            max_timestamp_ms: batch.max_timestamp,
            sequenced,
            log_append_ms: None,
            bytes: Bytes::from(batch),
        })
    }
}

/// The sequence `delta` after `first`, wrapping to 0 after `i32::MAX` as Kafka's does.
fn last_sequence(first: i32, delta: i32) -> i32 {
    if first > i32::MAX - delta {
        delta - (i32::MAX - first) - 1
    } else {
        first + delta
    }
}
