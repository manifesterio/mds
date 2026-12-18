//! A produced batch: the checks that need no stored state, and what is kept of it.
use crate::configs::{ConfigOverrides, config_def};
use crate::ids::ProducerId;
use bytes::Bytes;
use mds_kafka_protocol::record::deflated::{self, BATCH_OVERHEAD, Frame};
use mds_kafka_protocol::record::inflated;
use mds_kafka_protocol::{Compression, ErrorCode, TimestampType};

/// A record's timestamp when it has none: such a record is never out of bounds.
const NO_TIMESTAMP: i64 = -1;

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

/// Why a partition's batch is not stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Refused {
    pub code: ErrorCode,
    /// The records at fault, by their index in the batch, each with what is wrong with it. Only
    /// a check that reads records finds any.
    pub records: Vec<(i32, String)>,
}

impl From<ErrorCode> for Refused {
    fn from(code: ErrorCode) -> Self {
        Self {
            code,
            records: Vec::new(),
        }
    }
}

impl Refused {
    /// The partition's error message, which Kafka 3.9.1 sends only with record errors.
    pub fn message(&self) -> Option<String> {
        let message = "One or more records have been rejected due to invalid timestamp";
        (!self.records.is_empty()).then(|| message.to_owned())
    }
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
    /// Then the timestamps, at `now_ms` on the broker's clock. A `LogAppendTime` topic stamps the
    /// batch's header with `now_ms` and computes its CRC again, without reading its records. A
    /// `CreateTime` topic with a bound reads the records, decompressed if need be, and refuses the
    /// batch with INVALID_TIMESTAMP when one is out of bounds, naming every such record. Without a
    /// bound no record is read.
    ///
    /// # Errors
    /// What the partition is answered with.
    pub fn check(
        records: Option<Frame>,
        version: i16,
        configs: &ProduceConfigs,
        now_ms: i64,
    ) -> Result<Self, Refused> {
        let mut batches = records.map(|frame| frame.batches).unwrap_or_default();
        let Some(batch) = batches.first() else {
            return Err(ErrorCode::InvalidRecord.into());
        };
        if batch.magic != 2 {
            return Err(ErrorCode::InvalidRecord.into());
        }
        match Compression::try_from(batch.attributes) {
            Ok(Compression::Zstd) if version < 7 => {
                return Err(ErrorCode::UnsupportedCompressionType.into());
            }
            Ok(_) => {}
            Err(_) => return Err(ErrorCode::UnknownServerError.into()),
        }
        if batches.len() > 1 {
            return Err(ErrorCode::InvalidRecord.into());
        }
        let mut batch = batches.swap_remove(0);
        if BATCH_OVERHEAD + batch.record_data.len() > configs.max_message_bytes {
            return Err(ErrorCode::MessageTooLarge.into());
        }
        if batch.computed_crc() != batch.crc {
            return Err(ErrorCode::CorruptMessage.into());
        }
        let from_offsets = i64::from(batch.last_offset_delta) + 1;
        let producer = batch.producer_id >= 0;
        if from_offsets <= 0
            || i64::from(batch.record_count) != from_offsets
            || batch.is_control()
            || (producer && (batch.producer_epoch < 0 || batch.base_sequence < 0))
        {
            return Err(ErrorCode::InvalidRecord.into());
        }
        let mut log_append_ms = None;
        match configs.timestamps {
            Timestamps::LogAppend => {
                let base = batch.base_timestamp;
                let stamped = batch.set_timestamps(TimestampType::LogAppendTime, base, now_ms);
                stamped.map_err(|_| ErrorCode::CorruptMessage)?;
                log_append_ms = Some(now_ms);
            }
            Timestamps::Create {
                before_max_ms: None,
                after_max_ms: None,
            } => {}
            Timestamps::Create {
                before_max_ms,
                after_max_ms,
            } => within_bounds(&batch, before_max_ms, after_max_ms, now_ms)?,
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
            log_append_ms,
            bytes: Bytes::from(batch),
        })
    }
}

/// Refuses `batch` with INVALID_TIMESTAMP when a record's timestamp is more than `before_max_ms`
/// before `now_ms` or more than `after_max_ms` after it, naming each such record with Kafka
/// 3.9.1's message, in Java's wrapping arithmetic. Records that cannot be read are INVALID_RECORD.
fn within_bounds(
    batch: &deflated::Batch,
    before_max_ms: Option<u64>,
    after_max_ms: Option<u64>,
    now_ms: i64,
) -> Result<(), Refused> {
    let read = inflated::Batch::try_from(batch).map_err(|_| ErrorCode::InvalidRecord)?;
    let bound = |ms: Option<u64>| ms.map_or(i64::MAX, |ms| i64::try_from(ms).unwrap_or(i64::MAX));
    let (before, after) = (bound(before_max_ms), bound(after_max_ms));
    let (earliest, latest) = (now_ms.wrapping_sub(before), now_ms.wrapping_add(after));
    let records: Vec<(i32, String)> = (0..)
        .zip(&read.records)
        .filter_map(|(index, record)| {
            let timestamp = read.record_timestamp(record);
            let late = now_ms.wrapping_sub(timestamp);
            if timestamp == NO_TIMESTAMP || (late <= before && late.wrapping_neg() <= after) {
                return None;
            }
            let offset = read
                .base_offset
                .wrapping_add(i64::from(record.offset_delta));
            let message = format!(
                "Timestamp {timestamp} of message with offset {offset} is out of range. \
                 The timestamp should be within [{earliest}, {latest}]"
            );
            Some((index, message))
        })
        .collect();
    if records.is_empty() {
        return Ok(());
    }
    Err(Refused {
        code: ErrorCode::InvalidTimestamp,
        records,
    })
}

/// The sequence `delta` after `first`, wrapping to 0 after `i32::MAX` as Kafka's does.
fn last_sequence(first: i32, delta: i32) -> i32 {
    if first > i32::MAX - delta {
        delta - (i32::MAX - first) - 1
    } else {
        first + delta
    }
}
